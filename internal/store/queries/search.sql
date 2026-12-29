-- Lookups by hash and other reads of the web API. The lists and searches are
-- in text_search.sql.

-- name: LocalHashLookup :exec
-- For the rest of the transaction, the plans of the lookups by hash
-- (GetMessageSummary, ListLocations, OfflineFiles, VisibleHashes), of
-- ListConversation and of HashIsThreadID: without sorts only
-- message_locations_folder_sha_idx gives OfflineFiles and VisibleHashes the
-- order they ask for, without sequential scans no table is read in full
-- while it has no statistics, and no JIT compilation, which the estimate
-- for many folders would start. These queries run only in a transaction
-- that has run this (in Go: hashLookup, OfflineFiles, visibleSnapshot): a
-- cached plan keeps the settings it was made with.
SELECT set_config('jit', 'off', true), set_config('enable_seqscan', 'off', true),
       set_config('enable_sort', 'off', true), set_config('enable_incremental_sort', 'off', true);

-- name: HashIsThreadID :one
-- Whether a message has key, a text in the form of a message hash, as its
-- thread ID (threadEmpty in Go, pklnx/archivum#262). A thread ID is the
-- first reference, else In-Reply-To, else the Message-ID, each in its
-- own column of the same row, so the row is found through their indexes.
-- Not through messages_thread_idx: it holds the hashes of messages without
-- an ID too. A sealed row needs no check: its thread key is a tag, which
-- never has the length of a hash. Runs after LocalHashLookup.
SELECT EXISTS (SELECT 1 FROM messages m
               WHERE m.thread_id = @key::text
                 AND (m.message_id = @key::text OR m.in_reply_to = @key::text
                      OR m.reference_ids @> ARRAY[@key::text]));

-- name: GetMessageSummary :one
-- Only if the message was found in one of the scope's accounts, in a
-- folder and the period of the scope (#393). Of the copies of the hash in
-- several stores (#35), the one with the lowest store id that has such a
-- location: its file is the one the message routes serve.
--
-- Starts from the scope's folders (p) and looks for the hash in each,
-- through message_locations_folder_sha_idx, so that the work depends only
-- on these folders (pklnx/archivum#262). p only leaves out folders that are
-- not granted; the scope predicate still decides. The hash is compared as
-- a range, and with the value from unnest, never with the parameter: with
-- "=", or with a value the planner knows, it can take the index over the
-- hash alone and read the locations of all accounts. The message rows are
-- then read by primary key. Runs after LocalHashLookup.
WITH matching AS MATERIALIZED (
    SELECT m.sha256, m.store_id, m.size, m.message_id, m.subject, m.from_addr, m.sent_at, m.sort_at, m.stored_path,
           m.in_reply_to, m.thread_id, COALESCE(m.thread_id, m.thread_tag, m.sha256)::text AS thread_key,
           -- A sealed row (#22): its content is in sealed_meta, opened in Go.
           m.crypt_version, m.sealed_meta, c.locations, c.account_ids
    FROM (
        SELECT a.sha, a.store_id, sum(a.locations)::bigint AS locations, array_agg(a.account_id)::bigint[] AS account_ids
        FROM (
            SELECT s.sha, l.store_id, f.account_id, count(*)::bigint AS locations
            FROM unnest(ARRAY[@sha256::bpchar]) AS s (sha)
            CROSS JOIN LATERAL (
                SELECT pf.id FROM folders pf
                WHERE pf.account_id = ANY (@accounts::bigint[])
                  AND (pf.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR pf.id = ANY (@scope_folders::bigint[]) OR pf.account_id = ANY (@scope_address_accounts::bigint[]))
                OFFSET 0) p
            CROSS JOIN LATERAL (
                SELECT pl.id, pl.folder_id, pl.store_id FROM message_locations pl
                WHERE pl.folder_id = p.id AND pl.message_sha256 >= s.sha AND pl.message_sha256 <= s.sha
                OFFSET 0) l
            JOIN folders f ON f.id = l.folder_id
            WHERE f.account_id = ANY (@accounts::bigint[])
              AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))
            GROUP BY s.sha, l.store_id, f.account_id
            OFFSET 0) a
        GROUP BY a.sha, a.store_id
        OFFSET 0) c
    CROSS JOIN LATERAL (
        SELECT mm.sha256, mm.store_id, mm.size, mm.message_id, mm.subject, mm.from_addr, mm.sent_at, mm.sort_at, mm.stored_path,
               mm.in_reply_to, mm.thread_id, mm.thread_tag, mm.crypt_version, mm.sealed_meta
        FROM messages mm WHERE mm.sha256 = c.sha AND mm.store_id = c.store_id
        LIMIT 1) m
    WHERE (sqlc.narg(scope_after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(scope_after)::timestamptz)
      AND (sqlc.narg(scope_before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(scope_before)::timestamptz))
SELECT m.sha256, m.store_id, m.size, m.message_id, m.subject, m.from_addr, m.sent_at, m.sort_at, m.stored_path,
       m.in_reply_to, m.thread_id, m.thread_key, m.crypt_version, m.sealed_meta,
       (SELECT coalesce(sum(x.locations), 0) FROM matching x)::bigint AS locations,
       array(SELECT u.id FROM matching x, unnest(x.account_ids) AS u (id) GROUP BY u.id)::bigint[] AS account_ids
FROM matching m
ORDER BY m.store_id
LIMIT 1;

-- name: ListLocations :many
-- The first row_limit locations of a message in the scope's accounts,
-- current ones first.
-- A location is superseded when the folder's UIDVALIDITY changed since it
-- was stored: the server renumbered the folder, and the rescan added a new
-- location for every message still there. Superseded locations stay as
-- history. Envelopes come only from envelope_accounts, the viewer's own
-- smtp accounts. Only locations in the scope's folders, of a message in its
-- period (#393). The locations are found as in GetMessageSummary: per
-- folder of the scope, never by the hash alone. Runs after LocalHashLookup.
SELECT a.id AS account_id, a.name AS account, u.id AS owner_id, u.name AS owner,
       f.name AS folder, l.uid, l.flags, l.internal_date,
       (l.uidvalidity <> f.uidvalidity)::boolean AS superseded, l.gone_at,
       -- A present location was seen at the folder's last reconcile.
       (CASE WHEN l.gone_at IS NULL AND l.uidvalidity = f.uidvalidity
             THEN GREATEST(l.last_seen_at, f.last_reconciled_at)
             ELSE l.last_seen_at END)::timestamptz AS last_seen_at,
       -- The SMTP envelope of locations in smtp accounts.
       e.location_id AS envelope_location, e.mail_from, e.rcpt_to, e.received_at, e.client_ip, e.helo,
       -- A sealed envelope (#22) has NULL mail_from and rcpt_to and an
       -- empty helo; its content is in sealed, opened in Go.
       e.crypt_version AS envelope_crypt_version, e.sealed AS envelope_sealed,
       -- A location in an smtp account without an envelope came from a
       -- fill or an import of files: ReceiveMessage always writes one.
       (a.kind = 'smtp' AND NOT EXISTS (SELECT 1 FROM envelopes fe WHERE fe.location_id = l.id))::boolean AS filled,
       -- The fill it came from, if still known: its mailbox.
       sf.id AS fill_id, sf.username AS fill_username, sf.host AS fill_host,
       -- The import of files it came from, if still known: its label.
       si.id AS import_id, si.label AS import_label,
       -- The end of the retention period (#55); pgx cannot scan infinity
       -- into a time, so "no rule" is a flag.
       (r.until = 'infinity')::boolean AS kept_forever,
       LEAST(r.until, '9999-12-31')::timestamptz AS retain_until,
       location_held(l.message_sha256, l.folder_id, m.sent_at, l.internal_date)::boolean AS on_hold
FROM message_locations l
-- OFFSET 0: the row of each location, never the messages of the period first.
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = l.message_sha256 AND mm.store_id = l.store_id OFFSET 0) m
JOIN folders f ON f.id = l.folder_id
JOIN accounts a ON a.id = f.account_id
JOIN users u ON u.id = a.owner_id
LEFT JOIN envelopes e ON e.location_id = l.id AND f.account_id = ANY (@envelope_accounts::bigint[])
LEFT JOIN smtp_fills sf ON sf.id = l.fill_id
LEFT JOIN smtp_imports si ON si.id = l.import_id
CROSS JOIN LATERAL (SELECT location_retain_until(l.folder_id, m.sent_at, l.internal_date, m.created_at) AS until) r
WHERE l.id = ANY (ARRAY(
      SELECT l.id
      FROM unnest(ARRAY[@sha256::bpchar]) AS s (sha)
      CROSS JOIN LATERAL (
          SELECT pf.id FROM folders pf
          WHERE pf.account_id = ANY (@accounts::bigint[])
            AND (pf.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR pf.id = ANY (@scope_folders::bigint[]) OR pf.account_id = ANY (@scope_address_accounts::bigint[]))
          OFFSET 0) p
      CROSS JOIN LATERAL (
          SELECT pl.id, pl.folder_id, pl.store_id FROM message_locations pl
          WHERE pl.folder_id = p.id AND pl.message_sha256 >= s.sha AND pl.message_sha256 <= s.sha
          OFFSET 0) l
      JOIN folders f ON f.id = l.folder_id
      WHERE f.account_id = ANY (@accounts::bigint[])
        AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))))
  AND f.account_id = ANY (@accounts::bigint[])
  AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))
  AND (sqlc.narg(scope_after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(scope_after)::timestamptz)
  AND (sqlc.narg(scope_before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(scope_before)::timestamptz)
ORDER BY superseded, a.name, u.name, a.id, f.name, l.id
LIMIT @row_limit;

-- name: LocationFacts :many
-- What all locations of a message in the scope's accounts say together, one
-- row per account: a message can have more locations than an answer lists
-- (ListLocations). The locations are found as there, with the end of the
-- retention period and the holds as there. OFFSET 0 keeps the grouping from
-- choosing how they are found: it would start from all locations of the
-- folders. Runs after LocalHashLookup.
SELECT x.account_id, count(*) AS locations, bool_or(x.on_hold)::boolean AS on_hold,
       bool_or(x.until = 'infinity')::boolean AS kept_forever,
       LEAST(max(x.until), '9999-12-31')::timestamptz AS retain_until
FROM (SELECT f.account_id, location_held(l.message_sha256, l.folder_id, m.sent_at, l.internal_date) AS on_hold, r.until
      FROM message_locations l
      -- OFFSET 0: the row of each location, never the messages of the period first.
      CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = l.message_sha256 AND mm.store_id = l.store_id OFFSET 0) m
      JOIN folders f ON f.id = l.folder_id
      CROSS JOIN LATERAL (SELECT location_retain_until(l.folder_id, m.sent_at, l.internal_date, m.created_at) AS until) r
      WHERE l.id = ANY (ARRAY(
            SELECT l.id
            FROM unnest(ARRAY[@sha256::bpchar]) AS s (sha)
            CROSS JOIN LATERAL (
                SELECT pf.id FROM folders pf
                WHERE pf.account_id = ANY (@accounts::bigint[])
                  AND (pf.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR pf.id = ANY (@scope_folders::bigint[]) OR pf.account_id = ANY (@scope_address_accounts::bigint[]))
                OFFSET 0) p
            CROSS JOIN LATERAL (
                SELECT pl.id, pl.folder_id, pl.store_id FROM message_locations pl
                WHERE pl.folder_id = p.id AND pl.message_sha256 >= s.sha AND pl.message_sha256 <= s.sha
                OFFSET 0) l
            JOIN folders f ON f.id = l.folder_id
            WHERE f.account_id = ANY (@accounts::bigint[])
              AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))))
        AND f.account_id = ANY (@accounts::bigint[])
        AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))
        AND (sqlc.narg(scope_after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(scope_after)::timestamptz)
        AND (sqlc.narg(scope_before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(scope_before)::timestamptz)
      OFFSET 0) x
GROUP BY x.account_id
ORDER BY x.account_id;

-- name: ListFolderCounts :many
-- The scope's accounts with their folders and the number of distinct
-- messages per folder, like the folder's message list: a message with an
-- old and a new location (after a UIDVALIDITY change) counts once. The
-- subquery per folder uses message_locations_folder_sha_idx; a
-- count(DISTINCT) over the grouped join is about 20 times slower on large
-- archives. Accounts are told apart by ID: two owners may both have an
-- account of the same name. Only the scope's folders, and with a period
-- (#393) only its messages; without one the period check is skipped. How
-- the account signs in (pklnx/archivum#3) goes to share recipients too:
-- they see "Sign-in needed". So does the account's content encryption
-- (#22): their search changes in an encrypted account.
SELECT a.id, a.name AS account, u.id AS owner_id, u.name AS owner,
       a.enabled, (a.removed_at IS NOT NULL)::boolean AS removed, a.kind,
       a.auth, a.oauth_provider, (a.oauth_refused_at IS NOT NULL)::boolean AS oauth_refused,
       a.content_encryption,
       f.name AS folder,
       (SELECT count(*) FROM (
            SELECT DISTINCT l.message_sha256 FROM message_locations l
            WHERE l.folder_id = f.id
              AND (sqlc.narg(scope_after)::timestamptz IS NULL AND sqlc.narg(scope_before)::timestamptz IS NULL
                   OR EXISTS (SELECT 1 FROM messages pm WHERE pm.sha256 = l.message_sha256 AND pm.store_id = l.store_id
                                AND (sqlc.narg(scope_after)::timestamptz IS NULL OR pm.sort_at >= sqlc.narg(scope_after)::timestamptz)
                                AND (sqlc.narg(scope_before)::timestamptz IS NULL OR pm.sort_at < sqlc.narg(scope_before)::timestamptz)))) d
       )::bigint AS messages,
       f.last_synced_at, f.last_reconciled_at, f.delimiter
FROM accounts a
JOIN users u ON u.id = a.owner_id
LEFT JOIN folders f ON f.account_id = a.id
     AND (a.id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]))
WHERE a.id = ANY (@accounts::bigint[])
ORDER BY u.name, a.name, a.id, f.name;

-- name: FolderListSizes :many
-- How much the folders of ListFolderCounts load per account, the smallest
-- list first: the length of each name as JSON writes it, and row_cost for
-- the rest of its row. Read when the lists are too large for one answer.
SELECT f.account_id, sum(octet_length(to_json(f.name)::text) + 5 * (length(f.name) - length(translate(f.name, '<>&', ''))) + @row_cost::int)::bigint AS size
FROM folders f
WHERE f.account_id = ANY (@accounts::bigint[])
  AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]))
GROUP BY f.account_id
ORDER BY size, f.account_id;

-- name: SearchTokenInput :one
-- What a search needs for its token arms (#22): whether an account of the
-- scope has content encryption other than off (its store may hold sealed
-- rows), and the query of each configuration as text, which Go parses
-- and turns into tokens. Nothing is stored.
SELECT EXISTS (SELECT 1 FROM accounts a WHERE a.id = ANY (@account_ids::bigint[]) AND a.content_encryption <> 'off')::boolean AS sealed,
       coalesce(websearch_to_tsquery('simple', sqlc.narg(query)::text)::text, '')::text AS simple,
       coalesce(websearch_to_tsquery('german', sqlc.narg(query)::text)::text, '')::text AS german,
       coalesce(websearch_to_tsquery('english', sqlc.narg(query)::text)::text, '')::text AS english;

-- name: SealedBodies :many
-- The sealed texts of listed messages (#22), for their snippets: stores[i]
-- is the store of the copy listed for shas[i]. Only through a location of
-- that copy in the scope, as SearchMessagesPage lists it. Runs in
-- textPage's transaction.
SELECT m.sha256::text AS sha256, m.store_id, m.sealed_body
FROM (SELECT ks.store_id, kh.sha FROM unnest(@stores::bigint[]) WITH ORDINALITY AS ks (store_id, i)
      JOIN unnest(@shas::bpchar[]) WITH ORDINALITY AS kh (sha, i) ON kh.i = ks.i) AS k
CROSS JOIN LATERAL (
    SELECT x.sha256, x.store_id, x.sealed_body, x.sort_at FROM messages x
    WHERE x.sha256 = k.sha AND x.store_id = k.store_id
    OFFSET 0) m
WHERE EXISTS (
      SELECT 1 FROM message_locations l
      JOIN folders f ON f.id = l.folder_id
      WHERE l.message_sha256 = m.sha256 AND l.store_id = m.store_id
        AND f.account_id = ANY (@accounts::bigint[])
        AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])))
  AND (sqlc.narg(scope_after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(scope_after)::timestamptz)
  AND (sqlc.narg(scope_before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(scope_before)::timestamptz);

-- name: Headlines :many
-- The snippets of a query on decrypted texts (#22): the bodies of sealed
-- rows and the texts of sealed attachments of a page, passed as
-- parameters and made exactly as TextSnippets and AttachmentSnippets make
-- those of plaintext. Nothing is stored. ord counts from 1.
SELECT u.ord::bigint AS ord,
       (CASE WHEN clock_timestamp() - statement_timestamp() < sqlc.arg(budget_ms)::bigint * interval '1 ms' THEN
            ts_headline('german', regexp_replace(replace(u.body, '<!--', '<! --'), '([!-~]{255}[!-~]{255})(?=[!-~])', '\1 ', 'g'),
                sqlc.arg(preview)::text::tsquery,
                'MaxFragments=1, MaxWords=30, MinWords=12, StartSel=' || chr(57344) || ', StopSel=' || chr(57345))
        ELSE left(u.body, 240) END)::text AS snippet
FROM unnest(@bodies::text[]) WITH ORDINALITY AS u (body, ord)
ORDER BY u.ord;

-- name: ListShareOnlyLocations :many
-- For the given messages, the shared accounts through which the viewer
-- sees each of them, for those the viewer finds in none of own_accounts:
-- one row per (message, account). Each hash is looked up on its own
-- through message_locations_sha_idx, only in the stores the viewer's rows
-- can lie in (row_stores, from SearchStores); OFFSET 0 keeps the planner
-- from reading the locations of the accounts instead. Runs after
-- LocalSearch. The shared locations are
-- those of the scope's folders, of a message in its period (#393).
SELECT DISTINCT x.sha256::text AS sha256, x.account_id, x.owner_id
FROM unnest(@shas::bpchar[]) AS s (sha)
CROSS JOIN LATERAL (
    SELECT l.message_sha256 AS sha256, f.account_id, a.owner_id::bigint AS owner_id
    FROM (SELECT * FROM message_locations lx WHERE lx.message_sha256 = s.sha AND lx.store_id = ANY (@row_stores::bigint[]) OFFSET 0) l
    CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
    JOIN accounts a ON a.id = f.account_id
    WHERE f.account_id = ANY (@shared_accounts::bigint[])
      AND (f.account_id = ANY (@scope_all_folder_accounts::bigint[]) OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]) OR f.account_id = ANY (@scope_address_accounts::bigint[]) AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[]))
    OFFSET 0) x
WHERE (sqlc.narg(scope_after)::timestamptz IS NULL AND sqlc.narg(scope_before)::timestamptz IS NULL
       OR EXISTS (SELECT 1 FROM (SELECT DISTINCT pl.store_id FROM message_locations pl WHERE pl.message_sha256 = s.sha AND pl.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
                  CROSS JOIN LATERAL (SELECT p.sort_at FROM messages p WHERE p.sha256 = s.sha AND p.store_id = st.store_id OFFSET 0) pm
                  WHERE (sqlc.narg(scope_after)::timestamptz IS NULL OR pm.sort_at >= sqlc.narg(scope_after)::timestamptz)
                    AND (sqlc.narg(scope_before)::timestamptz IS NULL OR pm.sort_at < sqlc.narg(scope_before)::timestamptz)))
  AND NOT EXISTS (
    SELECT 1 FROM (SELECT * FROM message_locations ox WHERE ox.message_sha256 = s.sha AND ox.store_id = ANY (@row_stores::bigint[]) OFFSET 0) o
    CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = o.folder_id OFFSET 0) ofo
    WHERE ofo.account_id = ANY (@own_accounts::bigint[])
    OFFSET 0)
ORDER BY 1, 2;
