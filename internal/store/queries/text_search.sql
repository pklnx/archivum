-- Listing and search for the web API and for legal holds: every list of
-- messages and of conversations, with or without a text (free text, sender,
-- recipient, attachment name). Results are ordered by date (newest first)
-- and paginated with a keyset cursor (sort_at, sha256).
-- Store.textPage (internal/store/text_search.go) runs these statements in one
-- read-only transaction with one snapshot: SearchStores, the Visible…
-- statements for accounts read in part, TextCandidates, GoneCandidates or
-- ScopeNewest (with FoldersByName, FolderSizes and FolderMessages for a
-- folder), and a page statement on the candidates. See
-- docs/development/architecture.md, "Search".
--
-- A search reads the reader's stores only:
--   * the indexes on message_search_keys and its two siblings (00065) are
--     asked only for keys that begin with one of the reader's stores;
--   * every lookup by hash names the stores the reader's rows can lie in
--     (row_stores), every candidate its own store;
--   * OFFSET 0 fences each of these lookups, so that the planner
--     cannot start from another table.
--   * the copies of a message are found through its locations (st), then
--     each row by its whole key. Asked for a hash in many stores, the
--     planner could take messages_sha_size_idx instead of messages_pkey,
--     with one search per store.
-- The index only finds candidates; the filter block of the page statements
-- decides every row.

-- name: LocalSearch :exec
-- For the rest of the transaction: no JIT compilation, no sequential scan
-- of a table without statistics, a plan for the values of each call (a
-- generic plan of a prepared statement would not know how many stores and
-- candidates there are), and room for an exact bitmap of a word in many
-- messages: with a lossy one PostgreSQL computes the keys of every row on
-- the pages again.
SELECT set_config('jit', 'off', true), set_config('enable_seqscan', 'off', true),
       set_config('plan_cache_mode', 'force_custom_plan', true), set_config('work_mem', '32MB', true);

-- name: LocalList :exec
-- For a list with neither a text nor gone, after the Visible… statements
-- (VisibleByPeriod may follow; it walks messages_store_sort_idx too):
-- no bitmap scan for the rest of the transaction. ScopeNewest is to walk
-- messages_store_sort_idx by date and stop at its limit. Where the rows of
-- a store lie scattered among those of others, as in an upgraded archive,
-- the planner would rather read all of them by a bitmap and sort them, in
-- every round (see TestListByDate). Never for a search with a text, nor
-- before VisibleByAddress: PostgreSQL reads the GIN indexes on the search
-- keys and on envelopes.addr_keys only by a bitmap scan (see
-- TestSearchFilterPlans, TestListFolder).
SELECT set_config('enable_bitmapscan', 'off', true);

-- name: SearchStores :one
-- The stores of the accounts. prefixes: what the keys of their messages can
-- begin with, their own stores and the prefixes of the rows they hold in
-- other stores (store_holdings.search_store; each step of the recursion
-- finds the next one through store_holdings_search_idx). row_stores: the
-- stores the rows of the messages of row_accounts can lie in, as in
-- ListConversation; row_accounts also has the viewer's smtp accounts
-- whose envelopes a to: filter reads.
WITH RECURSIVE held AS (
    SELECT a.store_id, (SELECT h.search_store FROM store_holdings h
                        WHERE h.store_id = a.store_id AND h.search_store <> h.store_id
                        ORDER BY h.search_store LIMIT 1) AS prefix
    FROM accounts a WHERE a.id = ANY (@accounts::bigint[])
    UNION ALL
    SELECT p.store_id, (SELECT h.search_store FROM store_holdings h
                        WHERE h.store_id = p.store_id AND h.search_store <> h.store_id AND h.search_store > p.prefix
                        ORDER BY h.search_store LIMIT 1)
    FROM held p WHERE p.prefix IS NOT NULL
)
SELECT ARRAY(SELECT held.store_id FROM held
             UNION
             SELECT held.prefix FROM held WHERE held.prefix IS NOT NULL
             ORDER BY 1)::bigint[] AS prefixes,
       ARRAY(SELECT a.store_id FROM accounts a WHERE a.id = ANY (@row_accounts::bigint[])
             UNION
             SELECT r.store_id FROM accounts a
             CROSS JOIN LATERAL (SELECT 0::bigint AS store_id
                                 UNION ALL
                                 SELECT s.from_store FROM store_separations s WHERE s.account_id = a.id) r
             WHERE a.id = ANY (@row_accounts::bigint[])
               AND EXISTS (SELECT 1 FROM store_holdings h WHERE h.store_id = a.store_id)
             ORDER BY 1)::bigint[] AS row_stores;

-- name: SearchText :one
-- What Go needs to build the queries over the keys: the free text as each
-- configuration parses it, and the values of the substring filters in
-- lower case. The server lowers them, as it does for ILIKE and for the
-- keys.
SELECT coalesce(websearch_to_tsquery('simple', @query::text)::text, '')::text AS simple,
       coalesce(websearch_to_tsquery('german', @query::text)::text, '')::text AS german,
       coalesce(websearch_to_tsquery('english', @query::text)::text, '')::text AS english,
       lower(@query::text)::text AS query, lower(@from_addr::text)::text AS from_addr,
       lower(@to_addr::text)::text AS to_addr, lower(@attachment::text)::text AS attachment;

-- name: TextCandidates :many
-- The next row_limit rows that can match the text filters, newest first,
-- by date, hash and store: from the messages' own keys
-- (message_queries, one query per prefix), from the texts of their
-- attachments (attachment_queries) and from their envelopes
-- (envelope_queries, one per journal account). The cursor has the store
-- too: copies of a message in two stores can have one date, and only the
-- one in the lowest store is listed.
--
-- An attachment text or an envelope of any copy counts for the message,
-- and which copy is listed is the page statement's decision: these arms
-- return every copy in the reader's stores. A row can come more than once.
SELECT c.sha256::text AS sha256, c.sort_at::timestamptz AS sort_at, c.store_id
FROM (
    SELECT m.sha256, m.sort_at, m.store_id, m.has_attachment, m.thread_key
    FROM unnest(@message_queries::text[]) AS q (q)
    CROSS JOIN LATERAL (
        SELECT mm.sha256, mm.sort_at, mm.store_id, mm.has_attachment, COALESCE(mm.thread_id, mm.thread_tag, mm.sha256) AS thread_key
        FROM messages mm
        WHERE message_search_keys(coalesce(mm.search_store, mm.store_id), mm.search, mm.subject, mm.from_addr,
                                  coalesce(mm.to_addr, '') || E'\n' || coalesce(mm.cc_addr, ''), mm.attachment_names, mm.tokens) @@ q.q::tsquery
        OFFSET 0) m
    UNION ALL
    SELECT m.sha256, m.sort_at, m.store_id, m.has_attachment, m.thread_key
    FROM unnest(@attachment_queries::text[]) AS q (q)
    CROSS JOIN LATERAL (
        SELECT ax.message_sha256 FROM attachment_texts ax
        WHERE ax.status IN ('ok', 'truncated')
          AND attachment_search_keys(coalesce(ax.search_store, ax.store_id), ax.search, ax.tokens) @@ q.q::tsquery
        OFFSET 0) a
    CROSS JOIN LATERAL (SELECT DISTINCT x.store_id FROM message_locations x WHERE x.message_sha256 = a.message_sha256 AND x.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
    CROSS JOIN LATERAL (
        SELECT mm.sha256, mm.sort_at, mm.store_id, mm.has_attachment, COALESCE(mm.thread_id, mm.thread_tag, mm.sha256) AS thread_key
        FROM messages mm WHERE mm.sha256 = a.message_sha256 AND mm.store_id = st.store_id
        OFFSET 0) m
    UNION ALL
    SELECT m.sha256, m.sort_at, m.store_id, m.has_attachment, m.thread_key
    FROM unnest(@envelope_queries::text[]) AS q (q)
    CROSS JOIN LATERAL (
        SELECT e.location_id FROM envelopes e
        WHERE envelope_search_keys(e.account_id, e.rcpt_text, e.rcpt_tokens) @@ q.q::tsquery
        OFFSET 0) e
    CROSS JOIN LATERAL (SELECT x.message_sha256 FROM message_locations x WHERE x.id = e.location_id OFFSET 0) l
    CROSS JOIN LATERAL (SELECT DISTINCT x.store_id FROM message_locations x WHERE x.message_sha256 = l.message_sha256 AND x.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
    CROSS JOIN LATERAL (
        SELECT mm.sha256, mm.sort_at, mm.store_id, mm.has_attachment, COALESCE(mm.thread_id, mm.thread_tag, mm.sha256) AS thread_key
        FROM messages mm WHERE mm.sha256 = l.message_sha256 AND mm.store_id = st.store_id
        OFFSET 0) m
) c
WHERE (NOT @has_attachment::boolean OR c.has_attachment)
  AND (sqlc.narg(thread)::text IS NULL OR c.thread_key = sqlc.narg(thread)::text)
  AND (sqlc.narg(after)::timestamptz IS NULL OR c.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR c.sort_at < sqlc.narg(before)::timestamptz)
  AND (sqlc.narg(cursor_at)::timestamptz IS NULL
       OR (c.sort_at, c.sha256, c.store_id) < (sqlc.narg(cursor_at)::timestamptz, sqlc.narg(cursor_sha)::text, @cursor_store::bigint))
ORDER BY c.sort_at DESC, c.sha256 DESC, c.store_id DESC
LIMIT @row_limit;

-- name: GoneCandidates :many
-- The candidates of the gone filter without a text: every copy in the
-- reader's stores of the messages with a gone location in one of the
-- accounts (message_locations_gone_idx), ordered and continued as in
-- TextCandidates.
SELECT c.sha256::text AS sha256, c.sort_at::timestamptz AS sort_at, c.store_id
FROM (
    SELECT DISTINCT l.message_sha256
    FROM folders f
    CROSS JOIN LATERAL (
        SELECT x.message_sha256 FROM message_locations x
        WHERE x.folder_id = f.id AND x.gone_at IS NOT NULL
        OFFSET 0) l
    WHERE f.account_id = ANY (@accounts::bigint[])
    OFFSET 0) g
CROSS JOIN LATERAL (SELECT DISTINCT x.store_id FROM message_locations x WHERE x.message_sha256 = g.message_sha256 AND x.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
CROSS JOIN LATERAL (
    SELECT mm.sha256, mm.sort_at, mm.store_id FROM messages mm
    WHERE mm.sha256 = g.message_sha256 AND mm.store_id = st.store_id
    OFFSET 0) c
WHERE (sqlc.narg(after)::timestamptz IS NULL OR c.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR c.sort_at < sqlc.narg(before)::timestamptz)
  AND (sqlc.narg(cursor_at)::timestamptz IS NULL
       OR (c.sort_at, c.sha256, c.store_id) < (sqlc.narg(cursor_at)::timestamptz, sqlc.narg(cursor_sha)::text, @cursor_store::bigint))
ORDER BY c.sort_at DESC, c.sha256 DESC, c.store_id DESC
LIMIT @row_limit;

-- name: ScopeNewest :many
-- The candidates of a list with neither a text nor gone: the newest
-- messages of each prefix, up to row_limit of each, by
-- messages_store_sort_idx, or with a thread by messages_thread_idx; ordered
-- and continued as in TextCandidates. ANY of one prefix and the prefix first
-- in the order: with "= s.id" the planner knows it is constant and may walk
-- messages_sort_idx instead. With folders, only messages with a location in
-- one of them.
--
-- Reads by store only, see TestListReadsOwnStoresOnly and TestListPeriod: no
-- index without the store may serve it. So the date is written as in
-- messages_store_sort_idx and messages_thread_idx (00066), GREATEST(sort_at,
-- '-infinity'), which is always sort_at: messages_sort_idx has the plain
-- column. And has_attachment::int > 0 keeps the planner from
-- messages_attachment_sort_idx, which holds the rows WHERE has_attachment.
-- The same date in VisibleByPeriod, SearchThreadsPage and
-- CountThreadPageMatches.
SELECT c.sha256::text AS sha256, c.sort_at::timestamptz AS sort_at, c.store_id
FROM unnest(@prefixes::bigint[]) AS s (id)
CROSS JOIN LATERAL (
    SELECT mm.sha256, mm.sort_at, mm.store_id FROM messages mm
    WHERE COALESCE(mm.search_store, mm.store_id) = ANY (ARRAY[s.id])
      AND (NOT @has_attachment::boolean OR mm.has_attachment::int > 0)
      AND (sqlc.narg(thread)::text IS NULL OR COALESCE(mm.thread_id, mm.thread_tag, mm.sha256) = sqlc.narg(thread)::text)
      AND (sqlc.narg(after)::timestamptz IS NULL OR GREATEST(mm.sort_at, '-infinity'::timestamptz) >= sqlc.narg(after)::timestamptz)
      AND (sqlc.narg(before)::timestamptz IS NULL OR GREATEST(mm.sort_at, '-infinity'::timestamptz) < sqlc.narg(before)::timestamptz)
      AND (sqlc.narg(cursor_at)::timestamptz IS NULL
           OR (GREATEST(mm.sort_at, '-infinity'::timestamptz), mm.sha256, mm.store_id) < (sqlc.narg(cursor_at)::timestamptz, sqlc.narg(cursor_sha)::bpchar, @cursor_store::bigint))
      AND (sqlc.narg(folders)::bigint[] IS NULL OR EXISTS (
           SELECT 1 FROM message_locations x
           WHERE x.message_sha256 = mm.sha256 AND x.store_id = mm.store_id AND x.folder_id = ANY (sqlc.narg(folders)::bigint[])
           OFFSET 0))
    ORDER BY COALESCE(mm.search_store, mm.store_id), GREATEST(mm.sort_at, '-infinity'::timestamptz) DESC, mm.sha256 DESC, mm.store_id DESC
    LIMIT @row_limit) c
ORDER BY c.sort_at DESC, c.sha256 DESC, c.store_id DESC
LIMIT @row_limit;

-- name: FoldersByName :many
-- The folders with this name in the accounts.
SELECT f.id, f.account_id FROM folders f
WHERE f.account_id = ANY (@accounts::bigint[]) AND f.name = @name::text
ORDER BY f.id;

-- name: FolderSizes :many
-- How many locations each of the folders has, counted up to row_limit; the
-- smallest first.
SELECT s.id::bigint AS id, n.size
FROM unnest(@folders::bigint[]) AS s (id)
CROSS JOIN LATERAL (
    SELECT count(*) AS size FROM (SELECT 1 FROM message_locations l WHERE l.folder_id = s.id LIMIT @row_limit) x) n
ORDER BY n.size, s.id;

-- name: FolderMessages :many
-- The messages of the folders, in no order: the row of the store in which
-- the folder has it. With a filter for these folders no other copy is listed.
SELECT m.sha256::text AS sha256, m.sort_at::timestamptz AS sort_at, m.store_id
FROM (
    SELECT DISTINCT l.message_sha256, l.store_id
    FROM unnest(@folders::bigint[]) AS s (id)
    CROSS JOIN LATERAL (SELECT * FROM message_locations lx WHERE lx.folder_id = s.id OFFSET 0) l
    OFFSET 0) d
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = d.message_sha256 AND mm.store_id = d.store_id OFFSET 0) m
WHERE (sqlc.narg(after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(before)::timestamptz);

-- name: VisibleByAddress :many
-- The messages of accounts read by address that the reader may open,
-- whatever they contain, up to row_limit (seen), and the other copies of
-- these messages in the reader's stores (as in TextCandidates). In no
-- order. Found through envelopes_addr_keys_idx and checked by the address
-- arm of the location predicate.
--
-- after and before apply to the copy the reader may open here, as the limit
-- counts the messages in the period. Copies of a message without a Date
-- header can have different dates: one in an account read in full, inside
-- the period, is then found by its own texts only. The filter "only in the
-- archive" without a text does not list such a message if only the copy in
-- the account read in part is gone.
SELECT x.sha256::text AS sha256, x.sort_at::timestamptz AS sort_at, x.store_id, (x.store_id = v.store_id)::boolean AS seen
FROM (
    SELECT m.sha256, m.store_id FROM (
        SELECT DISTINCT l.message_sha256, l.store_id
        FROM envelopes e
        JOIN message_locations l ON l.id = e.location_id
        CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
        WHERE e.addr_keys && @all_keys::text[]
          AND f.account_id = ANY (@scope_address_accounts::bigint[])
          AND scope_address_granted(l.id, f.account_id, @scope_address_accounts::bigint[], @scope_address_keys::text[], @scope_address_from::timestamptz[], @scope_address_until::timestamptz[])
        OFFSET 0) d
    CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = d.message_sha256 AND mm.store_id = d.store_id OFFSET 0) m
    WHERE (sqlc.narg(after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(after)::timestamptz)
      AND (sqlc.narg(before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(before)::timestamptz)
    LIMIT @row_limit) v
CROSS JOIN LATERAL (SELECT DISTINCT o.store_id FROM message_locations o WHERE o.message_sha256 = v.sha256 AND o.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = v.sha256 AND mm.store_id = st.store_id OFFSET 0) x;

-- name: VisibleByFolder :many
-- As VisibleByAddress, for the accounts of which the reader sees only
-- chosen folders: the locations of these folders.
SELECT x.sha256::text AS sha256, x.sort_at::timestamptz AS sort_at, x.store_id, (x.store_id = v.store_id)::boolean AS seen
FROM (
    SELECT m.sha256, m.store_id FROM (
        SELECT DISTINCT l.message_sha256, l.store_id
        FROM folders f
        CROSS JOIN LATERAL (SELECT * FROM message_locations lx WHERE lx.folder_id = f.id OFFSET 0) l
        WHERE f.id = ANY (@scope_folders::bigint[])
          AND scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[])
        OFFSET 0) d
    CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = d.message_sha256 AND mm.store_id = d.store_id OFFSET 0) m
    WHERE (sqlc.narg(after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(after)::timestamptz)
      AND (sqlc.narg(before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(before)::timestamptz)
    LIMIT @row_limit) v
CROSS JOIN LATERAL (SELECT DISTINCT o.store_id FROM message_locations o WHERE o.message_sha256 = v.sha256 AND o.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = v.sha256 AND mm.store_id = st.store_id OFFSET 0) x;

-- name: VisibleByPeriod :many
-- As VisibleByAddress, for a grant with a period: the messages of the
-- accounts' stores (prefixes) in it by date (messages_store_sort_idx),
-- each checked for a location in the grant, in an account granted with all
-- its folders or in a chosen folder.
SELECT x.sha256::text AS sha256, x.sort_at::timestamptz AS sort_at, x.store_id, (x.store_id = v.store_id)::boolean AS seen
FROM (
    SELECT m.sha256, m.store_id
    FROM unnest(@prefixes::bigint[]) AS s (id)
    CROSS JOIN LATERAL (
        SELECT mm.sha256, mm.store_id FROM messages mm
        WHERE COALESCE(mm.search_store, mm.store_id) = s.id
          AND (sqlc.narg(after)::timestamptz IS NULL OR GREATEST(mm.sort_at, '-infinity'::timestamptz) >= sqlc.narg(after)::timestamptz)
          AND (sqlc.narg(before)::timestamptz IS NULL OR GREATEST(mm.sort_at, '-infinity'::timestamptz) < sqlc.narg(before)::timestamptz)
        OFFSET 0) m
    WHERE EXISTS (
        SELECT 1 FROM (SELECT * FROM message_locations lx WHERE lx.message_sha256 = m.sha256 AND lx.store_id = m.store_id OFFSET 0) l
        CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
        WHERE f.account_id = ANY (@whole_accounts::bigint[])
           OR scope_folder_granted(f.account_id, f.id, @scope_folder_accounts::bigint[], @scope_folders::bigint[]))
    LIMIT @row_limit) v
CROSS JOIN LATERAL (SELECT DISTINCT o.store_id FROM message_locations o WHERE o.message_sha256 = v.sha256 AND o.store_id = ANY (@row_stores::bigint[]) OFFSET 0) st
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = v.sha256 AND mm.store_id = st.store_id OFFSET 0) x;

-- name: TextSnippets :many
-- The snippets of listed plaintext rows: shas and stores, one element per
-- row, are rows a page statement returned, never other input. Runs once per
-- page, in textPage's transaction.
--
-- What holds for every ts_headline here (also in AttachmentSnippets and
-- Headlines; TestHeadlineTexts):
--   - preview is the query previewQuery built. The search text itself, as
--     websearch_to_tsquery parses it, can cost minutes on one text.
--   - After budget_ms the remaining rows show the beginning of their text.
--   - The blanks put into very long stretches without one, and into '<!--',
--     are those of mime.IndexText. Text stored since 1.16.1 has them, and
--     nothing changes here. They are only for text stored before, on which
--     PostgreSQL's parser can take minutes: they do not protect the intake.
SELECT s.sha::text AS sha256, s.store::bigint AS store_id,
       (CASE WHEN clock_timestamp() - statement_timestamp() < sqlc.arg(budget_ms)::bigint * interval '1 ms' THEN
            ts_headline('german', regexp_replace(replace(coalesce(m.body_text, ''), '<!--', '<! --'), '([!-~]{255}[!-~]{255})(?=[!-~])', '\1 ', 'g'),
                sqlc.arg(preview)::text::tsquery,
                'MaxFragments=1, MaxWords=30, MinWords=12, StartSel=' || chr(57344) || ', StopSel=' || chr(57345))
        ELSE left(coalesce(m.body_text, ''), 240) END)::text AS snippet
FROM ROWS FROM (unnest(@shas::bpchar[]), unnest(@stores::bigint[])) AS s (sha, store)
CROSS JOIN LATERAL (SELECT x.body_text FROM messages x WHERE x.sha256 = s.sha AND x.store_id = s.store AND x.crypt_version = 0 OFFSET 0) m;

-- name: SearchMessagesPage :many
-- One page of messages: the candidates (shas and stores, one element per
-- row) that match the filters. The lookups by hash name the reader's
-- row_stores behind a fence, and the attachment texts, the envelopes and the
-- gone locations are looked up per row.
SELECT m.sha256, m.size, m.subject, m.from_addr, m.sent_at, m.sort_at, m.has_attachment,
       -- A sealed row (#22) shows subject, sender and preview from
       -- sealed_meta, opened in Go; its body_text is NULL. With a query,
       -- its snippet is made in Go from sealed_body (Headlines).
       -- no_summary (hold matching, which reads only sha256 and sort_at;
       -- pklnx/archivum#95) skips sealed_body, the snippet and text_match.
       -- Its zero value false keeps them.
       m.store_id, m.crypt_version, m.sealed_meta,
       (CASE WHEN sqlc.narg(query)::text IS NOT NULL AND NOT sqlc.arg(no_summary)::boolean AND m.crypt_version > 0 THEN m.sealed_body END)::bytea AS sealed_body,
       CASE
           WHEN sqlc.arg(no_summary)::boolean THEN ''
           WHEN sqlc.narg(query)::text IS NULL THEN left(coalesce(m.body_text, ''), 240)
           ELSE '' -- TextSnippets makes it
       END::text AS snippet,
       -- The row is only in the archive: exactly the gone filter's predicate
       -- below, with its account scope, for this row.
       (EXISTS (
            SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
            CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
            JOIN accounts ga ON ga.id = gf.account_id
            WHERE g.gone_at IS NOT NULL
              AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
              AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
            OFFSET 0)
        AND NOT EXISTS (
            SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
            CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
            JOIN accounts pa ON pa.id = pf.account_id
            WHERE p.gone_at IS NULL
              AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
              AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap'
            OFFSET 0))::boolean AS gone,
       -- The message itself (subject, sender, body) matches the query, not
       -- only one of its attachments: exactly the query arm of the filters
       -- below without its attachment part. False rows get the snippet of
       -- their matching attachment (AttachmentSnippets).
       CASE WHEN sqlc.arg(no_summary)::boolean THEN true ELSE
       coalesce(sqlc.narg(query)::text IS NULL
                OR m.crypt_version = 0
                   AND m.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                    websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                    websearch_to_tsquery('english', sqlc.narg(query)::text))
                OR m.crypt_version = 0 AND m.subject ILIKE sqlc.narg(pattern)::text
                OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(pattern)::text
                OR m.crypt_version > 0
                   AND m.tokens @@ sqlc.narg(query_tokens)::text::tsquery
                   AND m.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], m.crypt_key_id)]::tsquery
                OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery, false) END::boolean AS text_match
FROM ROWS FROM (unnest(sqlc.arg(shas)::bpchar[]), unnest(sqlc.arg(stores)::bigint[])) AS c (sha, store)
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = c.sha AND mm.store_id = c.store OFFSET 0) m
WHERE
  -- filters:begin (keep all copies equal; TestSearchFilterCopies checks)
  -- A plaintext row (crypt_version 0) is matched on its plaintext
  -- columns, a sealed row (#22) on its keyed tokens only: the empty search
  -- vector of a sealed row would match any negation.
  (sqlc.narg(query)::text IS NULL
   OR m.crypt_version = 0
      AND m.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('english', sqlc.narg(query)::text))
   OR m.crypt_version = 0 AND m.subject ILIKE sqlc.narg(pattern)::text
   OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(pattern)::text
   -- The query's lexemes as tokens under the row's content key
   -- (query_key_tokens, one per key of token_keys); query_tokens joins
   -- them by OR.
   OR m.crypt_version > 0
      AND m.tokens @@ sqlc.narg(query_tokens)::text::tsquery
      AND m.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], m.crypt_key_id)]::tsquery
   -- The substring arm: every word of the query is a word or a word
   -- prefix of the subject, or every one of the sender.
   OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery
   -- A match in the text of one attachment. All words must be in the
   -- message or all in one attachment.
   OR EXISTS (
       SELECT 1 FROM attachment_texts ax
       WHERE ax.message_sha256 = m.sha256 AND ax.store_id = ANY (sqlc.arg(row_stores)::bigint[])
         -- Only rows with text: an empty one would match any negation. A
         -- sealed text (#22) has text only with status ok or truncated.
         AND (ax.crypt_version = 0 AND ax.body_text IS NOT NULL
              AND ax.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('english', sqlc.narg(query)::text))
              OR ax.crypt_version > 0 AND ax.status IN ('ok', 'truncated')
              AND ax.tokens @@ sqlc.narg(query_tokens)::text::tsquery
              AND ax.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], ax.crypt_key_id)]::tsquery)
         -- Only through a location of the scope that shows this copy's
         -- attachment text (attachment_text_ok, #539; per copy, #35).
         AND EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = ax.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) al
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = al.folder_id OFFSET 0) af
             WHERE al.store_id = ax.store_id AND al.attachment_text_ok
               AND af.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (af.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(af.account_id, af.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR af.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(al.id, af.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
             OFFSET 0)
       OFFSET 0))
  -- Only messages found in one of the scope's accounts (own or shared).
  -- An auditor's scope also names the folders (#393).
  AND EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id = m.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
  -- One row per message (#35): of the copies of a hash in several
  -- stores, the one with the lowest store id that has such a location.
  -- Store 0 is the lowest there is, so its rows need no lookup.
  AND (m.store_id = 0 OR NOT EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id < m.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text)))
  -- Filters on single fields. Recipients and attachment names are only
  -- found here, not by the full-text query. A sealed row (#22) matches by
  -- the tokens of its words and word prefixes.
  AND (sqlc.narg(from_pattern)::text IS NULL
       OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(from_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(from_tokens)::text::tsquery)
  -- To or Cc of the message, or an envelope recipient (BCC included) of
  -- one of the viewer's own smtp locations.
  AND (sqlc.narg(to_pattern)::text IS NULL
       OR m.crypt_version = 0 AND (coalesce(m.to_addr, '') || E'\n' || coalesce(m.cc_addr, '')) ILIKE sqlc.narg(to_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(to_tokens)::text::tsquery
       OR EXISTS (
           SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) rl
           JOIN envelopes re ON re.location_id = rl.id
           CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = rl.folder_id OFFSET 0) rf
           WHERE true
             AND rf.account_id = ANY (sqlc.arg(envelope_accounts)::bigint[])
             AND (re.crypt_version = 0 AND re.rcpt_text ILIKE sqlc.narg(to_pattern)::text
                  OR re.crypt_version > 0 AND re.rcpt_tokens @@ sqlc.narg(envelope_tokens)::text::tsquery)
           OFFSET 0))
  AND (sqlc.narg(attachment_pattern)::text IS NULL
       OR m.crypt_version = 0 AND m.attachment_names ILIKE sqlc.narg(attachment_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(attachment_tokens)::text::tsquery)
  AND (NOT sqlc.arg(has_attachment)::boolean OR m.has_attachment)
  AND (sqlc.narg(thread)::text IS NULL OR COALESCE(m.thread_id, m.thread_tag, m.sha256) = sqlc.narg(thread)::text)
  AND (sqlc.narg(after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(before)::timestamptz)
  -- Only in the archive: the scope's IMAP locations (narrowed to one
  -- account, if given) are all gone from the server. Import accounts say nothing about
  -- servers, and removed accounts are never reconciled, so they count as
  -- present.
  AND (NOT sqlc.arg(gone)::boolean OR EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
       JOIN accounts ga ON ga.id = gf.account_id
       WHERE g.gone_at IS NOT NULL
         AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
         AND NOT EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = g.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
             JOIN accounts pa ON pa.id = pf.account_id
             WHERE p.gone_at IS NULL
               AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap')))
  -- filters:end
  AND (sqlc.narg(cursor_at)::timestamptz IS NULL
       OR (m.sort_at, m.sha256) < (sqlc.narg(cursor_at)::timestamptz, sqlc.narg(cursor_sha)::text))
ORDER BY m.sort_at DESC, m.sha256 DESC
LIMIT sqlc.arg(row_limit);

-- name: SearchThreadsPage :many
-- One row per thread (the thread key COALESCE(thread_id, thread_tag,
-- sha256)): as SearchMessagesPage, those of the candidates that match and
-- have no newer match in their thread. For the newer match
-- messages_thread_idx gives the messages of the thread in the reader's
-- stores (prefixes); those the reader may open are selected first, behind a
-- fence, and only then compared with the text.
SELECT m.sha256, m.size, m.subject, m.from_addr, m.sent_at, m.sort_at, m.has_attachment,
       -- A sealed row (#22) shows subject, sender and preview from
       -- sealed_meta, opened in Go; its body_text is NULL. With a query,
       -- its snippet is made in Go from sealed_body (Headlines).
       -- no_summary (hold matching, which reads only sha256 and sort_at;
       -- pklnx/archivum#95) skips sealed_body, the snippet and text_match.
       -- Its zero value false keeps them.
       m.store_id, m.crypt_version, m.sealed_meta,
       (CASE WHEN sqlc.narg(query)::text IS NOT NULL AND NOT sqlc.arg(no_summary)::boolean AND m.crypt_version > 0 THEN m.sealed_body END)::bytea AS sealed_body,
       CASE
           WHEN sqlc.arg(no_summary)::boolean THEN ''
           WHEN sqlc.narg(query)::text IS NULL THEN left(coalesce(m.body_text, ''), 240)
           ELSE '' -- TextSnippets makes it
       END::text AS snippet,
       -- The row is only in the archive: exactly the gone filter's predicate
       -- below, with its account scope, for this row.
       (EXISTS (
            SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
            CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
            JOIN accounts ga ON ga.id = gf.account_id
            WHERE g.gone_at IS NOT NULL
              AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
              AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
            OFFSET 0)
        AND NOT EXISTS (
            SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
            CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
            JOIN accounts pa ON pa.id = pf.account_id
            WHERE p.gone_at IS NULL
              AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
              AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap'
            OFFSET 0))::boolean AS gone,
       -- The message itself (subject, sender, body) matches the query, not
       -- only one of its attachments: exactly the query arm of the filters
       -- below without its attachment part. False rows get the snippet of
       -- their matching attachment (AttachmentSnippets).
       CASE WHEN sqlc.arg(no_summary)::boolean THEN true ELSE
       coalesce(sqlc.narg(query)::text IS NULL
                OR m.crypt_version = 0
                   AND m.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                    websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                    websearch_to_tsquery('english', sqlc.narg(query)::text))
                OR m.crypt_version = 0 AND m.subject ILIKE sqlc.narg(pattern)::text
                OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(pattern)::text
                OR m.crypt_version > 0
                   AND m.tokens @@ sqlc.narg(query_tokens)::text::tsquery
                   AND m.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], m.crypt_key_id)]::tsquery
                OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery, false) END::boolean AS text_match,
       COALESCE(m.thread_id, m.thread_tag, m.sha256)::text AS thread_key
FROM ROWS FROM (unnest(sqlc.arg(shas)::bpchar[]), unnest(sqlc.arg(stores)::bigint[])) AS c (sha, store)
CROSS JOIN LATERAL (SELECT * FROM messages mm WHERE mm.sha256 = c.sha AND mm.store_id = c.store OFFSET 0) m
WHERE
  -- filters:begin (keep all copies equal; TestSearchFilterCopies checks)
  -- A plaintext row (crypt_version 0) is matched on its plaintext
  -- columns, a sealed row (#22) on its keyed tokens only: the empty search
  -- vector of a sealed row would match any negation.
  (sqlc.narg(query)::text IS NULL
   OR m.crypt_version = 0
      AND m.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('english', sqlc.narg(query)::text))
   OR m.crypt_version = 0 AND m.subject ILIKE sqlc.narg(pattern)::text
   OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(pattern)::text
   -- The query's lexemes as tokens under the row's content key
   -- (query_key_tokens, one per key of token_keys); query_tokens joins
   -- them by OR.
   OR m.crypt_version > 0
      AND m.tokens @@ sqlc.narg(query_tokens)::text::tsquery
      AND m.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], m.crypt_key_id)]::tsquery
   -- The substring arm: every word of the query is a word or a word
   -- prefix of the subject, or every one of the sender.
   OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery
   -- A match in the text of one attachment. All words must be in the
   -- message or all in one attachment.
   OR EXISTS (
       SELECT 1 FROM attachment_texts ax
       WHERE ax.message_sha256 = m.sha256 AND ax.store_id = ANY (sqlc.arg(row_stores)::bigint[])
         -- Only rows with text: an empty one would match any negation. A
         -- sealed text (#22) has text only with status ok or truncated.
         AND (ax.crypt_version = 0 AND ax.body_text IS NOT NULL
              AND ax.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('english', sqlc.narg(query)::text))
              OR ax.crypt_version > 0 AND ax.status IN ('ok', 'truncated')
              AND ax.tokens @@ sqlc.narg(query_tokens)::text::tsquery
              AND ax.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], ax.crypt_key_id)]::tsquery)
         -- Only through a location of the scope that shows this copy's
         -- attachment text (attachment_text_ok, #539; per copy, #35).
         AND EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = ax.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) al
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = al.folder_id OFFSET 0) af
             WHERE al.store_id = ax.store_id AND al.attachment_text_ok
               AND af.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (af.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(af.account_id, af.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR af.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(al.id, af.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
             OFFSET 0)
       OFFSET 0))
  -- Only messages found in one of the scope's accounts (own or shared).
  -- An auditor's scope also names the folders (#393).
  AND EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id = m.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
  -- One row per message (#35): of the copies of a hash in several
  -- stores, the one with the lowest store id that has such a location.
  -- Store 0 is the lowest there is, so its rows need no lookup.
  AND (m.store_id = 0 OR NOT EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id < m.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text)))
  -- Filters on single fields. Recipients and attachment names are only
  -- found here, not by the full-text query. A sealed row (#22) matches by
  -- the tokens of its words and word prefixes.
  AND (sqlc.narg(from_pattern)::text IS NULL
       OR m.crypt_version = 0 AND m.from_addr ILIKE sqlc.narg(from_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(from_tokens)::text::tsquery)
  -- To or Cc of the message, or an envelope recipient (BCC included) of
  -- one of the viewer's own smtp locations.
  AND (sqlc.narg(to_pattern)::text IS NULL
       OR m.crypt_version = 0 AND (coalesce(m.to_addr, '') || E'\n' || coalesce(m.cc_addr, '')) ILIKE sqlc.narg(to_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(to_tokens)::text::tsquery
       OR EXISTS (
           SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) rl
           JOIN envelopes re ON re.location_id = rl.id
           CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = rl.folder_id OFFSET 0) rf
           WHERE true
             AND rf.account_id = ANY (sqlc.arg(envelope_accounts)::bigint[])
             AND (re.crypt_version = 0 AND re.rcpt_text ILIKE sqlc.narg(to_pattern)::text
                  OR re.crypt_version > 0 AND re.rcpt_tokens @@ sqlc.narg(envelope_tokens)::text::tsquery)
           OFFSET 0))
  AND (sqlc.narg(attachment_pattern)::text IS NULL
       OR m.crypt_version = 0 AND m.attachment_names ILIKE sqlc.narg(attachment_pattern)::text
       OR m.crypt_version > 0 AND m.tokens @@ sqlc.narg(attachment_tokens)::text::tsquery)
  AND (NOT sqlc.arg(has_attachment)::boolean OR m.has_attachment)
  AND (sqlc.narg(thread)::text IS NULL OR COALESCE(m.thread_id, m.thread_tag, m.sha256) = sqlc.narg(thread)::text)
  AND (sqlc.narg(after)::timestamptz IS NULL OR m.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR m.sort_at < sqlc.narg(before)::timestamptz)
  -- Only in the archive: the scope's IMAP locations (narrowed to one
  -- account, if given) are all gone from the server. Import accounts say nothing about
  -- servers, and removed accounts are never reconciled, so they count as
  -- present.
  AND (NOT sqlc.arg(gone)::boolean OR EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = m.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
       JOIN accounts ga ON ga.id = gf.account_id
       WHERE g.gone_at IS NOT NULL
         AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
         AND NOT EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = g.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
             JOIN accounts pa ON pa.id = pf.account_id
             WHERE p.gone_at IS NULL
               AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap')))
  -- filters:end
  AND NOT EXISTS (
      SELECT 1 FROM (
          SELECT * FROM messages n0
          WHERE COALESCE(n0.search_store, n0.store_id) = ANY (sqlc.arg(prefixes)::bigint[])
            AND COALESCE(n0.thread_id, n0.thread_tag, n0.sha256) = COALESCE(m.thread_id, m.thread_tag, m.sha256)
            AND (GREATEST(n0.sort_at, '-infinity'::timestamptz), n0.sha256) > (m.sort_at, m.sha256)
            AND (sqlc.narg(before)::timestamptz IS NULL OR GREATEST(n0.sort_at, '-infinity'::timestamptz) < sqlc.narg(before)::timestamptz)
            AND EXISTS (
                SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = n0.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
                CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
                WHERE l.store_id = n0.store_id
                  AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
                  AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
                  AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
          OFFSET 0) n
      WHERE
        -- filters:begin (keep all copies equal; TestSearchFilterCopies checks)
        -- A plaintext row (crypt_version 0) is matched on its plaintext
        -- columns, a sealed row (#22) on its keyed tokens only: the empty search
        -- vector of a sealed row would match any negation.
        (sqlc.narg(query)::text IS NULL
         OR n.crypt_version = 0
            AND n.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                             websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                             websearch_to_tsquery('english', sqlc.narg(query)::text))
         OR n.crypt_version = 0 AND n.subject ILIKE sqlc.narg(pattern)::text
         OR n.crypt_version = 0 AND n.from_addr ILIKE sqlc.narg(pattern)::text
         -- The query's lexemes as tokens under the row's content key
         -- (query_key_tokens, one per key of token_keys); query_tokens joins
         -- them by OR.
         OR n.crypt_version > 0
            AND n.tokens @@ sqlc.narg(query_tokens)::text::tsquery
            AND n.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], n.crypt_key_id)]::tsquery
         -- The substring arm: every word of the query is a word or a word
         -- prefix of the subject, or every one of the sender.
         OR n.crypt_version > 0 AND n.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery
         -- A match in the text of one attachment. All words must be in the
         -- message or all in one attachment.
         OR EXISTS (
             SELECT 1 FROM attachment_texts ax
             WHERE ax.message_sha256 = n.sha256 AND ax.store_id = ANY (sqlc.arg(row_stores)::bigint[])
               -- Only rows with text: an empty one would match any negation. A
               -- sealed text (#22) has text only with status ok or truncated.
               AND (ax.crypt_version = 0 AND ax.body_text IS NOT NULL
                    AND ax.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                      websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                      websearch_to_tsquery('english', sqlc.narg(query)::text))
                    OR ax.crypt_version > 0 AND ax.status IN ('ok', 'truncated')
                    AND ax.tokens @@ sqlc.narg(query_tokens)::text::tsquery
                    AND ax.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], ax.crypt_key_id)]::tsquery)
               -- Only through a location of the scope that shows this copy's
               -- attachment text (attachment_text_ok, #539; per copy, #35).
               AND EXISTS (
                   SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = ax.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) al
                   CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = al.folder_id OFFSET 0) af
                   WHERE al.store_id = ax.store_id AND al.attachment_text_ok
                     AND af.account_id = ANY (sqlc.arg(accounts)::bigint[])
                     AND (af.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(af.account_id, af.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR af.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(al.id, af.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
                   OFFSET 0)
             OFFSET 0))
        -- Only messages found in one of the scope's accounts (own or shared).
        -- An auditor's scope also names the folders (#393).
        AND EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = n.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
             WHERE l.store_id = n.store_id
               AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
               AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
        -- One row per message (#35): of the copies of a hash in several
        -- stores, the one with the lowest store id that has such a location.
        -- Store 0 is the lowest there is, so its rows need no lookup.
        AND (n.store_id = 0 OR NOT EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = n.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
             WHERE l.store_id < n.store_id
               AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
               AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text)))
        -- Filters on single fields. Recipients and attachment names are only
        -- found here, not by the full-text query. A sealed row (#22) matches by
        -- the tokens of its words and word prefixes.
        AND (sqlc.narg(from_pattern)::text IS NULL
             OR n.crypt_version = 0 AND n.from_addr ILIKE sqlc.narg(from_pattern)::text
             OR n.crypt_version > 0 AND n.tokens @@ sqlc.narg(from_tokens)::text::tsquery)
        -- To or Cc of the message, or an envelope recipient (BCC included) of
        -- one of the viewer's own smtp locations.
        AND (sqlc.narg(to_pattern)::text IS NULL
             OR n.crypt_version = 0 AND (coalesce(n.to_addr, '') || E'\n' || coalesce(n.cc_addr, '')) ILIKE sqlc.narg(to_pattern)::text
             OR n.crypt_version > 0 AND n.tokens @@ sqlc.narg(to_tokens)::text::tsquery
             OR EXISTS (
                 SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = n.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) rl
                 JOIN envelopes re ON re.location_id = rl.id
                 CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = rl.folder_id OFFSET 0) rf
                 WHERE true
                   AND rf.account_id = ANY (sqlc.arg(envelope_accounts)::bigint[])
                   AND (re.crypt_version = 0 AND re.rcpt_text ILIKE sqlc.narg(to_pattern)::text
                        OR re.crypt_version > 0 AND re.rcpt_tokens @@ sqlc.narg(envelope_tokens)::text::tsquery)
                 OFFSET 0))
        AND (sqlc.narg(attachment_pattern)::text IS NULL
             OR n.crypt_version = 0 AND n.attachment_names ILIKE sqlc.narg(attachment_pattern)::text
             OR n.crypt_version > 0 AND n.tokens @@ sqlc.narg(attachment_tokens)::text::tsquery)
        AND (NOT sqlc.arg(has_attachment)::boolean OR n.has_attachment)
        AND (sqlc.narg(thread)::text IS NULL OR COALESCE(n.thread_id, n.thread_tag, n.sha256) = sqlc.narg(thread)::text)
        AND (sqlc.narg(after)::timestamptz IS NULL OR n.sort_at >= sqlc.narg(after)::timestamptz)
        AND (sqlc.narg(before)::timestamptz IS NULL OR n.sort_at < sqlc.narg(before)::timestamptz)
        -- Only in the archive: the scope's IMAP locations (narrowed to one
        -- account, if given) are all gone from the server. Import accounts say nothing about
        -- servers, and removed accounts are never reconciled, so they count as
        -- present.
        AND (NOT sqlc.arg(gone)::boolean OR EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = n.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
             JOIN accounts ga ON ga.id = gf.account_id
             WHERE g.gone_at IS NOT NULL
               AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
               AND NOT EXISTS (
                   SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = g.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
                   CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
                   JOIN accounts pa ON pa.id = pf.account_id
                   WHERE p.gone_at IS NULL
                     AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
                     AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap')))
        -- filters:end
  )
  AND (sqlc.narg(cursor_at)::timestamptz IS NULL
       OR (m.sort_at, m.sha256) < (sqlc.narg(cursor_at)::timestamptz, sqlc.narg(cursor_sha)::text))
ORDER BY m.sort_at DESC, m.sha256 DESC
LIMIT sqlc.arg(row_limit);

-- name: CountThreadPageMatches :many
-- The number of messages per thread that match the filters, for the rows of
-- one SearchThreadsPage: again only the messages the reader may open are
-- compared with the text.
SELECT COALESCE(t.thread_id, t.thread_tag, t.sha256)::text AS thread_key, count(*)::bigint AS matches
FROM (
    SELECT * FROM messages t0
    WHERE COALESCE(t0.search_store, t0.store_id) = ANY (sqlc.arg(prefixes)::bigint[])
      AND COALESCE(t0.thread_id, t0.thread_tag, t0.sha256) = ANY (sqlc.arg(thread_keys)::text[])
      AND (sqlc.narg(after)::timestamptz IS NULL OR GREATEST(t0.sort_at, '-infinity'::timestamptz) >= sqlc.narg(after)::timestamptz)
      AND (sqlc.narg(before)::timestamptz IS NULL OR GREATEST(t0.sort_at, '-infinity'::timestamptz) < sqlc.narg(before)::timestamptz)
      AND EXISTS (
          SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = t0.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
          CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
          WHERE l.store_id = t0.store_id
            AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
            AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
            AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
    OFFSET 0) t
WHERE
  -- filters:begin (keep all copies equal; TestSearchFilterCopies checks)
  -- A plaintext row (crypt_version 0) is matched on its plaintext
  -- columns, a sealed row (#22) on its keyed tokens only: the empty search
  -- vector of a sealed row would match any negation.
  (sqlc.narg(query)::text IS NULL
   OR t.crypt_version = 0
      AND t.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                       websearch_to_tsquery('english', sqlc.narg(query)::text))
   OR t.crypt_version = 0 AND t.subject ILIKE sqlc.narg(pattern)::text
   OR t.crypt_version = 0 AND t.from_addr ILIKE sqlc.narg(pattern)::text
   -- The query's lexemes as tokens under the row's content key
   -- (query_key_tokens, one per key of token_keys); query_tokens joins
   -- them by OR.
   OR t.crypt_version > 0
      AND t.tokens @@ sqlc.narg(query_tokens)::text::tsquery
      AND t.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], t.crypt_key_id)]::tsquery
   -- The substring arm: every word of the query is a word or a word
   -- prefix of the subject, or every one of the sender.
   OR t.crypt_version > 0 AND t.tokens @@ sqlc.narg(pattern_tokens)::text::tsquery
   -- A match in the text of one attachment. All words must be in the
   -- message or all in one attachment.
   OR EXISTS (
       SELECT 1 FROM attachment_texts ax
       WHERE ax.message_sha256 = t.sha256 AND ax.store_id = ANY (sqlc.arg(row_stores)::bigint[])
         -- Only rows with text: an empty one would match any negation. A
         -- sealed text (#22) has text only with status ok or truncated.
         AND (ax.crypt_version = 0 AND ax.body_text IS NOT NULL
              AND ax.search @@ (websearch_to_tsquery('simple', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('german', sqlc.narg(query)::text) ||
                                websearch_to_tsquery('english', sqlc.narg(query)::text))
              OR ax.crypt_version > 0 AND ax.status IN ('ok', 'truncated')
              AND ax.tokens @@ sqlc.narg(query_tokens)::text::tsquery
              AND ax.tokens @@ (sqlc.narg(query_key_tokens)::text[])[array_position(sqlc.narg(token_keys)::smallint[], ax.crypt_key_id)]::tsquery)
         -- Only through a location of the scope that shows this copy's
         -- attachment text (attachment_text_ok, #539; per copy, #35).
         AND EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = ax.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) al
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = al.folder_id OFFSET 0) af
             WHERE al.store_id = ax.store_id AND al.attachment_text_ok
               AND af.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (af.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(af.account_id, af.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR af.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(al.id, af.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
             OFFSET 0)
       OFFSET 0))
  -- Only messages found in one of the scope's accounts (own or shared).
  -- An auditor's scope also names the folders (#393).
  AND EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = t.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id = t.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text))
  -- One row per message (#35): of the copies of a hash in several
  -- stores, the one with the lowest store id that has such a location.
  -- Store 0 is the lowest there is, so its rows need no lookup.
  AND (t.store_id = 0 OR NOT EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = t.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) l
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = l.folder_id OFFSET 0) f
       WHERE l.store_id < t.store_id
         AND f.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (f.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(f.account_id, f.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR f.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(l.id, f.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[]))
         AND (sqlc.narg(folder)::text IS NULL OR f.name = sqlc.narg(folder)::text)))
  -- Filters on single fields. Recipients and attachment names are only
  -- found here, not by the full-text query. A sealed row (#22) matches by
  -- the tokens of its words and word prefixes.
  AND (sqlc.narg(from_pattern)::text IS NULL
       OR t.crypt_version = 0 AND t.from_addr ILIKE sqlc.narg(from_pattern)::text
       OR t.crypt_version > 0 AND t.tokens @@ sqlc.narg(from_tokens)::text::tsquery)
  -- To or Cc of the message, or an envelope recipient (BCC included) of
  -- one of the viewer's own smtp locations.
  AND (sqlc.narg(to_pattern)::text IS NULL
       OR t.crypt_version = 0 AND (coalesce(t.to_addr, '') || E'\n' || coalesce(t.cc_addr, '')) ILIKE sqlc.narg(to_pattern)::text
       OR t.crypt_version > 0 AND t.tokens @@ sqlc.narg(to_tokens)::text::tsquery
       OR EXISTS (
           SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = t.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) rl
           JOIN envelopes re ON re.location_id = rl.id
           CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = rl.folder_id OFFSET 0) rf
           WHERE true
             AND rf.account_id = ANY (sqlc.arg(envelope_accounts)::bigint[])
             AND (re.crypt_version = 0 AND re.rcpt_text ILIKE sqlc.narg(to_pattern)::text
                  OR re.crypt_version > 0 AND re.rcpt_tokens @@ sqlc.narg(envelope_tokens)::text::tsquery)
           OFFSET 0))
  AND (sqlc.narg(attachment_pattern)::text IS NULL
       OR t.crypt_version = 0 AND t.attachment_names ILIKE sqlc.narg(attachment_pattern)::text
       OR t.crypt_version > 0 AND t.tokens @@ sqlc.narg(attachment_tokens)::text::tsquery)
  AND (NOT sqlc.arg(has_attachment)::boolean OR t.has_attachment)
  AND (sqlc.narg(thread)::text IS NULL OR COALESCE(t.thread_id, t.thread_tag, t.sha256) = sqlc.narg(thread)::text)
  AND (sqlc.narg(after)::timestamptz IS NULL OR t.sort_at >= sqlc.narg(after)::timestamptz)
  AND (sqlc.narg(before)::timestamptz IS NULL OR t.sort_at < sqlc.narg(before)::timestamptz)
  -- Only in the archive: the scope's IMAP locations (narrowed to one
  -- account, if given) are all gone from the server. Import accounts say nothing about
  -- servers, and removed accounts are never reconciled, so they count as
  -- present.
  AND (NOT sqlc.arg(gone)::boolean OR EXISTS (
       SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = t.sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) g
       CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = g.folder_id OFFSET 0) gf
       JOIN accounts ga ON ga.id = gf.account_id
       WHERE g.gone_at IS NOT NULL
         AND gf.account_id = ANY (sqlc.arg(accounts)::bigint[])
         AND (gf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(gf.account_id, gf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR gf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(g.id, gf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND ga.kind = 'imap'
         AND NOT EXISTS (
             SELECT 1 FROM (SELECT * FROM message_locations x WHERE x.message_sha256 = g.message_sha256 AND x.store_id = ANY (sqlc.arg(row_stores)::bigint[]) OFFSET 0) p
             CROSS JOIN LATERAL (SELECT * FROM folders fx WHERE fx.id = p.folder_id OFFSET 0) pf
             JOIN accounts pa ON pa.id = pf.account_id
             WHERE p.gone_at IS NULL
               AND pf.account_id = ANY (sqlc.arg(accounts)::bigint[])
               AND (pf.account_id = ANY (sqlc.arg(scope_all_folder_accounts)::bigint[]) OR scope_folder_granted(pf.account_id, pf.id, sqlc.arg(scope_folder_accounts)::bigint[], sqlc.arg(scope_folders)::bigint[]) OR pf.account_id = ANY (sqlc.arg(scope_address_accounts)::bigint[]) AND scope_address_granted(p.id, pf.account_id, sqlc.arg(scope_address_accounts)::bigint[], sqlc.arg(scope_address_keys)::text[], sqlc.arg(scope_address_from)::timestamptz[], sqlc.arg(scope_address_until)::timestamptz[])) AND pa.kind = 'imap')))
  -- filters:end
GROUP BY 1;
