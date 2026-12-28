-- +goose Up

-- Search per message store, file 2 of 2 (00064): the indexes a search
-- reads. Every key begins with the store the row belongs to
-- (coalesce(search_store, store_id)), for an envelope with its account, so
-- that a search reads only the keys of the stores its reader holds. The
-- index only finds candidates; the filters of queries/text_search.sql
-- decide. See docs/development/architecture.md, "Search".
--
-- A key is <store><field><value>:
--   t        a lexeme of search
--   s f r a  the run of up to 3 characters at every position of the
--            lower-cased subject, sender, recipients (To, a line break,
--            Cc) and attachment names: what ILIKE '%...%' looks for
--   x        a token of a sealed row
--   *        on every row: negations, and values without a run
--   !        instead of all of these on a row whose keys do not fit in a
--            tsvector; every query asks for it, and the filters decide
-- (Go builds the queries: internal/store/text_search.go.)
--
-- Stop web and worker before, as for 00064. A failed run leaves nothing
-- behind; ./archivum migrate starts this file again.
LOCK TABLE messages, message_locations, attachment_texts, envelopes, store_holdings IN ACCESS EXCLUSIVE MODE;

-- Rules for the three functions:
--   * only functions of pg_catalog, none of ours: an index is built with
--     search_path = pg_catalog, pg_temp, on a restore too;
--   * a NULL store or account gives NULL: an index built in the
--     transaction of an UPDATE also reads the old row versions;
--   * they never raise, as an error would refuse the mail: a tsvector
--     holds 1 MB of lexemes of up to 2,046 bytes, a row beyond gets "!";
--   * PARALLEL UNSAFE (the default): PostgreSQL then builds their indexes
--     without parallel workers, which would need several GB of temporary
--     files, on a restore and a REINDEX too.
-- +goose StatementBegin
CREATE FUNCTION message_search_keys(store bigint, search tsvector, subject text, from_addr text, rcpt text,
                                    attachment_names text, tokens tsvector)
RETURNS tsvector LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    p text := store::text;
    k text[];
BEGIN
    IF store IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT array_agg(p || x.l) INTO k FROM (
        SELECT 't' || l AS l FROM unnest(tsvector_to_array(search)) l
        UNION ALL
        SELECT 'x' || l FROM unnest(tsvector_to_array(tokens)) l
        UNION ALL
        SELECT v.f || t.c || coalesce(lead(t.c) OVER w, '') || coalesce(lead(t.c, 2) OVER w, '')
        FROM (VALUES ('s', subject), ('f', from_addr), ('r', rcpt), ('a', attachment_names)) v (f, v),
             string_to_table(lower(v.v), NULL) WITH ORDINALITY AS t (c, i)
        WINDOW w AS (PARTITION BY v.f ORDER BY t.i)
        UNION ALL
        SELECT '*') x;
    IF (SELECT sum(octet_length(l)) > 1000000 OR max(octet_length(l)) > 2040 FROM unnest(k) l) THEN
        RETURN array_to_tsvector(ARRAY[p || '*', p || '!']);
    END IF;
    RETURN array_to_tsvector(k);
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION attachment_search_keys(store bigint, search tsvector, tokens tsvector)
RETURNS tsvector LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    p text := store::text;
    k text[];
BEGIN
    IF store IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT array_agg(p || CASE WHEN tokens IS NULL THEN 't' ELSE 'x' END || l) INTO k
    FROM unnest(tsvector_to_array(coalesce(tokens, search))) l;
    IF (SELECT sum(octet_length(l)) > 1000000 OR max(octet_length(l)) > 2040 FROM unnest(k) l) THEN
        RETURN array_to_tsvector(ARRAY[p || '*', p || '!']);
    END IF;
    RETURN array_to_tsvector(k || ARRAY[p || '*']);
END $$;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE FUNCTION envelope_search_keys(account bigint, rcpt_text text, tokens tsvector)
RETURNS tsvector LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    p text := account::text;
    k text[];
BEGIN
    IF account IS NULL THEN
        RETURN NULL;
    END IF;
    SELECT array_agg(p || x.l) INTO k FROM (
        SELECT 'x' || l AS l FROM unnest(tsvector_to_array(tokens)) l
        UNION ALL
        SELECT 'r' || t.c || coalesce(lead(t.c) OVER w, '') || coalesce(lead(t.c, 2) OVER w, '')
        FROM string_to_table(lower(rcpt_text), NULL) WITH ORDINALITY AS t (c, i)
        WINDOW w AS (ORDER BY t.i)
        UNION ALL
        SELECT '*') x;
    IF (SELECT sum(octet_length(l)) > 1000000 OR max(octet_length(l)) > 2040 FROM unnest(k) l) THEN
        RETURN array_to_tsvector(ARRAY[p || '*', p || '!']);
    END IF;
    RETURN array_to_tsvector(k);
END $$;
-- +goose StatementEnd

-- One process: parallel ones are faster, but their temporary files need
-- several times the size of the index.
SET LOCAL maintenance_work_mem = '256MB';
SET LOCAL max_parallel_maintenance_workers = 0;

-- The fill of 00064 wrote a new version of every row, and the primary keys
-- have an entry for both. In its transaction a REINDEX would take the old
-- versions along. The tables are locked anyway (above).
-- squawk-ignore require-concurrent-reindex
REINDEX INDEX messages_pkey;
-- squawk-ignore require-concurrent-reindex
REINDEX INDEX attachment_texts_pkey;
-- squawk-ignore require-concurrent-reindex
REINDEX INDEX store_holdings_pkey;
-- squawk-ignore require-concurrent-reindex
REINDEX INDEX envelopes_pkey;

-- The indexes 00064 dropped, as they were. IF NOT EXISTS: after a down of
-- this file alone they are still there.
CREATE INDEX IF NOT EXISTS attachment_texts_crypt_key_idx ON attachment_texts (crypt_key_id) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS attachment_texts_ocr_pending_idx ON attachment_texts (store_id, message_sha256) WHERE status = 'no_text' AND ocr_version = 0;
CREATE INDEX IF NOT EXISTS envelopes_addr_keys_idx ON envelopes USING gin (addr_keys) WHERE addr_keys IS NOT NULL;
CREATE INDEX IF NOT EXISTS envelopes_crypt_key_idx ON envelopes (crypt_key_id) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS messages_archive_seq_idx ON messages (COALESCE(split_from_seq, seq));
CREATE INDEX IF NOT EXISTS messages_attachment_sort_idx ON messages (sort_at DESC, sha256 DESC) WHERE has_attachment;
CREATE INDEX IF NOT EXISTS messages_crypt_key_idx ON messages (crypt_key_id) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS messages_id_tag_idx ON messages (id_tag) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS messages_in_reply_to_idx ON messages (in_reply_to);
CREATE INDEX IF NOT EXISTS messages_in_reply_to_tag_idx ON messages (in_reply_to_tag) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS messages_message_id_idx ON messages (message_id);
CREATE INDEX IF NOT EXISTS messages_reference_ids_idx ON messages USING gin (reference_ids);
CREATE INDEX IF NOT EXISTS messages_reference_tags_idx ON messages USING gin (reference_tags) WHERE crypt_version > 0;
CREATE INDEX IF NOT EXISTS messages_sent_at_idx ON messages (sent_at);
CREATE UNIQUE INDEX IF NOT EXISTS messages_seq_idx ON messages (seq);
CREATE INDEX IF NOT EXISTS messages_sha_size_idx ON messages (store_id, sha256) INCLUDE (size);
CREATE INDEX IF NOT EXISTS messages_sort_idx ON messages (sort_at DESC, sha256 DESC);
CREATE INDEX IF NOT EXISTS messages_thread_idx ON messages (COALESCE(thread_id, thread_tag, sha256::text), sort_at DESC, sha256 DESC);
CREATE INDEX IF NOT EXISTS store_holdings_row_idx ON store_holdings (row_store_id, sha256);

-- The holdings whose row has another prefix than the holding store: what a
-- search asks beside the store itself, and what the storage split still
-- has to settle (SplitPending).
CREATE INDEX store_holdings_search_idx ON store_holdings (store_id, search_store) WHERE search_store <> store_id;

-- STATISTICS 0 on each expression: without statistics on words the plan of a
-- search is the same for every word.
-- fastupdate off where a save writes the index: with the pending list one
-- save in some hundreds would sort the whole list into the index, for many
-- seconds in a large archive, while it holds the blob lock. The attachment
-- texts keep the list: a background job writes them.
CREATE INDEX messages_keys_idx ON messages USING gin (
    message_search_keys(coalesce(search_store, store_id), search, subject, from_addr,
                        coalesce(to_addr, '') || E'\n' || coalesce(cc_addr, ''), attachment_names, tokens)) WITH (fastupdate = off);
ALTER INDEX messages_keys_idx ALTER COLUMN 1 SET STATISTICS 0;
CREATE INDEX attachment_texts_keys_idx ON attachment_texts USING gin (
    attachment_search_keys(coalesce(search_store, store_id), search, tokens)) WHERE status IN ('ok', 'truncated');
ALTER INDEX attachment_texts_keys_idx ALTER COLUMN 1 SET STATISTICS 0;

CREATE INDEX envelopes_keys_idx ON envelopes USING gin (envelope_search_keys(account_id, rcpt_text, rcpt_tokens)) WITH (fastupdate = off);
ALTER INDEX envelopes_keys_idx ALTER COLUMN 1 SET STATISTICS 0;

-- The messages of one store by date.
CREATE INDEX messages_store_sort_idx ON messages ((coalesce(search_store, store_id)), sort_at DESC, sha256 DESC);

-- With the store, a lookup by hash reads only the locations of the stores
-- it names.
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX message_locations_sha_idx;
CREATE INDEX message_locations_sha_idx ON message_locations (message_sha256, store_id);

-- +goose Down

-- Nothing is lost: the keys are derived. The indexes this file built again
-- stay; the next up, or the down of 00064, finds them.
LOCK TABLE messages, message_locations, attachment_texts, envelopes IN ACCESS EXCLUSIVE MODE;

DROP INDEX message_locations_sha_idx;
CREATE INDEX message_locations_sha_idx ON message_locations (message_sha256);
DROP INDEX messages_store_sort_idx;
DROP INDEX envelopes_keys_idx;
DROP INDEX attachment_texts_keys_idx;
DROP INDEX messages_keys_idx;
DROP INDEX store_holdings_search_idx;
DROP FUNCTION envelope_search_keys(bigint, text, tsvector);
DROP FUNCTION attachment_search_keys(bigint, tsvector, tsvector);
DROP FUNCTION message_search_keys(bigint, tsvector, text, text, text, text, tsvector);
