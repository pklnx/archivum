-- +goose Up

-- Search per message store, file 1 of 2: the store each row belongs to in
-- a search. See docs/development/architecture.md, "Search".
--
-- Mail from before the message stores lies in a retired store (store 0, or
-- a group store after a "not allowed" choice). The storage split copies
-- only what several stores hold, so what one store holds alone stays
-- there. search_store names that one holder; NULL is the row's own store.
-- The search indexes of 00065 put coalesce(search_store, store_id), the
-- row's prefix, in front of every key.
--
-- Two files, because an index built in the transaction of the update below
-- would also hold the old row versions. Between them the archive has only
-- the primary keys and the indexes of message_locations; serve and the
-- worker refuse a schema with a pending migration, and ./archivum migrate
-- goes on with 00065.
--
-- Stop web and worker before (docs/guide/operations.md, "One-time steps"):
-- nothing can read or write mail until the transaction ends.
LOCK TABLE messages, message_locations, attachment_texts, envelopes, store_holdings IN ACCESS EXCLUSIVE MODE;

-- The old text indexes go first: the updates below would maintain them.
-- Their place is taken by the indexes of 00065.
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_search_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_subject_trgm_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_from_trgm_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_rcpt_trgm_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_attachment_trgm_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_tokens_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX attachment_texts_search_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX attachment_texts_tokens_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX envelopes_rcpt_trgm_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX envelopes_rcpt_tokens_idx;

-- All other indexes of the four tables but the primary keys go too, and
-- 00065 builds them again: the updates below write a new version of every
-- row, and each index would keep an entry for the old one and one level
-- more to read.
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX attachment_texts_crypt_key_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX attachment_texts_ocr_pending_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX envelopes_addr_keys_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX envelopes_crypt_key_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_archive_seq_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_attachment_sort_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_crypt_key_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_id_tag_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_in_reply_to_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_in_reply_to_tag_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_message_id_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_reference_ids_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_reference_tags_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_sent_at_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_seq_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_sha_size_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_sort_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_thread_idx;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX store_holdings_row_idx;

ALTER TABLE messages ADD COLUMN search_store BIGINT;
ALTER TABLE attachment_texts ADD COLUMN search_store BIGINT;
ALTER TABLE store_holdings ADD COLUMN search_store BIGINT;

-- Dropped and created again below, not disabled: while a table has a
-- BEFORE UPDATE row trigger, even a disabled one, PostgreSQL computes the
-- stored column search again for every updated row.
DROP TRIGGER messages_storage_guard ON messages;
DROP TRIGGER messages_content_guard ON messages;
DROP TRIGGER attachment_texts_content_guard ON attachment_texts;

-- A row of a retired store with one holder belongs to that holder. A row
-- with several keeps its own store until the storage split gives each its
-- own copy.
UPDATE messages m SET search_store = h.holder
FROM (SELECT h.row_store_id, h.sha256, min(h.store_id) AS holder
      FROM store_holdings h
      JOIN message_stores r ON r.id = h.row_store_id AND r.retired_at IS NOT NULL
      GROUP BY h.row_store_id, h.sha256
      HAVING count(*) = 1) h
WHERE m.sha256 = h.sha256 AND m.store_id = h.row_store_id;
UPDATE attachment_texts a SET search_store = m.search_store
FROM messages m
WHERE m.sha256 = a.message_sha256 AND m.store_id = a.store_id AND m.search_store IS NOT NULL;
UPDATE store_holdings h SET search_store = coalesce(m.search_store, m.store_id)
FROM messages m
WHERE m.sha256 = h.sha256 AND m.store_id = h.row_store_id;
-- Filled by the UPDATE above, under the lock at the top.
-- squawk-ignore adding-not-nullable-field
ALTER TABLE store_holdings ALTER COLUMN search_store SET NOT NULL;

-- As 00047 and 00053 created them.
CREATE TRIGGER messages_storage_guard BEFORE UPDATE OF size, sha256, store_id ON messages
    FOR EACH ROW WHEN (OLD.size IS DISTINCT FROM NEW.size OR OLD.sha256 IS DISTINCT FROM NEW.sha256
                       OR OLD.store_id IS DISTINCT FROM NEW.store_id)
    EXECUTE FUNCTION messages_storage_guard();
CREATE TRIGGER messages_content_guard BEFORE INSERT OR UPDATE ON messages
    FOR EACH ROW EXECUTE FUNCTION content_row_guard();
CREATE TRIGGER attachment_texts_content_guard BEFORE INSERT OR UPDATE ON attachment_texts
    FOR EACH ROW EXECUTE FUNCTION content_row_guard();

-- The account of an envelope: its keys begin with it, because a reader
-- finds a message by an envelope only in their own journal accounts. A
-- location never changes its account. Set by envelopes_content_guard,
-- which reads the location anyway.
ALTER TABLE envelopes ADD COLUMN account_id BIGINT;
-- The check that every written envelope has address keys (00058) goes for
-- the update, as envelopes from before may still wait for theirs, and
-- comes back as it was, NOT VALID.
ALTER TABLE envelopes DROP CONSTRAINT envelopes_addr_keys_set;
ALTER TABLE envelopes DISABLE TRIGGER USER;
UPDATE envelopes e SET account_id = f.account_id
FROM message_locations l JOIN folders f ON f.id = l.folder_id
WHERE l.id = e.location_id;
ALTER TABLE envelopes ENABLE TRIGGER USER;
ALTER TABLE envelopes ADD CONSTRAINT envelopes_addr_keys_set
    CHECK (addr_keys IS NOT NULL AND array_position(addr_keys, NULL) IS NULL) NOT VALID;
-- Filled by the UPDATE above, under the lock at the top.
-- squawk-ignore adding-not-nullable-field
ALTER TABLE envelopes ALTER COLUMN account_id SET NOT NULL;
-- envelopes_content_guard of 00053, which now also sets account_id.
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION envelopes_content_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s bigint;
BEGIN
    SELECT l.store_id, f.account_id INTO s, NEW.account_id
    FROM message_locations l JOIN folders f ON f.id = l.folder_id
    WHERE l.id = NEW.location_id FOR SHARE OF l;
    IF FOUND THEN
        PERFORM content_form_guard('envelopes', s, NEW.crypt_version);
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd

-- The invariant, kept here so that no writer has to name the columns:
-- every holding has the prefix of its row, every attachment text that of
-- its message.
--
-- A row that changes store starts anew in it; only a row of a retired
-- store can belong to another one.
-- +goose StatementBegin
CREATE FUNCTION messages_search_store() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.store_id IS DISTINCT FROM OLD.store_id THEN
        NEW.search_store := NULL;
    ELSIF NEW.search_store IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM message_stores WHERE id = NEW.store_id AND retired_at IS NOT NULL) THEN
        RAISE EXCEPTION 'store % is not retired: its rows have no search_store', NEW.store_id
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd
CREATE TRIGGER messages_search_store BEFORE UPDATE OF store_id, search_store ON messages
    FOR EACH ROW WHEN (OLD.store_id IS DISTINCT FROM NEW.store_id OR OLD.search_store IS DISTINCT FROM NEW.search_store)
    EXECUTE FUNCTION messages_search_store();

-- The row's texts and holdings follow it in the same transaction.
-- +goose StatementBegin
CREATE FUNCTION messages_search_store_follow() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE attachment_texts SET search_store = NEW.search_store
    WHERE message_sha256 = NEW.sha256 AND store_id = NEW.store_id
      AND search_store IS DISTINCT FROM NEW.search_store;
    UPDATE store_holdings SET search_store = coalesce(NEW.search_store, NEW.store_id)
    WHERE row_store_id = NEW.store_id AND sha256 = NEW.sha256
      AND search_store <> coalesce(NEW.search_store, NEW.store_id);
    RETURN NULL;
END $$;
-- +goose StatementEnd
CREATE TRIGGER messages_search_store_follow AFTER UPDATE OF store_id, search_store ON messages
    FOR EACH ROW WHEN (OLD.store_id IS DISTINCT FROM NEW.store_id OR OLD.search_store IS DISTINCT FROM NEW.search_store)
    EXECUTE FUNCTION messages_search_store_follow();

-- A text takes the value of its message. FOR SHARE waits for a transaction
-- that is assigning the row, and then reads what it wrote.
-- +goose StatementBegin
CREATE FUNCTION attachment_texts_search_store() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT search_store INTO NEW.search_store FROM messages
    WHERE sha256 = NEW.message_sha256 AND store_id = NEW.store_id FOR SHARE;
    RETURN NEW;
END $$;
-- +goose StatementEnd
CREATE TRIGGER attachment_texts_search_store BEFORE INSERT OR UPDATE OF store_id ON attachment_texts
    FOR EACH ROW EXECUTE FUNCTION attachment_texts_search_store();

-- A holding takes the prefix of its row. Holdings come only from a store
-- switch, which holds the rows of retired stores FOR NO KEY UPDATE.
-- +goose StatementBegin
CREATE FUNCTION store_holdings_search_store() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    SELECT coalesce(search_store, store_id) INTO STRICT NEW.search_store FROM messages
    WHERE sha256 = NEW.sha256 AND store_id = NEW.row_store_id;
    RETURN NEW;
END $$;
-- +goose StatementEnd
CREATE TRIGGER store_holdings_search_store BEFORE INSERT ON store_holdings
    FOR EACH ROW EXECUTE FUNCTION store_holdings_search_store();

-- +goose Down

-- Nothing is lost: search_store and envelopes.account_id are derived. The
-- old text indexes are built again.
LOCK TABLE messages, message_locations, attachment_texts, envelopes, store_holdings IN ACCESS EXCLUSIVE MODE;

DROP TRIGGER store_holdings_search_store ON store_holdings;
DROP TRIGGER attachment_texts_search_store ON attachment_texts;
DROP TRIGGER messages_search_store_follow ON messages;
DROP TRIGGER messages_search_store ON messages;
DROP FUNCTION store_holdings_search_store();
DROP FUNCTION attachment_texts_search_store();
DROP FUNCTION messages_search_store_follow();
DROP FUNCTION messages_search_store();
-- +goose StatementBegin
CREATE OR REPLACE FUNCTION envelopes_content_guard() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    s bigint;
BEGIN
    SELECT store_id INTO s FROM message_locations WHERE id = NEW.location_id FOR SHARE;
    IF FOUND THEN
        PERFORM content_form_guard('envelopes', s, NEW.crypt_version);
    END IF;
    RETURN NEW;
END $$;
-- +goose StatementEnd
ALTER TABLE envelopes DROP COLUMN account_id;
ALTER TABLE store_holdings DROP COLUMN search_store;
ALTER TABLE attachment_texts DROP COLUMN search_store;
ALTER TABLE messages DROP COLUMN search_store;

CREATE INDEX messages_search_idx ON messages USING gin (search);
CREATE INDEX messages_subject_trgm_idx ON messages USING gin (subject gin_trgm_ops);
CREATE INDEX messages_from_trgm_idx ON messages USING gin (from_addr gin_trgm_ops);
CREATE INDEX messages_rcpt_trgm_idx ON messages
    USING gin ((coalesce(to_addr, '') || E'\n' || coalesce(cc_addr, '')) gin_trgm_ops);
CREATE INDEX messages_attachment_trgm_idx ON messages USING gin (attachment_names gin_trgm_ops);
CREATE INDEX messages_tokens_idx ON messages USING gin (tokens) WHERE crypt_version > 0;
CREATE INDEX attachment_texts_search_idx ON attachment_texts USING gin (search);
CREATE INDEX attachment_texts_tokens_idx ON attachment_texts USING gin (tokens) WHERE crypt_version > 0;
CREATE INDEX envelopes_rcpt_trgm_idx ON envelopes USING gin (rcpt_text gin_trgm_ops);
CREATE INDEX envelopes_rcpt_tokens_idx ON envelopes USING gin (rcpt_tokens) WHERE crypt_version > 0;
-- There already after a down of 00065; missing if its up never ended.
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
