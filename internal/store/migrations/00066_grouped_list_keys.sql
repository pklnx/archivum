-- +goose Up

-- The list grouped by conversation per message store (00064, 00065): the
-- index on the thread key gets the store a message belongs to as its second
-- column, so that the look for a newer message of a conversation, and the
-- count of its messages, read only the entries of the reader's stores. The
-- thread key stays first: ListConversation asks for it alone. See
-- docs/development/architecture.md, "Conversations".
--
-- In it and in messages_store_sort_idx (00065) the date becomes the
-- expression GREATEST(sort_at, '-infinity'). It is always sort_at, and a
-- condition on it fits these store-keyed indexes rather than an index on
-- the plain column such as messages_sort_idx (reads by store only, see
-- TestGroupedListMigration, TestListReadsOwnStoresOnly, TestListPeriod).
--
-- Stop web and worker before, as for 00064: nothing can write messages
-- while the indexes are built.
SET LOCAL maintenance_work_mem = '256MB';
SET LOCAL max_parallel_maintenance_workers = 0;
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_thread_idx;
CREATE INDEX messages_thread_idx ON messages (COALESCE(thread_id, thread_tag, sha256::text), (coalesce(search_store, store_id)), GREATEST(sort_at, '-infinity'::timestamptz) DESC, sha256 DESC);
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_store_sort_idx;
CREATE INDEX messages_store_sort_idx ON messages ((coalesce(search_store, store_id)), GREATEST(sort_at, '-infinity'::timestamptz) DESC, sha256 DESC);

-- +goose Down

-- Nothing is lost.
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_thread_idx;
CREATE INDEX messages_thread_idx ON messages (COALESCE(thread_id, thread_tag, sha256::text), sort_at DESC, sha256 DESC);
-- squawk-ignore require-concurrent-index-deletion
DROP INDEX messages_store_sort_idx;
CREATE INDEX messages_store_sort_idx ON messages ((coalesce(search_store, store_id)), sort_at DESC, sha256 DESC);
