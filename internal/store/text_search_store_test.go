package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// searchStoreProblems lists what breaks the rules of search_store: a
// holding or an attachment text without the value of its row, and a value on
// a row of a store in use.
func searchStoreProblems(t *testing.T, c *pgx.Conn) []string {
	t.Helper()
	rows, err := c.Query(context.Background(), `
		SELECT format('holding of store %s on (%s, %s): %s', h.store_id, h.row_store_id, right(h.sha256, 4), h.search_store)
		FROM store_holdings h JOIN messages m ON m.sha256 = h.sha256 AND m.store_id = h.row_store_id
		WHERE h.search_store <> coalesce(m.search_store, m.store_id)
		UNION ALL
		SELECT format('text of (%s, %s): %s, not %s', a.store_id, right(a.message_sha256, 4), a.search_store, m.search_store)
		FROM attachment_texts a JOIN messages m ON m.sha256 = a.message_sha256 AND m.store_id = a.store_id
		WHERE a.search_store IS DISTINCT FROM m.search_store
		UNION ALL
		SELECT format('row (%s, %s) of a store in use: %s', m.store_id, right(m.sha256, 4), m.search_store)
		FROM messages m JOIN message_stores s ON s.id = m.store_id WHERE m.search_store IS NOT NULL AND s.retired_at IS NULL`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestSearchStore: whatever happens to a row of a retired store and to its
// holders, search_store follows its rules (searchStoreProblems), and each
// owner's search and legal hold find all their mail and nothing else.
//
// Counter-proofs, each fails: leave out the trigger
// messages_search_store_follow, attachment_texts_search_store,
// store_holdings_search_store, or the reset in messages_search_store; copy
// search_store in InsertSplitCopy; AssignSearchStore without the blob lock.
func TestSearchStore(t *testing.T) {
	st, url := storetest.NewWithURL(t)
	st.SetContentKeys(storetest.ContentKeys(t))
	w := &textWorld{t: t, st: st, url: url, c: connect(t, url), ctx: context.Background(), r: newTestRand(), folders: map[int64][]int64{}}
	o := &offlineWorld{t: t, ctx: w.ctx, st: st, c: w.c}
	group := func(name string, deduplicate bool) *store.Group {
		g, err := st.CreateGroupWith(w.ctx, name, deduplicate)
		w.must(err)
		return g
	}
	shared, single := group("shared", true), group("single", false)
	accounts, owners := map[string]*store.Account{}, map[string]*store.User{}
	account := func(name string, g *store.Group) {
		u, err := st.CreateUserInGroup(w.ctx, store.NewUser{Name: name, PasswordHash: "h", GroupID: g.ID})
		w.must(err)
		a := &store.Account{Kind: store.KindImport, Name: name, OwnerID: &u.ID}
		w.must(st.CreateAccount(w.ctx, a))
		accounts[name], owners[name] = a, u
	}
	for _, name := range []string{"alice", "ben"} {
		account(name, shared)
	}
	for _, name := range []string{"carol", "dora"} {
		account(name, single)
	}
	holds := map[string]int64{}
	for name, a := range accounts {
		id, err := st.AddLegalHold(w.ctx, store.NewLegalHold{Name: name, Reason: "r", AccountID: &a.ID, Filter: &store.HoldFilter{Query: "quartz"}})
		w.must(err)
		holds[name] = id
	}
	// has is what each account holds: every mail has the word, every
	// second one only in its attachment.
	has := map[string][]string{}
	mail := func(n int) store.MessageMeta {
		at := day("2024-06-01T00:00:00Z").AddDate(0, 0, n)
		m := store.MessageMeta{SHA256: fmt.Sprintf("5e%062x", n), Size: 10, StoredPath: fmt.Sprintf("p%d", n), Subject: "report", SentAt: &at,
			IndexData: store.IndexData{HasAttachment: true, AttachmentNames: []string{"scan.pdf"}, ReferenceIDs: []string{}}}
		if n%2 == 0 {
			m.BodyText = "quartz"
		}
		return m
	}
	noText := func(m store.MessageMeta) store.MessageMeta { m.HasAttachment = false; return m }
	save := func(name string, n int) {
		m := mail(n)
		w.save(accounts[name], noText(m))
		has[name] = append(has[name], m.SHA256)
	}
	extract := func(n int) {
		rows, err := w.c.Query(w.ctx, `SELECT m.store_id FROM messages m WHERE m.sha256 = $1 ORDER BY 1`, mail(n).SHA256)
		w.must(err)
		stores, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		w.must(err)
		for _, id := range stores {
			k := store.MessageKey{Store: id, SHA256: mail(n).SHA256}
			w.exec(`DELETE FROM attachment_index_state WHERE store_id = $1 AND message_sha256 = $2`, k.Store, k.SHA256)
			needed, err := st.AttachmentTextNeeded(w.ctx, k)
			w.must(err)
			_, err = st.SaveAttachmentTexts(w.ctx, k, []store.AttachmentText{{Part: 1, Filename: "scan.pdf", Status: "ok", Text: "quartz"}}, needed, 0)
			w.must(err)
		}
	}
	check := func(step string) {
		t.Helper()
		if p := searchStoreProblems(t, w.c); len(p) != 0 {
			t.Errorf("%s: %s", step, strings.Join(p, "\n"))
		}
		for name, u := range owners {
			f := store.SearchFilter{Scope: storetest.Viewer(t, st, u.ID), Query: "quartz", Limit: 50}
			got, err := st.SearchMessages(w.ctx, f)
			w.must(err)
			want, err := st.PlainTextSearch(w.ctx, f, false)
			w.must(err)
			var shas []string
			for _, r := range want {
				shas = append(shas, r.SHA256)
			}
			slices.Sort(shas)
			slices.Sort(has[name])
			if !slices.Equal(shas, has[name]) {
				t.Errorf("%s: %s has %v, want %v", step, name, shas, has[name])
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s finds\n%swant\n%s", step, name, showRows(got), showRows(want))
			}
			w.exec(`DELETE FROM legal_hold_messages WHERE hold_id = $1`, holds[name])
			_, err = st.MatchLegalHold(w.ctx, holds[name])
			w.must(err)
			held := o.strings(`SELECT trim(message_sha256) FROM legal_hold_messages WHERE hold_id = $1 ORDER BY 1`, holds[name])
			if !slices.Equal(held, has[name]) {
				t.Errorf("%s: the hold on %s has %v, want %v", step, name, held, has[name])
			}
		}
	}
	assigned := func(step string, want int) {
		t.Helper()
		if got := o.str(`SELECT count(*) FROM messages WHERE search_store IS NOT NULL`); got != fmt.Sprint(want) {
			t.Errorf("%s: %s rows assigned, want %d", step, got, want)
		}
	}
	pending := func(step string, want bool) {
		t.Helper()
		if got, err := st.SplitPending(w.ctx); err != nil || got != want {
			t.Errorf("%s: pending %v %v, want %v", step, got, err, want)
		}
	}

	// 1 and 2 alice's alone, 3 and 4 hers and ben's (one store), 5 and 6
	// carol's alone, 7 and 8 carol's, dora's and ben's.
	for name, ns := range map[string][]int{"alice": {1, 2, 3, 4}, "ben": {3, 4, 7, 8}, "carol": {5, 6, 7, 8}, "dora": {7, 8}} {
		for _, n := range ns {
			save(name, n)
		}
	}
	for n := 1; n <= 8; n++ {
		extract(n)
	}
	check("new archive")

	// An archive as 1.8.0 left it, then the migrations of the search.
	storetest.Upgraded(t, url)
	migrateDownTo(t, st, "00066_grouped_list_keys.sql", "00065_search_keys.sql", "00064_search_store.sql")
	if _, err := st.Migrate(w.ctx); err != nil {
		t.Fatal(err)
	}
	check("migration")
	assigned("migration", 6)
	pending("migration", true)

	save("alice", 9)
	extract(9)
	// ben gets 1 too: onto the row of the retired store, which is assigned.
	first := mail(1)
	lk, ok, err := st.NewLookup(accounts["ben"].ID).Find(w.ctx, first.SHA256)
	w.must(err)
	if !ok || !lk.Known {
		t.Fatalf("lookup: %v %+v", ok, lk)
	}
	first.Known, first.Lookup = true, &lk
	w.save(accounts["ben"], noText(first))
	has["ben"] = append(has["ben"], first.SHA256)
	// The location shows the text it finds.
	w.exec(`UPDATE message_locations SET attachment_text_ok = true WHERE message_sha256 = $1`, first.SHA256)
	check("new mail")
	pending("new mail", true)

	extract(5)
	check("text of an assigned row")

	_, err = st.SwitchStore(w.ctx, accounts["ben"].ID, store.SwitchSeparate)
	w.must(err)
	check("ben leaves the group's store")

	settle := func(where string, args ...any) {
		rows, err := w.c.Query(w.ctx, `SELECT DISTINCT row_store_id, trim(sha256) FROM store_holdings WHERE `+where, args...)
		w.must(err)
		keys, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (k store.MessageKey, err error) { return k, r.Scan(&k.Store, &k.SHA256) })
		w.must(err)
		if len(keys) == 0 {
			t.Fatalf("nothing to settle: %s", where)
		}
		for _, k := range keys {
			mode := store.SettleMode{}
			if k.Store != 0 {
				w.must(w.c.QueryRow(w.ctx, `SELECT store_id FROM accounts WHERE id = $1`, accounts["ben"].ID).Scan(&mode.Separate))
			}
			w.must(o.settle(k, mode))
		}
	}
	settle(`row_store_id = 0 AND right(sha256, 1) IN ('3', '7')`)
	check("half of the split")

	allowLocationDeletes(t, w.c)
	// dora loses her copy of 8 before the split sees it: carol and ben stay.
	w.exec(`DELETE FROM message_locations l USING folders f WHERE f.id = l.folder_id AND f.account_id = $1 AND l.message_sha256 = $2`, accounts["dora"].ID, mail(8).SHA256)
	has["dora"] = slices.DeleteFunc(has["dora"], func(s string) bool { return s == mail(8).SHA256 })
	// So does alice with 4: ben alone stays, and nothing assigns the row.
	w.exec(`DELETE FROM message_locations l USING folders f WHERE f.id = l.folder_id AND f.account_id = $1 AND l.message_sha256 = $2`, accounts["alice"].ID, mail(4).SHA256)
	has["alice"] = slices.DeleteFunc(has["alice"], func(s string) bool { return s == mail(4).SHA256 })
	check("deletion by a holder")
	pending("deletion by a holder", true)
	// While a deletion batch may run, the assignment waits.
	unlock, ok, err := st.TryLockBlobs(w.ctx)
	if err != nil || !ok {
		t.Fatalf("lock blobs: %v %v", ok, err)
	}
	var once sync.Once
	t.Cleanup(func() { once.Do(unlock) })
	done := make(chan error, 1)
	go func() { done <- st.AssignSearchStore(w.ctx, store.MessageKey{SHA256: mail(4).SHA256}) }()
	waitForLockWait(t, w.c, done)
	once.Do(unlock)
	w.must(receive(t, w.ctx, done, "the assignment"))
	check("the row of the last holder")

	settle(`search_store <> store_id`)
	check("split")
	pending("split", false)
	if got := o.str(`SELECT count(*) FROM messages m JOIN store_holdings h ON h.sha256 = m.sha256 AND h.row_store_id = m.store_id
		WHERE m.store_id = 0 AND m.search_store = h.store_id`); got != "8" {
		t.Errorf("split: %s rows of store 0 belong to their holder, want 8", got)
	}

	// An assigned row moves into a store of its own holder.
	id, _ := accountStore(t, w.c, accounts["carol"].ID)
	w.exec(`DELETE FROM jobs WHERE message_sha256 = $1`, mail(5).SHA256)
	storetest.SetContentState(t, url, accounts["carol"].ID, store.ContentEnabling)
	w.must(o.settle(store.MessageKey{SHA256: mail(5).SHA256}, store.SettleMode{Encrypt: id}))
	if got := o.str(`SELECT store_id FROM messages WHERE sha256 = $1`, mail(5).SHA256); got != fmt.Sprint(id) {
		t.Fatalf("the row is in store %s, want %d", got, id)
	}
	check("move into the holder's store")
	if _, err := w.c.Exec(w.ctx, `UPDATE messages SET search_store = 0 WHERE store_id = $1`, id); sqlStateOf(err) != "23514" {
		t.Errorf("a row of a store in use took a search_store: %v", err)
	}
}

func (w *offlineWorld) strings(sql string, args ...any) []string {
	w.t.Helper()
	rows, err := w.c.Query(w.ctx, sql, args...)
	w.must(err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	w.must(err)
	return out
}

// TestSplitQueuedAtEnd: a purge and a deletion run that leave a row of a
// retired store to one of several holders queue the split at their end, and
// only then.
//
// Counter-proofs, each fails: leave queueSplitIfPending out of FinishPurge,
// or out of FinishDeletionRun; count only rows with two holders in
// SplitPending.
func TestSplitQueuedAtEnd(t *testing.T) {
	w := newOfflineWorld(t)
	alice, ben := w.user("alice"), w.user("ben")
	accounts := []*store.Account{}
	for i, u := range []*store.User{alice, ben} {
		a, fo := w.imap(u, fmt.Sprintf("a%d", i))
		accounts = append(accounts, a)
		w.save(fo, 1)
	}
	storetest.Upgraded(t, w.url)
	w.exec(`UPDATE jobs SET state = 'done', finished_at = now()`)
	queued := func(what string, want bool) {
		t.Helper()
		if got := w.str(`SELECT count(*) > 0 FROM jobs WHERE kind = 'store_split' AND state = 'queued'`); got != fmt.Sprint(want) {
			t.Errorf("%s: split queued %s, want %v", what, got, want)
		}
		w.exec(`UPDATE jobs SET state = 'done', finished_at = now()`)
	}
	w.must(w.purge(accounts[0].ID))
	if got := w.str(`SELECT count(*) FROM store_holdings WHERE row_store_id = 0`); got != "1" {
		t.Fatalf("%s holdings, want ben's", got)
	}
	queued("purge", true)
	run := func() {
		var id int64
		w.must(w.c.QueryRow(w.ctx, `INSERT INTO deletion_runs (state, confirmed_at) VALUES ('confirmed', now()) RETURNING id`).Scan(&id))
		w.must(w.st.FinishDeletionRun(w.ctx, id))
	}
	run()
	queued("deletion run", true)
	w.must(w.split())
	for _, r := range w.strings(`SELECT trim(sha256) FROM messages WHERE store_id = 0`) {
		w.must(w.st.AssignSearchStore(w.ctx, store.MessageKey{SHA256: r}))
	}
	run()
	queued("deletion run after the split", false)
	w.must(w.purge(accounts[1].ID))
	queued("purge after the split", false)
}

// TestSearchStoreTextRace: an attachment text written while its row is
// being assigned waits for it and takes the new value.
//
// Counter-proof, fails: no FOR SHARE in attachment_texts_search_store().
func TestSearchStoreTextRace(t *testing.T) {
	w := newOfflineWorld(t)
	w.exec(`INSERT INTO accounts (name, host, port, tls_mode, username, password_enc, owner_id)
		VALUES ('a', 'h', 993, 'tls', 'u', '\x00', NULL)`)
	w.exec(`INSERT INTO folders (account_id, name, uidvalidity) SELECT id, 'f', 1 FROM accounts`)
	sha := namedHash("race")
	w.exec(`INSERT INTO messages (sha256, store_id, size, stored_path) SELECT $1, store_id, 1, 'x' FROM accounts`, sha)
	w.exec(`INSERT INTO message_locations (message_sha256, store_id, folder_id, uidvalidity, uid) SELECT $1, a.store_id, f.id, 1, 1 FROM accounts a JOIN folders f ON f.account_id = a.id`, sha)
	storetest.Upgraded(t, w.url)
	tx, err := w.c.Begin(w.ctx)
	w.must(err)
	defer func() { _ = tx.Rollback(w.ctx) }()
	if tag, err := tx.Exec(w.ctx, `UPDATE messages SET search_store = (SELECT store_id FROM accounts) WHERE store_id = 0`); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("assign: %v %v", tag, err)
	}
	insert, watch, done := connect(t, w.url), connect(t, w.url), make(chan error, 1)
	go func() {
		_, err := insert.Exec(w.ctx, `INSERT INTO attachment_texts (store_id, message_sha256, part_index, filename, status, body_text) VALUES (0, $1, 1, 'a.pdf', 'ok', 'text')`, sha)
		done <- err
	}()
	waitForLockWait(t, watch, done)
	w.must(tx.Commit(w.ctx))
	w.must(<-done)
	if p := searchStoreProblems(t, w.c); len(p) != 0 {
		t.Error(strings.Join(p, "\n"))
	}
}

// TestHoldSnapshot: a separation that moves a message to another store
// while a legal hold reads its matches does not take it from the hold.
//
// Counter-proof, fails: READ COMMITTED in Store.snapshot.
func TestHoldSnapshot(t *testing.T) {
	w := newOfflineWorld(t)
	g, err := w.st.CreateGroupWith(w.ctx, "G", true)
	w.must(err)
	u, err := w.st.CreateUserInGroup(w.ctx, store.NewUser{Name: "u", PasswordHash: "h", GroupID: g.ID})
	w.must(err)
	a := &store.Account{Kind: store.KindImport, Name: "a", OwnerID: &u.ID}
	w.must(w.st.CreateAccount(w.ctx, a))
	tw := &textWorld{t: t, st: w.st, c: w.c, ctx: w.ctx, r: newTestRand(), folders: map[int64][]int64{}}
	m := store.MessageMeta{SHA256: namedHash("held"), Size: 1, StoredPath: "x", Subject: "quartz", IndexData: store.IndexData{ReferenceIDs: []string{}}}
	tw.save(a, m)
	id, err := w.st.AddLegalHold(w.ctx, store.NewLegalHold{Name: "h", Reason: "r", AccountID: &a.ID, Filter: &store.HoldFilter{Query: "quartz"}})
	w.must(err)
	var before int64
	w.must(w.c.QueryRow(w.ctx, `SELECT store_id FROM messages`).Scan(&before))
	moved := false
	defer store.SetSearchSnapshotHook(func() {
		if moved {
			return
		}
		moved = true
		_, err := w.st.SwitchStore(w.ctx, a.ID, store.SwitchSeparate)
		w.must(err)
		var own int64
		w.must(w.c.QueryRow(w.ctx, `SELECT store_id FROM accounts WHERE id = $1`, a.ID).Scan(&own))
		w.must(w.settle(store.MessageKey{Store: before, SHA256: m.SHA256}, store.SettleMode{Separate: own}))
		if got := w.str(`SELECT store_id FROM messages`); got != fmt.Sprint(own) {
			t.Fatalf("the message is in store %s, want %d", got, own)
		}
	})()
	n, err := w.st.MatchLegalHold(w.ctx, id)
	w.must(err)
	if !moved || n != 1 {
		t.Errorf("moved %v, %d messages held, want 1", moved, n)
	}
}

// TestCandidateCursor: of two copies of a message with one date, in two of
// the reader's stores, a page of candidates ends after the one that is not
// listed; the next page has the listed one. In front of them are two
// messages that have the runs of the filter but not the filter.
//
// Counter-proof, fails: a cursor without the store (store 0 for every
// candidate).
func TestCandidateCursor(t *testing.T) {
	w := newOfflineWorld(t)
	g, err := w.st.CreateGroupWith(w.ctx, "G", false)
	w.must(err)
	u, err := w.st.CreateUserInGroup(w.ctx, store.NewUser{Name: "u", PasswordHash: "h", GroupID: g.ID})
	w.must(err)
	tw := &textWorld{t: t, st: w.st, c: w.c, ctx: w.ctx, r: newTestRand(), folders: map[int64][]int64{}}
	var accounts []*store.Account
	for _, name := range []string{"a", "b"} {
		a := &store.Account{Kind: store.KindImport, Name: name, OwnerID: &u.ID}
		w.must(w.st.CreateAccount(w.ctx, a))
		accounts = append(accounts, a)
	}
	mail := func(name, from string, date string) store.MessageMeta {
		at := day(date)
		return store.MessageMeta{SHA256: namedHash(name), Size: 1, StoredPath: "x", From: from, SentAt: &at, IndexData: store.IndexData{ReferenceIDs: []string{}}}
	}
	tw.save(accounts[0], mail("one", "abc bcd", "2024-06-03T00:00:00Z"))
	tw.save(accounts[0], mail("two", "abc bcd", "2024-06-02T00:00:00Z"))
	for _, a := range accounts {
		tw.save(a, mail("both", "abcd", "2024-06-01T00:00:00Z"))
	}
	rounds := 0
	defer store.SetSearchSnapshotHook(func() { rounds++ })()
	rows, err := w.st.SearchMessages(w.ctx, store.SearchFilter{Scope: storetest.Viewer(t, w.st, u.ID), From: "abcd", Limit: 1})
	w.must(err)
	if len(rows) != 1 || rows[0].SHA256 != namedHash("both") || rounds != 2 {
		t.Errorf("%d rows in %d rounds, want 1 in 2", len(rows), rounds)
	}
	defer store.SetHoldMatchPage(1)()
	id, err := w.st.AddLegalHold(w.ctx, store.NewLegalHold{Name: "h", Reason: "r", OwnerID: &u.ID, Filter: &store.HoldFilter{From: "abcd"}})
	w.must(err)
	if n, err := w.st.MatchLegalHold(w.ctx, id); err != nil || n != 1 {
		t.Errorf("%d messages held %v, want 1", n, err)
	}
}

// TestSearchWorkMem: a search with a word on 1,500 pages keeps an exact
// bitmap of its rows, however little work_mem the connection has.
//
// Counter-proof, fails: no work_mem in LocalSearch.
func TestSearchWorkMem(t *testing.T) {
	w := &readsWorld{offlineWorld: newOfflineWorld(t)}
	u, err := w.st.CreateUser(w.ctx, "u", "h", false)
	w.must(err)
	w.exec(`INSERT INTO accounts (name, host, port, tls_mode, username, password_enc, owner_id) VALUES ('a', 'h', 993, 'tls', 'u', '\x00', $1)`, u.ID)
	w.exec(`INSERT INTO folders (account_id, name, uidvalidity) SELECT id, 'f', 1 FROM accounts`)
	w.exec(`INSERT INTO messages (sha256, store_id, size, stored_path, subject, sent_at)
		SELECT encode(sha256(i::text::bytea), 'hex'), a.store_id, 1, (SELECT string_agg(md5(i || ' ' || k), '') FROM generate_series(1, 45) k), 'quartz', now()
		FROM accounts a, generate_series(1, 9000) i`)
	w.exec(`INSERT INTO message_locations (message_sha256, store_id, folder_id, uidvalidity, uid)
		SELECT m.sha256, m.store_id, f.id, 1, row_number() OVER () FROM messages m, folders f`)
	w.exec(`VACUUM ANALYZE`)
	w.exec(`SET work_mem = '64kB'`)
	r := w.reads(store.SearchFilter{Scope: storetest.Viewer(t, w.st, u.ID), Query: "quartz", Limit: 20}, false)
	if len(r.rows) != 20 {
		t.Fatalf("%d rows", len(r.rows))
	}
	exact, lossy := planTotal(t, r.plans, "Exact Heap Blocks"), planTotal(t, r.plans, "Lossy Heap Blocks")
	if exact < 1400 || lossy != 0 {
		t.Errorf("%v exact and %v lossy blocks, want at least 1,400 and none", exact, lossy)
	}
}

// TestSearchOpenSeparation: while the separation of an account from the
// store of its group is open, its mail still lies in the group's store, and
// searches, the filter "only in the archive" and legal holds find it, by the
// message and by the text of an attachment.
//
// Counter-proof, fails: leave store_separations out of row_stores
// (SearchStores).
func TestSearchOpenSeparation(t *testing.T) {
	st, url := storetest.NewWithURL(t)
	w := &textWorld{t: t, st: st, url: url, c: connect(t, url), ctx: context.Background(), r: newTestRand(), folders: map[int64][]int64{}}
	g, err := st.CreateGroupWith(w.ctx, "shared", true)
	w.must(err)
	u, err := st.CreateUserInGroup(w.ctx, store.NewUser{Name: "ben", PasswordHash: "h", GroupID: g.ID})
	w.must(err)
	a := &store.Account{Kind: store.KindIMAP, Name: "mail", OwnerID: &u.ID, Host: "h", Port: 993, TLSMode: store.TLSModeTLS, Username: "u", PasswordEnc: []byte{1}}
	w.must(st.CreateAccount(w.ctx, a))
	sha := namedHash("m")
	w.save(a, store.MessageMeta{SHA256: sha, Size: 1, StoredPath: "x", Subject: "report",
		IndexData: store.IndexData{HasAttachment: true, AttachmentNames: []string{"scan.pdf"}, ReferenceIDs: []string{}}})
	w.exec(`UPDATE attachment_texts SET body_text = 'quartz'`)
	w.exec(`UPDATE message_locations SET attachment_text_ok = true, gone_at = now()`)
	_, err = st.SwitchStore(w.ctx, a.ID, store.SwitchSeparate)
	w.must(err)
	var open bool
	w.must(w.c.QueryRow(w.ctx, `SELECT EXISTS (SELECT 1 FROM messages m JOIN message_stores s ON s.id = m.store_id
			JOIN store_separations p ON p.from_store = m.store_id JOIN accounts a ON a.id = p.account_id
			WHERE m.sha256 = $1 AND a.id = $2 AND a.store_id <> m.store_id AND m.store_id <> 0 AND s.retired_at IS NULL AND p.finished_at IS NULL)`,
		sha, a.ID).Scan(&open))
	if !open {
		t.Fatal("the message does not lie in the group's active store with an open separation")
	}
	sc := storetest.Viewer(t, st, u.ID)
	for name, f := range map[string]store.SearchFilter{
		"subject": {Query: "report"}, "attachment text": {Query: "quartz"}, "attachment name": {Attachment: "scan"},
		"gone": {Gone: true}, "gone and attachment text": {Query: "quartz", Gone: true},
	} {
		f.Scope, f.Limit = sc, 10
		rows, err := st.SearchMessages(w.ctx, f)
		w.must(err)
		threads, err := st.SearchThreads(w.ctx, f)
		w.must(err)
		if len(rows) != 1 || len(threads) != 1 || rows[0].SHA256 != sha || threads[0].SHA256 != sha {
			t.Errorf("%s: %d messages, %d conversations, want the one", name, len(rows), len(threads))
		}
		if f.Gone {
			continue
		}
		id, err := st.AddLegalHold(w.ctx, store.NewLegalHold{Name: name, Reason: "r", AccountID: &a.ID, Filter: &store.HoldFilter{Query: f.Query, Attachment: f.Attachment}})
		w.must(err)
		if n, err := st.MatchLegalHold(w.ctx, id); err != nil || n != 1 {
			t.Errorf("%s: %d messages held (%v), want 1", name, n, err)
		}
	}
}

// planTotal adds up a figure of all nodes of plans in JSON.
func planTotal(t *testing.T, plans []string, figure string) (sum float64) {
	t.Helper()
	var add func(node map[string]any)
	add = func(node map[string]any) {
		v, _ := node[figure].(float64)
		sum += v
		children, _ := node["Plans"].([]any)
		for _, c := range children {
			add(c.(map[string]any))
		}
	}
	for _, p := range plans {
		var parsed []map[string]any
		if err := json.Unmarshal([]byte(p), &parsed); err != nil {
			t.Fatal(err)
		}
		add(parsed[0]["Plan"].(map[string]any))
	}
	return sum
}
