package store_test

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// readsWorld is an archive for counting what a search with a text reads:
// the reader's import account (folders f1 and f2) and journal, a journal of
// somebody else that ann reads by one address, and 40 accounts of others.
// Autovacuum is off, and VACUUM ANALYZE runs once at the end.
type readsWorld struct {
	*offlineWorld
	scopes map[string]store.Scope
}

const (
	readsWord  = "quartz"
	readsOther = "bluebk" // as long, without a common run of three letters
)

// readsMail is what others hold in a readsWorld: messages with the word in
// every field instead of the other word.
type readsMail struct {
	foreign int  // of the 3,000 foreign ones
	copies  bool // others hold the reader's own hits, not as many other messages
	hidden  int  // of the 1,000 that lie in accounts read in part, outside the grant
	// of the 1,200 that lie there in conversations with a message inside it
	talk bool
	// The foreign messages belong to conversations of the reader and are
	// the newest of them.
	joined bool
	older  int // more messages of the reader, all from before 2024
	// The reader's newest conversations have so many more messages from
	// before 2024 and from after it.
	outside int
	// Folders "small" with old mail: ten messages the reader may open in own,
	// and in granted by address, five in annown, and so many they may not, in both and in the
	// accounts of others.
	small       bool
	smallHidden int
	// So many old messages, a quarter of them in own, whose rows lie mixed
	// with those of others and in no order of date.
	mixed int
	// So many messages of others, each with the word, on the day 2024-01-10,
	// or so many hours after it.
	window, windowAfter int
	// So many messages in own outside the grant, the newest there, and
	// whether they belong to the reader's conversation own1000.
	chats    int
	chatting bool
}

func newReadsWorld(t *testing.T, c readsMail) *readsWorld {
	t.Helper()
	w := &readsWorld{offlineWorld: newOfflineWorld(t)}
	// A server with synchronous_commit off (a test server may have it) flushes
	// a commit later; until then VACUUM does not mark its rows visible to all,
	// and an index-only scan reads their pages, now more, now fewer.
	w.exec(`SET synchronous_commit = on`)
	for _, table := range strings.Fields(w.str(`SELECT string_agg(format('%I', relname), ' ') FROM pg_class WHERE relkind = 'r' AND relnamespace = 'public'::regnamespace`)) {
		w.exec(`ALTER TABLE ` + table + ` SET (autovacuum_enabled = false)`)
	}
	w.exec(`INSERT INTO customer_groups (name, deduplicate) VALUES ('reads', false)`)
	w.exec(`INSERT INTO users (name, password_hash, group_id) SELECT n, 'x', g.id FROM customer_groups g, unnest(ARRAY['reader', 'ann', 'others']) n WHERE g.name = 'reads'`)
	w.exec(`INSERT INTO accounts (name, kind, host, port, tls_mode, username, password_enc, owner_id)
		SELECT x.name, 'imap', 'h', 993, 'tls', 'u', '\x00', u.id
		FROM (SELECT 'reader' AS owner, 'own' AS name UNION ALL SELECT 'ann', 'annown'
		      UNION ALL SELECT 'others', 'other' || i FROM generate_series(1, 40) i) x
		JOIN users u ON u.name = x.owner`)
	account := map[string]int64{}
	user := map[string]*store.User{}
	for _, name := range []string{"reader", "ann", "others"} {
		var id int64
		w.must(w.c.QueryRow(w.ctx, `SELECT id FROM users WHERE name = $1`, name).Scan(&id))
		user[name] = &store.User{ID: id, Name: name}
	}
	for name, owner := range map[string]string{"journal": "reader", "granted": "others"} {
		a := &store.Account{Name: name, Enabled: true, OwnerID: &user[owner].ID}
		w.must(w.st.CreateSMTPAccount(w.ctx, a, []string{name + "@archive.test"}))
		if name == "granted" {
			_, err := w.st.AddAddressAccess(w.ctx, a.Ref(), user["ann"].ID, "ann@example.com", "2020-01-01", "2030-01-01")
			w.must(err)
		}
	}
	w.exec(`INSERT INTO folders (account_id, name, uidvalidity) SELECT a.id, 'f' || i, 1 FROM accounts a, generate_series(1, 3) i ORDER BY a.id, i`)

	word := func(cond string) string {
		return fmt.Sprintf("CASE WHEN %s THEN '%s' ELSE '%s' END", cond, readsWord, readsOther)
	}
	// What the readers may open: 1 in 25 has the word.
	w.mail(`SELECT 'own' || i, 'own', 'f' || (i % 2 + 1), ` + word("i % 25 = 0") + `, 'own@example.com', 'own' || i, i FROM generate_series(1, 2000) i`)
	w.mail(`SELECT 'journal' || i, 'journal', 'f1', ` + word("i % 25 = 0") + `, 'own@example.com', 'journal' || i, i FROM generate_series(1, 500) i`)
	w.mail(`SELECT 'granted' || i, 'granted', 'f1', ` + word("i % 25 = 0") + `, 'ann@example.com', 'granted' || i, i FROM generate_series(1, 500) i`)
	// What they may not: in the same accounts, and in those of others.
	hidden := word(fmt.Sprintf("i <= %d", c.hidden))
	w.mail(`SELECT 'hidden-a' || i, 'granted', 'f1', ` + hidden + `, 'bob@example.com', 'hidden-a' || i, 3 * i FROM generate_series(1, 1000) i`)
	w.mail(`SELECT 'hidden-f' || i, 'own', 'f3', ` + hidden + `, 'own@example.com', 'hidden-f' || i, 3 * i FROM generate_series(1, 1000) i`)
	talk := word(fmt.Sprintf("%v", c.talk))
	w.mail(`SELECT 'talk-a' || i, 'granted', 'f1', ` + talk + `, 'bob@example.com', 'granted' || (25 * (i % 20 + 1)), 3 * i FROM generate_series(1, 600) i`)
	w.mail(`SELECT 'talk-f' || i, 'own', 'f3', ` + talk + `, 'own@example.com', 'own' || (25 * (i % 20 + 1)), 3 * i FROM generate_series(1, 600) i`)
	foreignThread := `'foreign' || i`
	if c.joined {
		foreignThread = `'own' || (2000 - i % 60)`
	}
	w.mail(`SELECT 'foreign' || i, 'other' || (i % 40 + 1), 'f1', ` + word(fmt.Sprintf("i <= %d", c.foreign)) + `, 'own@example.com', ` + foreignThread + `, 3000 + i FROM generate_series(1, 3000) i`)
	w.mail(`SELECT 'older' || i, 'own', 'f1', '` + readsOther + `', 'own@example.com', 'older' || i, -i FROM generate_series(1, ` + fmt.Sprint(c.older) + `) i`)
	w.mail(`SELECT 'outside' || i, 'own', 'f1', '` + readsOther + `', 'own@example.com', 'hidden-f' || (1000 - i % 20), CASE i % 2 WHEN 0 THEN 9000 + i ELSE -i END FROM generate_series(1, ` + fmt.Sprint(c.outside) + `) i`)
	w.mail(`SELECT 'window' || i, 'other' || (i % 40 + 1), 'f1', '` + readsWord + `', 'own@example.com', 'window' || i, 216 + i % 24 + ` + fmt.Sprint(c.windowAfter) + ` FROM generate_series(1, ` + fmt.Sprint(c.window) + `) i`)
	w.mail(`SELECT 'mixed' || i, CASE i % 4 WHEN 0 THEN 'own' ELSE 'other' || (i % 40 + 1) END, CASE i % 40 WHEN 0 THEN 'f2' ELSE 'f1' END, '` + readsOther + `', 'own@example.com', 'mixed' || i, -(i::bigint * 7919 % 100003)
		FROM generate_series(1, ` + fmt.Sprint(c.mixed) + `) i`)
	chat := `'chat' || i`
	if c.chatting {
		chat = `'own1000'`
	}
	w.mail(`SELECT 'chat' || i, 'own', 'f3', '` + readsOther + `', 'own@example.com', ` + chat + `, 4000 + i FROM generate_series(1, ` + fmt.Sprint(c.chats) + `) i`)
	if c.small {
		w.exec(`INSERT INTO folders (account_id, name, uidvalidity) SELECT id, 'small', 1 FROM accounts WHERE name <> 'journal' ORDER BY id`)
		w.mail(`SELECT 'small' || a || i, a, 'small', '` + readsOther + `', 'ann@example.com', 'small' || a || i, i FROM generate_series(1, 10) i, unnest(ARRAY['own', 'granted']) a`)
		w.mail(`SELECT 'small-ann' || i, 'annown', 'small', '` + readsOther + `', 'ann@example.com', 'small-ann' || i, i FROM generate_series(1, 5) i`)
		// In own outside the period, in granted to another address.
		w.mail(`SELECT 'small-hidden' || a || i, a, 'small', '` + readsOther + `', 'bob@example.com', 'small-hidden' || a || i, CASE a WHEN 'own' THEN -i ELSE i END
			FROM generate_series(1, ` + fmt.Sprint(c.smallHidden) + `) i, unnest(ARRAY['own', 'granted', 'other1', 'other2']) a`)
	}
	if c.copies {
		w.mail(`SELECT 'own' || (25 * i), 'other' || j, 'f2', '` + readsWord + `', 'own@example.com', 'own' || (25 * i), 25 * i FROM generate_series(1, 80) i, generate_series(1, 40) j`)
	} else {
		w.mail(`SELECT 'copied' || i, 'other' || j, 'f2', '` + readsOther + `', 'own@example.com', 'copied' || i, 25 * i FROM generate_series(1, 80) i, generate_series(1, 40) j`)
	}
	w.exec(`VACUUM ANALYZE`)

	rows, err := w.c.Query(w.ctx, `SELECT name, id FROM accounts`)
	w.must(err)
	var name string
	var id int64
	_, err = pgx.ForEachRow(rows, []any{&name, &id}, func() error { account[name] = id; return nil })
	w.must(err)
	folder := func(account int64, name string) int64 {
		var id int64
		w.must(w.c.QueryRow(w.ctx, `SELECT id FROM folders WHERE account_id = $1 AND name = $2`, account, name).Scan(&id))
		return id
	}
	reader, ann := storetest.Viewer(t, w.st, user["reader"].ID), storetest.Viewer(t, w.st, user["ann"].ID)
	others := storetest.Viewer(t, w.st, user["others"].ID)
	own := account["own"]
	visible := []int64{folder(own, "f1"), folder(own, "f2")}
	from, until := day("2024-01-01T00:00:00Z"), day("2025-01-01T00:00:00Z")
	w.scopes = map[string]store.Scope{
		"everything":         reader,
		"journal":            reader.Only(account["journal"]),
		"address":            ann.Only(account["granted"]),
		"address and own":    ann,
		"folders":            reader.Restrict(map[int64][]int64{own: visible}, nil, nil),
		"folders and period": reader.Restrict(map[int64][]int64{own: visible}, &from, &until),
		// As an auditor has it: one account in full, one by folders.
		"full, folders and period": reader.Restrict(map[int64][]int64{own: visible, account["journal"]: nil}, &from, &until),
		"others by period":         others.Restrict(nil, &from, &until),
		"period":                   reader.Restrict(nil, &from, &until),
		"full and folders":         reader.Restrict(map[int64][]int64{own: visible, account["journal"]: nil}, nil, nil),
	}
	if c.small {
		w.scopes["address, folders and period"] = ann.Restrict(map[int64][]int64{account["granted"]: nil, account["annown"]: {folder(account["annown"], "small")}}, &from, &until)
	}
	return w
}

// mail adds a location, the message in the account's store, its attachment
// text and in a journal its envelope for each row (message, account,
// folder, word, recipient, thread, day) of rows. Only a message with the
// word counts as one with an attachment (see TestListReadsOwnStoresOnly).
func (w *readsWorld) mail(rows string) {
	w.t.Helper()
	for _, sql := range []string{
		`SET session_replication_role = replica`,
		`CREATE TEMP TABLE reads_seed AS
			SELECT encode(sha256(r.name::bytea), 'hex') AS sha, r.*, a.store_id, a.id AS account_id, a.kind, f.id AS folder_id, row_number() OVER () AS n
			FROM (` + rows + `) r (name, account, folder, word, rcpt, thread, day) JOIN accounts a ON a.name = r.account JOIN folders f ON f.account_id = a.id AND f.name = r.folder`,
		`INSERT INTO messages (sha256, store_id, size, stored_path, subject, from_addr, to_addr, attachment_names, has_attachment, body_text, message_id, thread_id, reference_ids, sent_at, index_version)
			SELECT sha, store_id, 1000, 'x', 'report ' || word, word || '@example.com', word || '.rcpt@example.com', word || '.pdf', word = '` + readsWord + `', 'text ' || word, name, thread, '{}',
			       timestamptz '2024-01-01 00:00Z' + day * interval '1 hour', 3 FROM reads_seed ORDER BY n`,
		`INSERT INTO message_locations (message_sha256, store_id, folder_id, uidvalidity, uid, attachment_text_ok, gone_at)
			SELECT sha, store_id, folder_id, 1, (SELECT coalesce(max(uid), 0) FROM message_locations) + n, true, CASE WHEN word = '` + readsWord + `' THEN now() END FROM reads_seed ORDER BY n`,
		`INSERT INTO attachment_texts (message_sha256, store_id, part_index, filename, status, body_text)
			SELECT sha, store_id, 1, word || '.pdf', 'ok', 'attached ' || word FROM reads_seed ORDER BY n`,
		`INSERT INTO envelopes (location_id, account_id, mail_from, rcpt_to, rcpt_text, received_at, addr_keys)
			SELECT l.id, s.account_id, 'a@example.com', ARRAY[s.rcpt, s.word || '.bcc@example.com'], s.rcpt || E'\n' || s.word || '.bcc@example.com', '2024-06-01', ARRAY[s.rcpt, s.word || '.bcc@example.com']
			FROM reads_seed s JOIN message_locations l ON l.message_sha256 = s.sha AND l.folder_id = s.folder_id WHERE s.kind = 'smtp' ORDER BY s.n`,
		`DROP TABLE reads_seed`,
		`RESET session_replication_role`,
	} {
		w.exec(sql)
	}
}

// readsFilters has the word in every field a search can name.
func readsFilters() map[string]store.SearchFilter {
	return map[string]store.SearchFilter{
		"text":       {Query: readsWord},
		"from":       {From: readsWord},
		"to":         {To: readsWord},
		"attachment": {Attachment: readsWord},
		"gone":       {Gone: true},
		"negation":   {Query: "report -" + readsWord, Before: ptr(day("2024-01-08T00:00:00Z"))},
		// Without a text.
		"list":           {},
		"has attachment": {HasAttachment: true},
		"folder":         {Folder: "f1"},
	}
}

// searchReads is what a search returned and read.
type searchReads struct {
	rows   []string
	tuples map[string]int64 // rows each table and index gave, by name
	pages  map[string]int64 // blocks of the nodes that read them, likewise
	blocks int64
	// lookups are the questions to an index.
	lookups int64
	// strays are the scans of messages by an index without the store.
	strays []string
	// names are those of the statements, plans their plans.
	names, plans []string
	// given is how many candidates each page statement got.
	given []int
}

// storeIndexes are the indexes of messages with the store in the key. A
// search reads messages by store only, see TestSearchReadsOwnStoresOnly,
// TestListReadsOwnStoresOnly and TestSearchFilterPlans.
var storeIndexes = map[string]bool{
	"messages_pkey": true, "messages_sha_size_idx": true, "messages_keys_idx": true, "messages_store_sort_idx": true, "messages_thread_idx": true,
}

// reads runs a search and then each of its statements again under EXPLAIN
// ANALYZE, in a transaction of the same kind (see explain).
func (w *readsWorld) reads(f store.SearchFilter, threads bool) searchReads {
	w.t.Helper()
	var sent []sentStatement
	st, err := store.Open(w.ctx, w.url, store.WithQueryStartArgsHook(func(sql string, args []any) {
		sent = append(sent, sentStatement{sql, args})
	}))
	w.must(err)
	defer st.Close()
	list := st.SearchMessages
	if threads {
		list = st.SearchThreads
	}
	rows, err := list(w.ctx, f)
	w.must(err)
	out := searchReads{tuples: map[string]int64{}, pages: map[string]int64{}}
	for _, r := range rows {
		out.rows = append(out.rows, fmt.Sprint(r.SHA256, r.SortAt.UTC(), r.Thread, r.Count, r.Snippet, r.MatchedAttachment != nil))
	}
	tx, err := w.c.BeginTx(w.ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	w.must(err)
	defer func() { _ = tx.Rollback(w.ctx) }()
	for _, s := range sent {
		switch s.queryName() {
		case "":
			continue // begin, rollback
		case "LocalSearch", "LocalList":
			_, err := tx.Exec(w.ctx, s.sql, s.args...)
			w.must(err)
			continue
		}
		if n := s.queryName(); n == "SearchMessagesPage" || n == "SearchThreadsPage" {
			shas := 0
			for _, a := range s.args {
				if v, ok := a.([]string); ok {
					shas = max(shas, len(v)) // the only long list of texts
				}
			}
			out.given = append(out.given, shas)
		}
		raw, root, blocks := w.explain(tx, s)
		out.blocks += blocks
		out.count(root)
		if len(out.strays) > 0 {
			w.t.Errorf("%+v, threads %v: %s reads messages of every store: %v", f, threads, s.queryName(), out.strays)
			out.strays = nil
		}
		out.names, out.plans = append(out.names, s.queryName()), append(out.plans, raw)
	}
	return out
}

// explain returns the plan of a statement as run, its root and the blocks read.
// These include PostgreSQL's own catalogs: changes in any database of the
// server can make the session drop what it keeps of them, and it then reads
// some 150 blocks more, mostly to plan scope_address_granted again. So the
// statement runs until a run reads no fewer blocks than the least before it,
// and that one counts. What it reads of the archive is the same in each run:
// they share a snapshot.
func (w *readsWorld) explain(tx pgx.Tx, s sentStatement) (raw string, root map[string]any, blocks int64) {
	w.t.Helper()
	for range 10 {
		var again []byte
		w.must(tx.QueryRow(w.ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+s.sql, s.args...).Scan(&again))
		var plans []map[string]any
		w.must(json.Unmarshal(again, &plans))
		r := plans[0]["Plan"].(map[string]any)
		n := int64(r["Shared Hit Blocks"].(float64) + r["Shared Read Blocks"].(float64))
		if root != nil && n >= blocks {
			break
		}
		raw, root, blocks = string(again), r, n
	}
	return raw, root, blocks
}

// count adds what the plan's scans read: the rows of each table, those a
// filter or a recheck removed included, the blocks of each scan, and how
// often an index was asked. A bitmap's rows are those of its heap scan.
func (r *searchReads) count(node map[string]any) {
	num := func(key string) float64 { v, _ := node[key].(float64); return v }
	table, _ := node["Relation Name"].(string)
	index, _ := node["Index Name"].(string)
	if node["Node Type"] == "Index Only Scan" {
		table = index
	}
	if table != "" {
		r.tuples[table] += int64(num("Actual Loops")*(num("Actual Rows")+num("Rows Removed by Filter")+num("Rows Removed by Index Recheck")) + 0.5)
	}
	if strings.HasPrefix(index, "messages_") && !storeIndexes[index] {
		r.strays = append(r.strays, fmt.Sprintf("%s, %.0f rows given, %.0f removed", index, num("Actual Rows"), num("Rows Removed by Filter")))
	}
	if index != "" {
		r.lookups += int64(num("Actual Loops"))
	}
	if table != "" || index != "" {
		r.pages[cmp.Or(index, table)] += int64(num("Shared Hit Blocks") + num("Shared Read Blocks"))
	}
	children, _ := node["Plans"].([]any)
	for _, c := range children {
		r.count(c.(map[string]any))
	}
}

type readsKey struct {
	scope   string
	filter  string
	threads bool
}

// readsBaseline caches EXPLAIN ANALYZE measurements of an unmodified
// comparison world across the subtests of one test.
type readsBaseline struct {
	w     *readsWorld
	cache map[readsKey]searchReads
}

func newReadsBaseline(w *readsWorld) *readsBaseline {
	return &readsBaseline{w: w, cache: map[readsKey]searchReads{}}
}

func (b *readsBaseline) reads(scope, filterName string, f store.SearchFilter, threads bool) searchReads {
	b.w.t.Helper()
	k := readsKey{scope: scope, filter: filterName, threads: threads}
	if r, ok := b.cache[k]; ok {
		return r
	}
	f.Scope = b.w.scopes[scope]
	r := b.w.reads(f, threads)
	b.cache[k] = r
	return r
}

type recordedReads struct {
	reads searchReads
	paths []bool
}

// sameReads compares the searches of all scopes and filters in two
// worlds: the same rows, the same number of rows read from each table, and
// blocks within 1 %, at least 3: a page more or less of an index with other
// keys on it. With copies, the entries of one hash, and with threads those
// of one thread key, can go on on the next page of an index, for some of the
// questions to it.
func sameReads(t *testing.T, a *readsWorld, b *readsBaseline, scopes []string, copies bool) {
	t.Helper()
	sameReadsRecorded(t, a, b, scopes, copies, nil)
}

// sameReadsRecorded is sameReads and, when record is non-nil, captures each
// a.reads result along with the SetAddressPathHook calls observed solely
// during a.reads (never during b.reads).
func sameReadsRecorded(t *testing.T, a *readsWorld, b *readsBaseline, scopes []string, copies bool, record map[readsKey]recordedReads) {
	t.Helper()
	for _, scope := range scopes {
		if _, ok := a.scopes[scope]; !ok {
			t.Fatalf("no scope %q", scope)
		}
		filters := readsFilters()
		for _, name := range slices.Sorted(maps.Keys(filters)) {
			for _, threads := range []bool{false, true} {
				fa, fb := filters[name], filters[name]
				fa.Scope, fa.Limit, fb.Limit = a.scopes[scope], 20, 20
				var ra searchReads
				if record != nil {
					var paths []bool
					restore := store.SetAddressPathHook(func(narrowed bool) { paths = append(paths, narrowed) })
					ra = a.reads(fa, threads)
					restore()
					record[readsKey{scope: scope, filter: name, threads: threads}] = recordedReads{reads: ra, paths: paths}
				} else {
					ra = a.reads(fa, threads)
				}
				rb := b.reads(scope, name, fb, threads)
				what := fmt.Sprintf("%s, %s, threads %v", scope, name, threads)
				if !slices.Equal(ra.rows, rb.rows) || len(ra.rows) == 0 && name != "negation" && (name != "gone" || !journals[scope]) {
					t.Errorf("%s: rows differ, or there are none:\n%s\n\n%s", what, strings.Join(ra.rows, "\n"), strings.Join(rb.rows, "\n"))
				}
				if d := differing(ra.tuples, rb.tuples); d != "" {
					t.Errorf("%s: read%s", what, d)
				}
				allowed := max(3, rb.blocks/100)
				if copies {
					allowed = max(allowed, rb.lookups/map[bool]int64{false: 3, true: 2}[threads])
				}
				if diff := max(ra.blocks-rb.blocks, rb.blocks-ra.blocks); diff > allowed {
					t.Errorf("%s: %d blocks, against %d, in %d lookups; by node:%s", what, ra.blocks, rb.blocks, rb.lookups, differing(ra.pages, rb.pages))
				}
			}
		}
	}
}

// differing lists the entries of a that are different in b.
func differing(a, b map[string]int64) string {
	var out strings.Builder
	all := maps.Clone(a)
	maps.Copy(all, b)
	for _, k := range slices.Sorted(maps.Keys(all)) {
		if a[k] != b[k] {
			fmt.Fprintf(&out, " %s %d, against %d;", k, a[k], b[k])
		}
	}
	return out.String()
}

// journals are the scopes without a mailbox: the filter gone never lists
// their mail.
var journals = map[string]bool{"journal": true, "address": true, "address and own": true}

var readsScopes = []string{"everything", "journal", "address", "address and own", "folders", "folders and period", "period", "full and folders"}

// TestSearchReadsOwnStoresOnly: a search reads rows of its reader's stores
// only, so the same ones in every archive of this test.
//
// Counter-proofs, each fails: ask the indexes for the keys without the
// store; no fence (OFFSET 0) around the lookups of the page statement; the
// locations of a candidate by its hash alone; the texts of a candidate by
// its hash alone; the index messages_thread_idx without the store; the look
// for a newer message in every store.
func TestSearchReadsOwnStoresOnly(t *testing.T) {
	none := newReadsBaseline(newReadsWorld(t, readsMail{}))
	t.Run("the word", func(t *testing.T) { sameReads(t, newReadsWorld(t, readsMail{foreign: 3000}), none, readsScopes, false) })
	t.Run("copies", func(t *testing.T) { sameReads(t, newReadsWorld(t, readsMail{copies: true}), none, readsScopes, true) })
	t.Run("newer messages", func(t *testing.T) { sameReads(t, newReadsWorld(t, readsMail{joined: true}), none, readsScopes, false) })
}

// TestListPeriod: with a period on the scope, a list of messages or of
// conversations reads nothing the reader has outside it.
//
// Counter-proofs, each fails: collect the messages of the period
// (textSearcher.readInPart without listed): it reads all of them; no end of
// the period in the look for a newer message; no start of it in the count.
func TestListPeriod(t *testing.T) {
	w := newReadsWorld(t, readsMail{older: 3000})
	with := newReadsWorld(t, readsMail{outside: 400})
	for _, threads := range []bool{false, true} {
		for _, scope := range []string{"period", "everything"} {
			got := w.reads(store.SearchFilter{Scope: w.scopes[scope], Limit: 20}, threads)
			// 20 rows of 2 stores in one round, each looked up a few times.
			if n := got.tuples["messages"]; len(got.rows) != 20 || n == 0 || n > 400 {
				t.Errorf("%s, threads %v: %d rows from %d messages, want 20 from at most 400", scope, threads, len(got.rows), n)
			}
		}
		// Nor other messages of the conversations it lists.
		f := store.SearchFilter{Limit: 20}
		f.Scope = with.scopes["period"]
		a := with.reads(f, threads)
		f.Scope = w.scopes["period"]
		b := w.reads(f, threads)
		if !slices.Equal(a.rows, b.rows) || len(a.rows) != 20 {
			t.Errorf("threads %v, with messages outside the period, other rows: %v, want %v", threads, a.rows, b.rows)
		}
		if d := differing(a.tuples, b.tuples); d != "" {
			t.Errorf("threads %v, with messages outside the period: read%s", threads, d)
		}
		older := w.reads(store.SearchFilter{Scope: w.scopes["period"], Limit: 20, Before: ptr(day("2024-01-01T00:00:00Z"))}, threads)
		if len(older.rows) != 0 || older.tuples["messages"] != 0 {
			t.Errorf("threads %v, before the period: %d rows from %d messages, want none", threads, len(older.rows), older.tuples["messages"])
		}
	}
}

// TestListFolder: a list of a folder with little
// and old mail reads about that, not the mailbox around it, and nothing for
// a folder that is not there or that the reader may not open; tuple counts
// match across both fixtures of this test.
//
// Counter-proofs, each fails: walk on by date (no textSearcher.byFolder); in
// byFolder treat a scope with a period like one without; take the folders the
// reader may not open too; read the accounts
// without such a folder too (nameFolders keeps all); leave out the accounts
// read by address; LocalList before prepare; after byFolder keep the size
// the rounds have grown to.
func TestListFolder(t *testing.T) {
	w := newReadsWorld(t, readsMail{older: 3000, small: true})
	hidden := newReadsWorld(t, readsMail{older: 3000, small: true, smallHidden: 1000})
	for _, c := range []struct {
		scope string
		rows  int
		// most is how many rows of messages the list may read: two rounds of
		// candidates by date, then the folder. An account by address gives
		// the 510 messages the reader may open, a period those within it.
		most int64
		same bool // the hidden mail is hidden from this scope
	}{
		{"everything", 10, 600, false}, {"address", 10, 1300, true}, {"address and own", 15, 1300, true}, {"period", 10, 4500, true}, {"folders", 0, 0, true},
		{"full and folders", 0, 0, true}, {"journal", 0, 0, true},
	} {
		for _, threads := range []bool{false, true} {
			f := store.SearchFilter{Scope: w.scopes[c.scope], Folder: "small", Limit: 20}
			got := w.reads(f, threads)
			t.Logf("%s, threads %v: %d messages read", c.scope, threads, got.tuples["messages"])
			if n := got.tuples["messages"]; len(got.rows) != c.rows || n > c.most {
				t.Errorf("%s, threads %v: %d rows from %d messages, want %d from at most %d", c.scope, threads, len(got.rows), n, c.rows, c.most)
			}
			if c.same {
				f.Scope = hidden.scopes[c.scope]
				other := hidden.reads(f, threads)
				if !slices.Equal(got.rows, other.rows) {
					t.Errorf("%s, threads %v: other rows with hidden mail in such folders:\n%s\n\n%s", c.scope, threads, strings.Join(other.rows, "\n"), strings.Join(got.rows, "\n"))
				}
				if d := differing(other.tuples, got.tuples); d != "" {
					t.Errorf("%s, threads %v: with hidden mail in such folders: read%s", c.scope, threads, d)
				}
			}
			f.Scope, f.Folder = w.scopes[c.scope], "nowhere"
			if none := w.reads(f, threads); len(none.rows) != 0 || none.tuples["messages"]+none.tuples["message_locations"] != 0 {
				t.Errorf("%s, threads %v, no such folder: %d rows, read %v", c.scope, threads, len(none.rows), none.tuples)
			}
		}
	}
	// A folder with 100 old messages, more than a page: once they are
	// collected, the page statement gets as few as in the first round.
	old := newReadsWorld(t, readsMail{older: 3000, mixed: 4000})
	for _, threads := range []bool{false, true} {
		got := old.reads(store.SearchFilter{Scope: old.scopes["everything"], Folder: "f2", Before: ptr(day("2023-08-01T00:00:00Z")), Limit: 20}, threads)
		if g := got.given; len(got.rows) != 20 || !slices.Contains(got.names, "FolderMessages") || g[len(g)-1] > g[0] {
			t.Errorf("old folder, threads %v: %d rows, candidates of the page statements %v, want 20 and at the end no more than at first; %v", threads, len(got.rows), g, got.names)
		}
	}
}

// TestListFoldersAndPeriod: a list goes through accounts of which the reader
// may open chosen folders within a period by date, without collecting what
// they may open there. If two rounds do not fill the page, since the newest
// mail there is not for them, it collects that once and walks on in the
// other accounts only.
//
// Counter-proofs, each fails: collect at once (readInPart without the case
// for them); no byPeriod in run; byPeriod leaves these accounts in indexed;
// byPeriod runs readInPart again, and with it VisibleByAddress; over the
// limit byPeriod drops the messages by address; after byPeriod keep the size
// the rounds have grown to.
func TestListFoldersAndPeriod(t *testing.T) {
	w := newReadsWorld(t, readsMail{small: true})
	calls := func(r searchReads, name string) (n int) {
		for _, x := range r.names {
			if x == name {
				n++
			}
		}
		return n
	}
	for _, threads := range []bool{false, true} {
		for _, scope := range []string{"folders and period", "full, folders and period"} {
			for _, c := range []struct {
				name           string
				f              store.SearchFilter
				periods, dates int // calls of VisibleByPeriod, most of ScopeNewest
			}{
				// Of the mail before March 5 in 8 is for the reader, of the
				// newest none.
				{"the page fills", store.SearchFilter{Before: ptr(day("2024-03-01T00:00:00Z"))}, 0, 2},
				{"a later page fills", store.SearchFilter{CursorAt: ptr(day("2024-02-01T00:00:00Z")), CursorSHA: strings.Repeat("8", 64)}, 0, 2},
				{"only older mail", store.SearchFilter{}, 1, map[string]int{"folders and period": 2, "full, folders and period": 3}[scope]},
			} {
				c.f.Scope, c.f.Limit = w.scopes[scope], 20
				got := w.reads(c.f, threads)
				if len(got.rows) != 20 {
					t.Errorf("%s, %s, threads %v: %d rows, want 20", scope, c.name, threads, len(got.rows))
				}
				if p, d := calls(got, "VisibleByPeriod"), calls(got, "ScopeNewest"); p != c.periods || d > c.dates {
					t.Errorf("%s, %s, threads %v: VisibleByPeriod %d times, ScopeNewest %d times, want %d and at most %d", scope, c.name, threads, p, d, c.periods, c.dates)
				}
				// Once collected, the page statement gets as few candidates as
				// in the first round.
				if g := got.given; c.periods > 0 && (len(g) < 2 || g[len(g)-1] > g[0]) {
					t.Errorf("%s, %s, threads %v: candidates of the page statements %v, want at the end no more than at first", scope, c.name, threads, g)
				}
			}
		}
		// Of the messages by address few lie in the folder, so the list
		// needs the third round. With the five of annown they are 515: over
		// the limit those by address stay, and the walk goes on.
		for _, limit := range []int{20000, 512} {
			restore := store.SetMaxAddressMatches(limit)
			got := w.reads(store.SearchFilter{Scope: w.scopes["address, folders and period"], Folder: "small", Limit: 20}, threads)
			restore()
			if a, p := calls(got, "VisibleByAddress"), calls(got, "VisibleByPeriod"); len(got.rows) != 15 || a != 1 || p != 1 {
				t.Errorf("by address, limit %d, threads %v: %d rows, VisibleByAddress %d times, VisibleByPeriod %d times, want 15, 1 and 1", limit, threads, len(got.rows), a, p)
			}
		}
	}
}

// TestLimitedConversation: with a thread filter, an account limited by
// chosen folders and a period is collected in readInPart rather than walked
// by date, reading the same across both fixtures of this test.
//
// Counter-proof, fails: in readInPart read such an account by date with a
// thread too.
func TestLimitedConversation(t *testing.T) {
	in, out := newReadsWorld(t, readsMail{chats: 400, chatting: true}), newReadsWorld(t, readsMail{chats: 400})
	for _, scope := range []string{"folders and period", "full, folders and period"} {
		f := store.SearchFilter{Thread: "own1000", Limit: 20}
		f.Scope = in.scopes[scope]
		a := in.reads(f, false)
		f.Scope = out.scopes[scope]
		b := out.reads(f, false)
		if !slices.Equal(a.rows, b.rows) || len(a.rows) == 0 {
			t.Errorf("%s: rows differ, or there are none:\n%s\n\n%s", scope, strings.Join(a.rows, "\n"), strings.Join(b.rows, "\n"))
		}
		if d := differing(a.tuples, b.tuples); d != "" {
			t.Errorf("%s: with hidden mail in the conversation: read%s", scope, d)
		}
		if diff := max(a.blocks-b.blocks, b.blocks-a.blocks); diff > max(3, b.blocks/100) {
			t.Errorf("%s: %d blocks with hidden mail in the conversation, %d without", scope, a.blocks, b.blocks)
		}
	}
}

// TestListReadsOwnStoresOnly: a list with a date filter, on a later page or
// for messages with an attachment reads messages by store only, within 1 %
// or 3 across both fixtures as in sameReads. (For the count the planner may
// choose between the two indexes with the store; reads checks the indexes of
// every search.)
//
// Counter-proofs, each fails: has_attachment alone in ScopeNewest; sort_at
// alone in the date filter or in the cursor of ScopeNewest, in the date filter
// of VisibleByPeriod, of the count.
// (In the look for a newer message: TestListPeriod fails.)
func TestListReadsOwnStoresOnly(t *testing.T) {
	few := newReadsWorld(t, readsMail{older: 3000, window: 200, windowAfter: 5000})
	many := newReadsWorld(t, readsMail{older: 3000, foreign: 3000, window: 200})
	scopes := []string{"everything", "period", "folders and period", "address and own", "others by period"}
	for name, f := range map[string]store.SearchFilter{
		"attachments":           {HasAttachment: true},
		"attachments in a day":  {HasAttachment: true, After: ptr(day("2024-01-10T00:00:00Z")), Before: ptr(day("2024-01-11T00:00:00Z"))},
		"a day":                 {After: ptr(day("2024-01-10T00:00:00Z")), Before: ptr(day("2024-01-11T00:00:00Z"))},
		"a day of others":       {After: ptr(day("2024-04-28T00:00:00Z")), Before: ptr(day("2024-04-29T00:00:00Z"))},
		"attachments of others": {HasAttachment: true, After: ptr(day("2024-04-28T00:00:00Z")), Before: ptr(day("2024-04-29T00:00:00Z"))},
		"an hour":               {After: ptr(day("2024-01-10T12:00:00Z")), Before: ptr(day("2024-01-10T13:00:00Z"))},
		// The next page near the oldest mail: the cursor bounds the dates too.
		"cursor at the oldest":                    {CursorAt: ptr(day("2023-09-01T00:00:00Z")), CursorSHA: strings.Repeat("8", 64)},
		"cursor near the oldest":                  {CursorAt: ptr(day("2024-01-02T00:00:00Z")), CursorSHA: strings.Repeat("8", 64)},
		"cursor at the oldest, with attachment":   {HasAttachment: true, CursorAt: ptr(day("2023-09-01T00:00:00Z")), CursorSHA: strings.Repeat("8", 64)},
		"cursor near the oldest, with attachment": {HasAttachment: true, CursorAt: ptr(day("2024-01-02T00:00:00Z")), CursorSHA: strings.Repeat("8", 64)},
		"a word in a day":                         {Query: readsWord, After: ptr(day("2024-01-10T00:00:00Z")), Before: ptr(day("2024-01-11T00:00:00Z"))},
	} {
		for _, scope := range scopes {
			for _, threads := range []bool{false, true} {
				fa, fb := f, f
				fa.Scope, fb.Scope, fa.Limit, fb.Limit = few.scopes[scope], many.scopes[scope], 20, 20
				a, b := few.reads(fa, threads), many.reads(fb, threads)
				if scope == "others by period" {
					continue // the foreign mail is theirs
				}
				none := name == "attachments of others" || f.HasAttachment && f.CursorAt != nil // no attachment that old
				if !slices.Equal(a.rows, b.rows) || none && len(a.rows) > 0 || !none && scope == "everything" && len(a.rows) == 0 {
					t.Errorf("%s, %s, threads %v: rows differ, or not as expected:\n%s\n\n%s", scope, name, threads, strings.Join(a.rows, "\n"), strings.Join(b.rows, "\n"))
				}
				for what, n := range map[string][2]int64{"blocks": {a.blocks, b.blocks}, "messages": {a.tuples["messages"], b.tuples["messages"]}} {
					if diff := max(n[0]-n[1], n[1]-n[0]); diff > max(3, n[0]/100) {
						t.Errorf("%s, %s, threads %v: %d %s read, against %d:%s", scope, name, threads, n[0], what, n[1], differing(a.tuples, b.tuples))
					}
				}
			}
		}
	}
}

// TestListByDate: the candidates of a list without a text are read
// by date up to the limit, also with an old cursor in a store whose rows lie
// mixed with those of others in the table, as in an upgraded archive. The
// planner would rather read all rows of the store by a bitmap there.
//
// Counter-proof, fails: no LocalList in textPage. ScopeNewest then takes a
// bitmap scan in the second round, and the list reads twice as many messages.
func TestListByDate(t *testing.T) {
	w := newReadsWorld(t, readsMail{mixed: 16000})
	for _, threads := range []bool{false, true} {
		got := w.reads(store.SearchFilter{
			Scope: w.scopes["everything"], Folder: "f2", CursorAt: ptr(day("2023-06-01T00:00:00Z")), CursorSHA: strings.Repeat("8", 64), Limit: 100,
		}, threads)
		if len(got.rows) != 100 {
			t.Errorf("threads %v: %d rows, want 100", threads, len(got.rows))
		}
		rounds := 0
		for i, p := range got.plans {
			if got.names[i] != "ScopeNewest" {
				continue
			}
			rounds++
			if strings.Contains(p, "Bitmap") || !strings.Contains(p, "messages_store_sort_idx") {
				t.Errorf("threads %v: round %d does not walk messages_store_sort_idx:\n%s", threads, rounds, p)
			}
		}
		if rounds < 2 {
			t.Errorf("threads %v: %d rounds of candidates by date, want at least 2", threads, rounds)
		}
	}
}

// TestLimitedReaders: in an account the reader may open only in part, a
// search reads the messages they may open. Over the limit it goes through
// the indexes and lists the same.
//
// Counter-proofs, each fails: read only the visible messages when all
// accounts are read in part (textSearcher.readInPart); no accounts read in
// part at all.
func TestLimitedReaders(t *testing.T) {
	limited := []string{"address", "address and own", "folders", "folders and period", "full and folders", "full, folders and period"}
	none := newReadsBaseline(newReadsWorld(t, readsMail{}))
	for _, n := range []int{1, 100, 1000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			some := newReadsWorld(t, readsMail{hidden: n})
			if n != 1000 {
				sameReads(t, some, none, limited, false)
				return
			}
			recorded := map[readsKey]recordedReads{}
			sameReadsRecorded(t, some, none, limited, false, recorded)
			var abovePaths []bool
			defer store.SetAddressPathHook(func(narrowed bool) { abovePaths = append(abovePaths, narrowed) })()
			for _, scope := range limited {
				for name, f := range readsFilters() {
					for _, threads := range []bool{false, true} {
						below, ok := recorded[readsKey{scope: scope, filter: name, threads: threads}]
						if !ok {
							t.Fatalf("missing recorded below-limit result for %s, %s, threads %v", scope, name, threads)
						}
						f.Scope, f.Limit = some.scopes[scope], 20
						abovePaths = nil
						restore := store.SetMaxAddressMatches(9)
						above := some.reads(f, threads)
						restore()
						paths := append(slices.Clone(below.paths), abovePaths...)
						if !slices.Equal(paths, []bool{true, false}) {
							t.Errorf("%s, %s: paths %v, want the visible messages, then the indexes", scope, name, paths)
						}
						if !slices.Equal(below.reads.rows, above.rows) {
							t.Errorf("%s, %s, threads %v: other rows over the limit", scope, name, threads)
						}
					}
				}
			}
		})
	}
}

// TestLimitedConversations: of a listed conversation, a search compares only
// the messages the reader may open.
//
// Counter-proof, fails: the filters before the visibility of a message in
// CountThreadPageMatches.
func TestLimitedConversations(t *testing.T) {
	sameReads(t, newReadsWorld(t, readsMail{talk: true}), newReadsBaseline(newReadsWorld(t, readsMail{})), []string{"address", "address and own", "folders", "folders and period", "full and folders"}, false)
}

// TestSearchPlanPerCall: PostgreSQL plans the statements of a search for
// the values of each call, however often a connection has run them.
//
// Counter-proof, fails: no plan_cache_mode in LocalSearch.
func TestSearchPlanPerCall(t *testing.T) {
	w := newReadsWorld(t, readsMail{})
	st, err := store.Open(w.ctx, storetest.WithMaxConns(t, w.url, 1))
	w.must(err)
	defer st.Close()
	for range 10 {
		for _, list := range []func(context.Context, store.SearchFilter) ([]store.MessageSummary, error){st.SearchMessages, st.SearchThreads} {
			for _, f := range []store.SearchFilter{{Scope: w.scopes["full and folders"], Query: readsWord, Limit: 20}, {Scope: w.scopes["everything"], Limit: 20}} {
				rows, err := list(w.ctx, f)
				w.must(err)
				if len(rows) != 20 {
					t.Fatalf("%d rows", len(rows))
				}
			}
		}
	}
	var custom, generic int64
	w.must(st.QueryRowForTest(w.ctx, `SELECT coalesce(sum(custom_plans), 0)::bigint, coalesce(sum(generic_plans), 0)::bigint FROM pg_prepared_statements
		WHERE statement ~ 'name: (TextCandidates|SearchMessagesPage|SearchThreadsPage|CountThreadPageMatches|VisibleByFolder|ScopeNewest|FolderMessages) '`).Scan(&custom, &generic))
	if custom < 90 || generic != 0 {
		t.Errorf("%d plans for the values, %d generic ones, want at least 90 and none", custom, generic)
	}
}

// TestCopiesByLocation: no statement of a search asks for a row of messages
// by its hash and a list of stores: which index the planner takes for that
// is not certain, and with messages_sha_size_idx the
// lookup reads many times as much. The copies are found by the locations.
//
// Counter-proof, fails: look up the copies in VisibleByPeriod with
// mm.store_id = ANY (row_stores).
func TestCopiesByLocation(t *testing.T) {
	b, err := os.ReadFile("queries/text_search.sql")
	if err != nil {
		t.Fatal(err)
	}
	lookups := regexp.MustCompile(`FROM messages (\w+)\s+WHERE (\w+\.sha256 = [^\n]*)`).FindAllStringSubmatch(string(b), -1)
	if len(lookups) < 8 {
		t.Fatalf("%d lookups of messages by hash found, want at least 8", len(lookups))
	}
	for _, l := range lookups {
		if strings.Contains(l[2], "ANY") || !strings.Contains(l[2], l[1]+".store_id = ") {
			t.Errorf("not by the whole key: %s", l[0])
		}
	}
}
