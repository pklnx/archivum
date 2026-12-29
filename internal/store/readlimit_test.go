package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/db"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// TestReadLimit: what the queries of a request load is counted alike over
// the pool, a transaction and a nested one, with a price for each row, and
// ends at the limit.
func TestReadLimit(t *testing.T) {
	st := storetest.New(t)
	limited := func(limit int) context.Context {
		return store.WithReadLimit(context.Background(), limit, true)
	}
	const tiny = `SELECT 1::int4 FROM generate_series(1, 1000)`
	var used []int
	for depth := range 3 {
		ctx := limited(1 << 20)
		n, err := st.QueryForTest(ctx, depth, tiny)
		if n != 1000 || err != nil {
			t.Fatalf("depth %d: %d rows, %v", depth, n, err)
		}
		used = append(used, store.ReadUsedForTest(ctx))
		// Each row costs more than its 4 bytes: it takes memory of its own.
		if used[depth] < 256*1000 {
			t.Errorf("depth %d: 1,000 tiny rows count %d bytes", depth, used[depth])
		}
		n, err = st.QueryForTest(limited(used[depth]/2), depth, tiny)
		if !errors.Is(err, store.ErrTooMuchData) || n != 500 {
			t.Errorf("depth %d: half of the limit gave %d rows, %v", depth, n, err)
		}
		// Queries of one request count together.
		ctx = limited(used[depth] * 3 / 2)
		if _, err := st.QueryForTest(ctx, depth, tiny); err != nil {
			t.Error(err)
		}
		if _, err := st.QueryForTest(ctx, depth, tiny); !errors.Is(err, store.ErrTooMuchData) {
			t.Errorf("depth %d: a second query over the limit: %v", depth, err)
		}
	}
	if used[0] != used[1] || used[0] != used[2] {
		t.Errorf("the same rows count %d over the pool, %d in a transaction, %d in a nested one", used[0], used[1], used[2])
	}
	if n, err := st.QueryForTest(context.Background(), 0, `SELECT repeat('x', 1000) FROM generate_series(1, 1000)`); n != 1000 || err != nil {
		t.Errorf("without a limit: %d rows, %v", n, err)
	}

	// Text counts as long as JSON writes it.
	for _, s := range []string{"plain", "a<b>&c", "\"q\" \\", "tab\tline\nbell\a", "Grüße 世界 \u2028\u2029 \u2030", ""} {
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := store.DataLenForTest(s), len(b)-2; got != want {
			t.Errorf("%q counts %d, JSON has %d", s, got, want)
		}
	}
	ctx := limited(1 << 20)
	if _, err := st.QueryForTest(ctx, 0, `SELECT repeat('<', 1000)`); err != nil || store.ReadUsedForTest(ctx) < 6000 {
		t.Errorf("1,000 characters that JSON writes as 6 bytes each count %d, %v", store.ReadUsedForTest(ctx), err)
	}
	ctx = limited(1 << 20)
	if _, err := st.QueryForTest(ctx, 0, `SELECT convert_to(repeat('<', 1000), 'UTF8')`); err != nil || store.ReadUsedForTest(ctx) > 1500 {
		t.Errorf("1,000 bytes that are no text count %d, %v", store.ReadUsedForTest(ctx), err)
	}
}

// TestInPages: a read that loads too much runs again with a quarter of the
// size, down to 1, and the rows of a failed one do not count.
func TestInPages(t *testing.T) {
	st := storetest.New(t)
	perRow := func() int {
		ctx := store.WithReadLimit(context.Background(), 1<<20, true)
		if _, err := st.QueryForTest(ctx, 0, `SELECT 1::int4`); err != nil {
			t.Fatal(err)
		}
		return store.ReadUsedForTest(ctx)
	}()
	run := func(limit, size int) (sizes []int, used int, err error) {
		ctx := store.WithReadLimit(context.Background(), limit, true)
		// Held together with the page, so it stays counted.
		if _, err := st.QueryForTest(ctx, 0, `SELECT 1::int4`); err != nil {
			t.Fatal(err)
		}
		err = store.InPages(ctx, size, func(size int) error {
			sizes = append(sizes, size)
			_, err := st.QueryForTest(ctx, 0, `SELECT 1::int4 FROM generate_series(1, $1::int)`, size)
			return err
		})
		return sizes, store.ReadUsedForTest(ctx), err
	}
	for _, c := range []struct {
		rows  int // that the limit has room for, beside the one before
		sizes []int
		err   error
	}{
		{1000, []int{1000}, nil},
		{999, []int{1000, 250}, nil},
		{62, []int{1000, 250, 62}, nil},
		{14, []int{1000, 250, 62, 15, 3}, nil},
		{1, []int{1000, 250, 62, 15, 3, 1}, nil},
		{0, []int{1000, 250, 62, 15, 3, 1}, store.ErrTooMuchData},
	} {
		sizes, used, err := run((c.rows+1)*perRow, 1000)
		if !slices.Equal(sizes, c.sizes) || !errors.Is(err, c.err) {
			t.Errorf("room for %d rows: sizes %v, %v, want %v, %v", c.rows, sizes, err, c.sizes, c.err)
		}
		if last := sizes[len(sizes)-1]; err == nil && used != (last+1)*perRow {
			t.Errorf("room for %d rows: %d counted, want %d rows", c.rows, used, last+1)
		}
	}
	other, tries := errors.New("other"), 0
	if err := store.InPages(context.Background(), 1000, func(int) error { tries++; return other }); !errors.Is(err, other) || tries != 1 {
		t.Errorf("another error: %v after %d tries", err, tries)
	}
}

// TestFolderListsCountTogether: when folder names are left out, the answer
// still counts whole: what was loaded before them, and what comes after.
// Every query that can leave out names is checked.
func TestFolderListsCountTogether(t *testing.T) {
	f := newAuditorFixture(t)
	defer store.SetMaxFolderLists(20_000)()
	c := connect(t, f.url)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := c.Exec(f.ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	grant := f.grant(store.NewGrant{Accounts: []store.GrantAccount{{AccountID: f.a1, Folders: []int64{f.a1Inbox.ID}}, {AccountID: f.a2, Folders: []int64{f.a2Inbox.ID}}}})
	exec(`INSERT INTO folders (account_id, name) SELECT $1, repeat('x', 400) || i FROM generate_series(1, 300) i`, f.a1)
	exec(`INSERT INTO auditor_grant_folders (grant_id, account_id, folder_id) SELECT $1, account_id, id FROM folders WHERE account_id = $2 AND name LIKE 'x%'`, grant, f.a1)
	exec(`INSERT INTO deletion_runs (id, candidates, bytes) VALUES (1, 300, 0)`)
	sid, err := f.st.AccountStoreID(f.ctx, f.a1)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO messages (store_id, sha256, size, stored_path) SELECT $1, encode(sha256(i::text::bytea), 'hex'), 1, 'p' || i FROM generate_series(1, 300) i`, sid)
	exec(`INSERT INTO message_locations (store_id, message_sha256, folder_id, uidvalidity, uid)
		SELECT $1, encode(sha256((row_number() OVER (ORDER BY f.id))::text::bytea), 'hex'), f.id, 1, 1 FROM folders f WHERE name LIKE 'x%'`, sid)
	exec(`INSERT INTO deletion_candidates (run_id, store_id, message_sha256, size, retain_until)
		SELECT 1, $1, encode(sha256(i::text::bytea), 'hex'), 1, now() FROM generate_series(1, 300) i`, sid)

	for _, q := range []struct {
		name string
		read func(ctx context.Context) (omitted, kept bool, err error)
	}{
		{"ListAccountFolders", func(ctx context.Context) (omitted, kept bool, err error) {
			list, err := f.st.ListAccountFolders(ctx, storetest.Viewer(t, f.st, f.alice.ID))
			for _, a := range list {
				omitted = omitted || a.ID == f.a1 && a.FoldersOmitted && len(a.Folders) == 0
				kept = kept || a.ID == f.a2 && !a.FoldersOmitted && len(a.Folders) == 1
			}
			return omitted, kept, err
		}},
		{"RetentionAccounts", func(ctx context.Context) (omitted, kept bool, err error) {
			list, err := f.st.RetentionAccounts(ctx)
			for _, a := range list {
				omitted = omitted || a.ID == f.a1 && a.FoldersOmitted && len(a.Folders) == 0
				kept = kept || a.ID == f.a2 && !a.FoldersOmitted && len(a.Folders) == 1
			}
			return omitted, kept, err
		}},
		{"OwnerGrants", func(ctx context.Context) (omitted, kept bool, err error) {
			list, err := f.st.OwnerGrants(ctx, f.alice.ID)
			return grantNames(list, f.a1, f.a2, err)
		}},
		{"AuditorGrants", func(ctx context.Context) (omitted, kept bool, err error) {
			list, err := f.st.AuditorGrants(ctx, f.auda.ID)
			return grantNames(list, f.a1, f.a2, err)
		}},
		{"DeletionRunSummary", func(ctx context.Context) (omitted, kept bool, err error) {
			list, byAccount, err := f.st.DeletionRunSummary(ctx, 1)
			return byAccount, len(list) == 1 && list[0].Messages == 300 && list[0].Folder == "" && list[0].Account == "a1", err
		}},
	} {
		t.Run(q.name, func(t *testing.T) {
			const limit = 100_000
			alone := store.WithReadLimit(f.ctx, limit, true)
			if omitted, kept, err := q.read(alone); !omitted || !kept || err != nil {
				t.Fatalf("large list left out %v, small one kept %v, %v", omitted, kept, err)
			}
			ctx := store.WithReadLimit(f.ctx, limit, true)
			if _, err := f.st.QueryForTest(ctx, 0, `SELECT repeat('x', 1000) FROM generate_series(1, 20)`); err != nil {
				t.Fatal(err)
			}
			before := store.ReadUsedForTest(ctx)
			if _, _, err := q.read(ctx); err != nil {
				t.Fatal(err)
			}
			if got, want := store.ReadUsedForTest(ctx), before+store.ReadUsedForTest(alone); before < 20_000 || got != want {
				t.Errorf("%d counted, want %d: %d before the lists and %d for them", got, want, before, store.ReadUsedForTest(alone))
			}
			// The names are only left out when there is no other try.
			if _, _, err := q.read(store.WithReadLimit(f.ctx, limit, false)); !errors.Is(err, store.ErrTooMuchData) {
				t.Errorf("before the last try: %v, want ErrTooMuchData", err)
			}
			if omitted, _, err := q.read(f.ctx); omitted || err != nil {
				t.Errorf("without a limit: left out %v, %v", omitted, err)
			}
		})
	}
}

// TestLimitedReadsKeepScope: the queries that came with the limits name only
// what the reader may see: folders of the user's own accounts, the sizes of
// granted folders and the texts of messages in them.
func TestLimitedReadsKeepScope(t *testing.T) {
	f := newAuditorFixture(t)
	for _, c := range []struct {
		user int64
		want int
	}{{f.alice.ID, 2}, {f.auda.ID, 0}} {
		n := 0
		if err := f.st.OfflineFolders(f.ctx, c.user, store.OfflineAccount{ID: f.a1}, func(store.OfflineFolder) error { n++; return nil }); err != nil || n != c.want {
			t.Errorf("user %d gets %d folders of alice's account, want %d; %v", c.user, n, c.want, err)
		}
	}

	// a1 has long folders that are not granted: its granted one stays.
	defer store.SetMaxFolderLists(20_000)()
	if _, err := f.conn.Exec(f.ctx, `INSERT INTO folders (account_id, name) SELECT a, repeat('x', 400) || i FROM unnest($1::bigint[]) a, generate_series(1, 300) i`, []int64{f.a1, f.a2}); err != nil {
		t.Fatal(err)
	}
	sc := f.scope(f.auda, f.grant(store.NewGrant{Accounts: []store.GrantAccount{{AccountID: f.a1, Folders: []int64{f.a1Inbox.ID}}, {AccountID: f.a2}}}))
	list, err := f.st.ListAccountFolders(store.WithReadLimit(f.ctx, 100_000, true), sc)
	if err != nil || len(list) != 2 {
		t.Fatalf("%d accounts, %v", len(list), err)
	}
	for _, a := range list {
		if want := map[int64]int{f.a1: 1, f.a2: 0}[a.ID]; len(a.Folders) != want || a.FoldersOmitted != (a.ID == f.a2) {
			t.Errorf("%s has %d folders, left out %v, want %d", a.Name, len(a.Folders), a.FoldersOmitted, want)
		}
	}

	stores := make([]int64, 2)
	for i := range stores {
		if stores[i], err = f.st.AccountStoreID(f.ctx, f.a1); err != nil {
			t.Fatal(err)
		}
	}
	// 1 is in the granted folder, 3 in the other one.
	rows, err := db.New(f.conn).SealedBodies(f.ctx, db.SealedBodiesParams{Stores: stores, Shas: []string{hashOf('1'), hashOf('3')},
		Accounts: []int64{f.a1}, ScopeFolderAccounts: []int64{f.a1}, ScopeFolders: []int64{f.a1Inbox.ID}})
	if err != nil || len(rows) != 1 || rows[0].Sha256 != hashOf('1') {
		t.Errorf("texts of %d messages, want that of the one in the granted folder: %v", len(rows), err)
	}
}

func grantNames(list []store.AuditorGrant, large, small int64, err error) (omitted, kept bool, _ error) {
	for _, g := range list {
		for _, a := range g.Accounts {
			// nil would mean all folders.
			omitted = omitted || a.ID == large && a.FoldersOmitted && a.Folders != nil && len(a.Folders) == 0
			kept = kept || a.ID == small && !a.FoldersOmitted && len(a.Folders) == 1
		}
	}
	return omitted, kept, err
}

// TestReviewCandidates: the review of a run lists the first candidates in
// the order of the whole list, and loads no more than those.
func TestReviewCandidates(t *testing.T) {
	f := newRetentionFixture(t)
	c := connect(t, f.url)
	exec := func(sql string) {
		t.Helper()
		if _, err := c.Exec(f.ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO deletion_runs (id, candidates, bytes) VALUES (1, 200, 0)`)
	// Four dates, so the hash decides among 50; copies in two stores.
	exec(`INSERT INTO deletion_candidates (run_id, store_id, message_sha256, size, retain_until, state)
		SELECT 1, s, encode(sha256(i::text::bytea), 'hex'), i, '2020-01-01'::timestamptz + (i % 4) * interval '1 day', CASE WHEN i % 5 = 0 THEN 'kept' ELSE 'pending' END
		FROM generate_series(1, 200) i, generate_series(0, 1) s`)
	all, err := f.st.DeletionCandidates(f.ctx, 1)
	if err != nil || len(all) != 200 {
		t.Fatalf("%d candidates, %v", len(all), err)
	}
	ctx := store.WithReadLimit(f.ctx, 60*500, true)
	got, err := f.st.ReviewCandidates(ctx, 1, 60)
	if err != nil || len(got) != 60 {
		t.Fatalf("%d listed, %v", len(got), err)
	}
	for i, g := range got {
		a := all[i]
		if want := (store.ReviewCandidate{SHA256: a.SHA256, Size: a.Size, RetainUntil: a.RetainUntil, State: a.State}); !reflect.DeepEqual(g, want) {
			t.Fatalf("candidate %d is %+v, want %+v", i, g, want)
		}
	}
}

// TestSearchLongTexts: a search in an encrypted account reads the long
// texts in steps. Together they are far over the limit, and the rows, the
// snippets and the pages are those of a search without one. Counter-proofs:
// drop the dropped of a step in longSnippets, and let previewTime.spend do
// nothing (every step gets the whole time).
func TestSearchLongTexts(t *testing.T) {
	// Rows whose time for previews is over show the beginning of their text.
	// Which rows these are depends on the machine, so here none are.
	defer store.SetPreviewBudget(time.Hour)()
	st, url := storetest.NewWithURL(t)
	ctx := context.Background()
	keys := storetest.ContentKeys(t)
	st.SetContentKeys(keys)
	olga, err := st.CreateUser(ctx, "olga", "h", false)
	if err != nil {
		t.Fatal(err)
	}
	acc := &store.Account{Kind: store.KindImport, Name: "mail", OwnerID: &olga.ID}
	if err := st.CreateAccount(ctx, acc); err != nil {
		t.Fatal(err)
	}
	storetest.SetContentState(t, url, acc.ID, store.ContentOn)
	sid, err := st.AccountStoreID(ctx, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	fo, err := st.GetOrCreateFolder(ctx, acc.ID, "INBOX")
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // test data
	// long is text of 200 KiB in a few words that does not compress well.
	long := func() string {
		b := make([]byte, 200<<10)
		for i := range b {
			b[i] = "0123456789abcdef"[r.IntN(16)]
			if i%1000 == 0 {
				b[i] = ' '
			}
		}
		return string(b)
	}
	const mails = 64 // even ones match by their body, odd ones by an attachment
	for n := range mails {
		at := time.Date(2026, 1, 1, 0, n, 0, 0, time.UTC)
		id := fmt.Sprintf("m%d@example.com", n)
		m := store.MessageMeta{SHA256: fmt.Sprintf("%064x", n+1), Size: 1, StoredPath: id, SentAt: &at, MessageID: id, ThreadID: id, Subject: "s", From: "a@example.com"}
		if n%2 == 0 {
			m.BodyText = fmt.Sprintf("Rechnung marke%d ", n) + long()
		} else {
			m.BodyText, m.HasAttachment, m.AttachmentNames = "Anbei.", true, []string{"a.pdf"}
		}
		if _, err := st.SaveBatch(ctx, fo.ID, uint32(n+1), []store.MessageMeta{m}, []store.Location{{FolderID: fo.ID, UID: uint32(n + 1), InternalDate: at}}); err != nil { //nolint:gosec // small
			t.Fatal(err)
		}
		if n%2 == 0 {
			continue
		}
		k := store.MessageKey{Store: sid, SHA256: m.SHA256}
		needed, err := st.AttachmentTextNeeded(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		v, err := st.AttachmentIndexState(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.SaveAttachmentTexts(ctx, k, []store.AttachmentText{{Part: 1, Filename: fmt.Sprintf("a%d.pdf", n), Status: "ok", Text: fmt.Sprintf("Rechnung marke%d ", n) + long()}}, needed, v); err != nil {
			t.Fatal(err)
		}
	}

	// walk reads all pages, with limit bytes for each, 0 for no limit.
	walk := func(grouped bool, page, limit int) (rows []store.MessageSummary, counts []int64) {
		t.Helper()
		f := store.SearchFilter{Scope: storetest.Viewer(t, st, olga.ID), Query: "Rechnung", Limit: page}
		for {
			ctx := ctx
			if limit > 0 {
				ctx = store.WithReadLimit(ctx, limit, true)
			}
			var got []store.MessageSummary
			if grouped {
				threads, err := st.SearchThreads(ctx, f)
				if err != nil {
					t.Fatalf("grouped %v, page after %d: %v", grouped, len(rows), err)
				}
				got = threads
			} else if got, err = st.SearchMessages(ctx, f); err != nil {
				t.Fatalf("page after %d: %v", len(rows), err)
			}
			rows = append(rows, got...)
			if len(got) < page {
				return rows, counts
			}
			last := got[len(got)-1]
			f.CursorAt, f.CursorSHA = &last.SortAt, last.SHA256
		}
	}
	for _, grouped := range []bool{false, true} {
		for _, page := range []int{100, 25} {
			want, _ := walk(grouped, page, 0)
			// 24 bodies are 4.7 MiB; all texts are 12.5 MiB.
			got, _ := walk(grouped, page, 6<<20)
			if len(want) != mails || !reflect.DeepEqual(got, want) {
				t.Errorf("grouped %v, pages of %d: %d rows with the limit, %d without, or other ones", grouped, page, len(got), len(want))
			}
			for i, m := range got {
				n := mails - 1 - i // the newest first
				if !strings.Contains(m.Snippet, fmt.Sprintf("marke%d", n)) || (m.MatchedAttachment != nil) != (n%2 == 1) {
					t.Errorf("grouped %v, pages of %d: row %d has the snippet %.60q, attachment %v", grouped, page, n, m.Snippet, m.MatchedAttachment)
				}
			}
		}
	}

	// All steps of a page share the time for previews, so that many of them
	// take no longer than one.
	budgets := map[string][]int64{}
	traced, err := store.Open(ctx, url, store.WithQueryStartArgsHook(func(sql string, args []any) {
		for _, name := range []string{"AttachmentSnippets", "Headlines"} {
			if !strings.Contains(sql, "-- name: "+name+" ") {
				continue
			}
			for _, a := range args {
				if ms, ok := a.(int64); ok {
					budgets[name] = append(budgets[name], ms)
				}
			}
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()
	traced.SetContentKeys(keys)
	if rows, err := traced.SearchMessages(ctx, store.SearchFilter{Scope: storetest.Viewer(t, st, olga.ID), Query: "Rechnung", Limit: 100}); err != nil || len(rows) != mails {
		t.Fatalf("%d rows, %v", len(rows), err)
	}
	for name, want := range map[string]int{"AttachmentSnippets": 6, "Headlines": 8} {
		b := budgets[name]
		if len(b) != want || !slices.IsSortedFunc(b, func(x, y int64) int { return int(y - x) }) || b[len(b)-1] >= b[0] {
			t.Errorf("%s had %v ms in the steps of a page, want %d ever smaller ones", name, b, want)
		}
	}
}

// TestOfflineChangesScan: a page that is read again with fewer entries also
// passes over fewer entries that the device does not get.
func TestOfflineChangesScan(t *testing.T) {
	w := newOfflineWorld(t)
	storetest.Deduplicate(t, w.st)
	alice, bob := w.user("alice"), w.user("bob")
	_, inbox := w.imap(alice, "mail")
	shared, bobBox := w.imap(bob, "bobs")
	mine := w.save(inbox, 1)
	const hidden = 120
	for n := range hidden {
		w.save(bobBox, 10+n)
	}
	_, err := w.st.ShareAccount(w.ctx, w.account(shared.ID).Ref(), alice.ID)
	w.must(err)
	c := w.annotating(alice.ID)
	w.feed.SetLimits(8, 200)
	for n := range hidden {
		w.tag(alice.ID, 10+n, "x", true)
	}
	a := w.tag(alice.ID, 1, "x", true)
	w.settled()
	device, cursor, all := c.device, c.cursor, w.ctx
	for pages := 1; ; pages++ {
		// Room for about 40 of the entries.
		page, err := w.feed.Changes(store.WithReadLimit(all, 20_000, true), alice.ID, device, cursor)
		w.must(err)
		for _, l := range page.Locations {
			if l.ID != mine || l.Annotation == nil || *l.Annotation != a.Version.String() {
				t.Errorf("page %d: %+v", pages, l)
			}
		}
		if cursor = page.Cursor; !page.More {
			if len(page.Locations) != 1 || pages < 3 {
				t.Errorf("%d pages, the last with %d locations", pages, len(page.Locations))
			}
			return
		}
		if pages > hidden {
			t.Fatal("the feed does not end")
		}
	}
}

// TestOfflineChangesOneEntry: an entry whose locations are too many even for
// a page of its own does not stop the device for ever: it starts again, and
// the walk, which reads them in pages, brings them.
func TestOfflineChangesOneEntry(t *testing.T) {
	w := newOfflineWorld(t)
	alice := w.user("alice")
	mail, inbox := w.imap(alice, "mail")
	first := w.save(inbox, 1)
	w.exec(`INSERT INTO message_locations (store_id, message_sha256, folder_id, uidvalidity, uid, flags, internal_date)
		SELECT l.store_id, l.message_sha256, l.folder_id, 1, 1000 + i, l.flags, l.internal_date
		FROM message_locations l, generate_series(1, 200) i WHERE l.id = $1`, first)
	limited := func(last bool) context.Context { return store.WithReadLimit(w.ctx, 40_000, last) }
	device := w.device(alice.ID)
	w.settled()
	start, err := w.feed.Changes(limited(true), alice.ID, device, "")
	w.must(err)
	w.must(w.reindex(w.copyOf(first)))
	w.settled()
	if _, err := w.feed.Changes(limited(false), alice.ID, device, start.Cursor); !errors.Is(err, store.ErrTooMuchData) {
		t.Errorf("before the last try: %v, want ErrTooMuchData", err)
	}
	if _, err := w.feed.Changes(limited(true), alice.ID, device, start.Cursor); !errors.Is(err, store.ErrResyncRequired) {
		t.Errorf("in the last try: %v, want ErrResyncRequired", err)
	}
	seen := map[int64]bool{}
	for after := ""; ; {
		page, err := w.feed.Walk(limited(true), alice.ID, device, mail.ID, after)
		w.must(err)
		for _, l := range page.Locations {
			if seen[l.ID] {
				t.Fatalf("location %d twice", l.ID)
			}
			seen[l.ID] = true
		}
		if after = page.After; after == "" {
			break
		}
	}
	if len(seen) != 201 {
		t.Errorf("the walk has %d locations, want 201", len(seen))
	}
}

// TestSearchWalkCountsPage: a search counts what its page holds, not every
// candidate that it looks at on the way, so that a long walk needs no second
// try. Counter-proofs: drop the dropped of candidates (all rounds count), and
// make ownCount return its context (the rows of the granted folder count).
func TestSearchWalkCountsPage(t *testing.T) {
	f := newAuditorFixture(t)
	const many = 1500
	first := time.Date(2022, 2, 1, 0, 0, 0, 0, time.UTC)
	for i := range many {
		at, folder := first.Add(time.Duration(i)*time.Minute), f.a1Inbox.ID
		if i < 3 { // the oldest
			folder = f.a1Private.ID
		}
		id := fmt.Sprintf("walk%d@example.com", i)
		m := store.MessageMeta{SHA256: fmt.Sprintf("%064x", 1000+i), Size: 1, StoredPath: id, SentAt: &at, MessageID: id, ThreadID: id,
			Subject: "s", From: "a@example.com", BodyText: "wanderung"}
		uid := uint32(1000 + i) //nolint:gosec // small
		if _, err := f.st.SaveBatch(f.ctx, folder, uid, []store.MessageMeta{m}, []store.Location{{FolderID: folder, UID: uid, InternalDate: at}}); err != nil {
			t.Fatal(err)
		}
	}
	granted := f.grant(store.NewGrant{Accounts: []store.GrantAccount{{AccountID: f.a1, Folders: []int64{f.a1Inbox.ID}}}})
	const page = 50
	for _, c := range []struct {
		name string
		f    store.SearchFilter
		want int
	}{
		{"rounds", store.SearchFilter{Scope: storetest.Viewer(t, f.st, f.alice.ID), Query: "wanderung", Folder: "Private", Limit: page}, 3},
		{"granted folder", store.SearchFilter{Scope: f.scope(f.auda, granted), Limit: page}, page},
	} {
		ctx := store.WithReadLimit(f.ctx, 8<<20, false)
		rows, err := f.st.SearchMessages(ctx, c.f)
		if err != nil || len(rows) != c.want {
			t.Errorf("%s: %d rows, %v, want %d", c.name, len(rows), err, c.want)
		}
		// A row of a page counts about 700 bytes, one of the walk 400.
		if used := store.ReadUsedForTest(ctx); used == 0 || used > 100_000 {
			t.Errorf("%s: %d bytes counted for a page of %d", c.name, used, len(rows))
		}
	}
}
