package web

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/pklnx/archivum/internal/archive"
	"github.com/pklnx/archivum/internal/blobstore"
	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
	"github.com/pklnx/archivum/internal/testwait"
)

// Large answers with the data of a real database (answers.go).

// unbounded is the server's handler without turns and limits.
func unbounded(s *Server) http.Handler {
	mux, rules := http.NewServeMux(), map[string]route{}
	for _, rt := range s.routes() {
		mux.Handle(rt.pattern, rt.handler)
		rules[rt.pattern] = rt
	}
	return s.protect(s.authenticate(mux, rules))
}

// getFrom sends a GET with the session cookie to h itself.
func getFrom(h http.Handler, cookie, path string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(context.Background(), "GET", "http://127.0.0.1"+path, http.NoBody)
	r.AddCookie(&http.Cookie{Name: cookieName, Value: cookie})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

// longSubjects makes 40 mails with subjects of 60 KiB that JSON writes six
// times as long: a list of them is 14 MiB.
func (w *shareWorld) longSubjects(owner string) {
	w.t.Helper()
	w.account(owner, "long")
	for i := range 40 {
		w.put(owner+"/long", "INBOX", fmt.Sprintf("long%d", i), mail(fmt.Sprintf("long%d", i), "s", "Mon, 5 Oct 2026 10:00:00 +0000", "Langtext"))
	}
	w.sql(`UPDATE messages SET subject = repeat('<', 60 << 10) WHERE sha256 IN (SELECT l.message_sha256 FROM message_locations l JOIN folders f ON f.id = l.folder_id WHERE f.account_id = $1)`,
		w.accounts[owner+"/long"].ID)
}

// TestSecondTry: a list that loads more than the first limit is answered as
// one without a limit, and is in the Log once.
func TestSecondTry(t *testing.T) {
	w := newShareWorld(t)
	w.user("a", false)
	w.longSubjects("a")
	const path = "/api/messages?q=Langtext&limit=50"
	want := getFrom(unbounded(w.server), w.creds["a"].cookie, path)
	if want.Code != 200 || want.Body.Len() < normalRead {
		t.Fatalf("without a limit: %d, %d bytes", want.Code, want.Body.Len())
	}
	n := len(auditLog(t, w.st))
	status, body := w.fetch(w.creds["a"], path)
	if status != 200 || !bytes.Equal(body, want.Body.Bytes()) {
		t.Errorf("%d with %d bytes, want the same %d bytes as without a limit", status, len(body), want.Body.Len())
	}
	if got := newEntries(t, w.st, n); len(got) != 1 || got[0].Action != "message.search" {
		t.Errorf("%d entries in the Log, want one search: %+v", len(got), got)
	}
	checkGate(t, w.server.answers, 0)
}

// TestSecondTryShares: what a page of mail in many shared accounts loads for
// its entry in the Log counts like the rest. Over the first limit, the list
// and the conversation get their second try, and are in the Log once.
func TestSecondTryShares(t *testing.T) {
	w := newShareWorld(t)
	w.user("a", false)
	w.user("b", false)
	w.account("a", "s0")
	const mails, accounts = 200, 120
	for i := range mails {
		w.put("a/s0", "INBOX", fmt.Sprintf("m%d", i), mail(fmt.Sprintf("m%d", i), "Rundschreiben", "Mon, 5 Oct 2026 10:00:00 +0000", "Text", "In-Reply-To: <m0@x>"))
	}
	w.share("a/s0", "b")
	for i := 1; i < accounts; i++ {
		name := fmt.Sprintf("s%d", i)
		a := w.account("a", name)
		w.share("a/"+name, "b")
		w.sql(`INSERT INTO folders (account_id, name) VALUES ($1, 'INBOX')`, a.ID)
	}
	// The same mail in every account, without the triggers of a save.
	w.sql(fmt.Sprintf(`SET session_replication_role = replica;
		INSERT INTO message_locations (store_id, message_sha256, folder_id, uidvalidity, uid, flags, internal_date)
		SELECT l.store_id, l.message_sha256, f.id, l.uidvalidity, l.uid, l.flags, l.internal_date
		FROM message_locations l JOIN folders o ON o.id = l.folder_id CROSS JOIN folders f JOIN accounts a ON a.id = f.account_id
		WHERE o.account_id = %d AND a.owner_id = %d AND f.account_id <> o.account_id`, w.accounts["a/s0"].ID, w.users["a"].ID))
	for _, c := range []struct{ path, action string }{
		{"/api/messages?limit=200", "message.list"},
		{"/api/messages/" + w.ids["m0"] + "/conversation", "message.conversation"},
	} {
		want := getFrom(unbounded(w.server), w.creds["b"].cookie, c.path)
		if want.Code != 200 {
			t.Fatalf("%s without a limit: %d", c.path, want.Code)
		}
		n := len(auditLog(t, w.st))
		status, body := w.fetch(w.creds["b"], c.path)
		if status != 200 || !bytes.Equal(body, want.Body.Bytes()) {
			t.Errorf("%s: %d with %d bytes, want the same %d bytes as without a limit: %.100s", c.path, status, len(body), want.Body.Len(), body)
		}
		got := newEntries(t, w.st, n)
		if len(got) != 1 || got[0].Action != c.action {
			t.Errorf("%s: %d entries in the Log, want one %s", c.path, len(got), c.action)
			continue
		}
		var d struct {
			Via []json.RawMessage `json:"via_accounts"`
		}
		if err := json.Unmarshal(got[0].Details, &d); err != nil || len(d.Via) != accounts {
			t.Errorf("%s: the entry names %d shared accounts, want %d; %v", c.path, len(d.Via), accounts, err)
		}
	}
	checkGate(t, w.server.answers, 0)
}

// TestSecondTryHoldsNothing: a request that waits for its second turn holds
// neither its first one nor a connection to the database.
func TestSecondTryHoldsNothing(t *testing.T) {
	w := newShareWorld(t)
	w.user("a", false)
	w.longSubjects("a")
	one, err := store.Open(context.Background(), storetest.WithMaxConns(t, w.dbURL, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(one.Close)
	s := New(one, w.blobs, slog.New(slog.DiscardHandler), Options{AllowedHosts: []string{"127.0.0.1"}})
	h := s.Handler()
	// Room for the first turn, but not for the second.
	const others = answersTotal - largeAnswer + mib
	s.answers.users[-1] = &answerUser{used: others}
	s.answers.used = others
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Limit(t))
	defer cancel()
	for _, path := range []string{"/api/messages?q=Langtext", "/api/messages?q=Langtext&group=1"} {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() { done <- getFrom(h, w.creds["a"].cookie, path) }()
		for waits := false; !waits; {
			select {
			case r := <-done:
				t.Fatalf("%s: answered without waiting: %d %.200s", path, r.Code, r.Body)
			case <-ctx.Done():
				t.Fatalf("%s: does not wait for a second turn", path)
			default:
				s.answers.mu.Lock()
				waits = len(s.answers.waiting) == 1 && s.answers.waiting[0].n == largeAnswer
				used := s.answers.used
				s.answers.mu.Unlock()
				if waits && used != others {
					t.Errorf("%s: %d bytes counted for the request while it waits", path, used-others)
				}
				runtime.Gosched()
			}
		}
		if _, err := one.GetUserByName(ctx, "a"); err != nil {
			t.Errorf("%s: another request gets no connection: %v", path, err)
		}
		s.answers.mu.Lock()
		s.answers.used, s.answers.users[-1].used = 0, 0
		s.answers.grant()
		s.answers.mu.Unlock()
		if r := <-done; r.Code != 200 {
			t.Errorf("%s: %d %.200s", path, r.Code, r.Body)
		}
		s.answers.mu.Lock()
		s.answers.used, s.answers.users[-1].used = others, others
		s.answers.mu.Unlock()
	}
}

// TestFoldersOmitted: when an answer cannot hold all folder names, the
// largest account has none and says so, and a small one keeps its own, on
// every route that lists them. 12,000 names of 1,000 characters are 72 MiB
// as JSON.
func TestFoldersOmitted(t *testing.T) {
	w := newAuditorWorld(t)
	info, second := w.accounts["a/info"].ID, w.accounts["a/second"].ID
	w.sql(`INSERT INTO folders (account_id, name) SELECT $1, repeat('<', 995) || i FROM generate_series(10001, 22000) i`, info)
	for _, key := range []string{"a/info", "a/second"} {
		w.share(key, "b")
	}
	w.sql(`INSERT INTO messages (store_id, sha256, size, stored_path) SELECT s.store_id, encode(sha256(i::text::bytea), 'hex'), 10, 'p' || i
		FROM generate_series(1, 200) i, (SELECT DISTINCT l.store_id FROM message_locations l JOIN folders f ON f.id = l.folder_id WHERE f.account_id = $1) s`, info)
	// Every folder has a mail; each of the 200 is in 60 of them.
	w.sql(`INSERT INTO message_locations (store_id, message_sha256, folder_id, uidvalidity, uid)
		SELECT (SELECT store_id FROM messages WHERE stored_path = 'p1'), encode(sha256((1 + f.id % 200)::text::bytea), 'hex'), f.id, 1, 1 FROM folders f WHERE f.name LIKE '<%'`)
	w.sql(`INSERT INTO deletion_runs (id, candidates, bytes) VALUES (1, 201, 0)`)
	w.sql(`INSERT INTO deletion_candidates (run_id, store_id, message_sha256, size, retain_until) SELECT 1, store_id, sha256, 10, now() FROM messages WHERE stored_path LIKE 'p%'`)
	w.sql(`INSERT INTO deletion_candidates (run_id, store_id, message_sha256, size, retain_until)
		SELECT 1, l.store_id, l.message_sha256, 10, now() FROM message_locations l JOIN folders f ON f.id = l.folder_id WHERE f.account_id = $1`, second)
	all := w.makeGrant("a", "auda", "info", nil)
	w.sql(`INSERT INTO auditor_grant_accounts (grant_id, account_id, all_folders) VALUES ($1, $2, true)`, all, second)
	w.creds["all"] = w.auditorSession("auda", all)
	some := w.makeGrant("a", "auda", "info", []string{"INBOX"})
	w.sql(`INSERT INTO auditor_grant_folders (grant_id, account_id, folder_id) SELECT $1, account_id, id FROM folders WHERE account_id = $2 AND name LIKE '<%'`, some, info)

	var logs syncWriter
	w.server.log = slog.New(slog.NewTextHandler(&logs, nil))

	// lists collects the folder lists of an answer by the account's name.
	type list struct {
		folders string
		omitted bool
	}
	lists := func(raw json.RawMessage) map[string]list {
		out := map[string]list{}
		var as []struct {
			Name           string
			Folders        json.RawMessage
			FoldersOmitted *bool
		}
		if err := json.Unmarshal(raw, &as); err != nil {
			t.Fatal(err)
		}
		for _, a := range as {
			out[a.Name] = list{string(a.Folders), a.FoldersOmitted != nil && *a.FoldersOmitted}
		}
		return out
	}
	check := func(what string, got map[string]list, small string) {
		t.Helper()
		if l := got["info"]; l.folders != "[]" || !l.omitted {
			t.Errorf("%s: the large account has the folders %.100s, left out %v", what, l.folders, l.omitted)
		}
		if l, ok := got["second"]; small != "" && (!ok || !strings.Contains(l.folders, small) || l.omitted) {
			t.Errorf("%s: the small account has the folders %.100s, left out %v", what, l.folders, l.omitted)
		}
	}
	var own, shared, auditor, rules map[string]json.RawMessage
	w.fetchJSON(w.creds["a"], "/api/accounts", &own)
	check("own accounts", lists(own["accounts"]), "INBOX")
	w.fetchJSON(w.creds["b"], "/api/accounts", &shared)
	check("shared accounts", lists(shared["shared"]), "INBOX")
	w.fetchJSON(w.creds["all"], "/api/accounts", &auditor)
	check("an auditor's accounts", lists(auditor["shared"]), "INBOX")
	w.fetchJSON(w.creds["x"], "/api/retention/rules", &rules)
	check("retention rules", lists(rules["accounts"]), "INBOX")

	var grants struct{ Grants []json.RawMessage }
	w.fetchJSON(w.creds["a"], "/api/auditor-grants", &grants)
	var one json.RawMessage
	w.fetchJSON(w.creds["a"], fmt.Sprintf("/api/auditor-grants/%d", some), &one)
	seen := 0
	for _, raw := range append(grants.Grants, one) {
		var g struct {
			ID       int64
			Accounts json.RawMessage
		}
		if err := json.Unmarshal(raw, &g); err != nil {
			t.Fatal(err)
		}
		switch g.ID {
		case some:
			check("a grant", lists(g.Accounts), "")
			seen++
		case w.grant:
			if l := lists(g.Accounts)["info"]; !strings.Contains(l.folders, "INBOX") || l.omitted {
				t.Errorf("a small grant: %+v", l)
			}
			seen++
		case all: // null means all folders
			if l := lists(g.Accounts)["info"]; l.folders != "null" || l.omitted {
				t.Errorf("a grant of all folders: %+v", l)
			}
			seen++
		}
	}
	if seen != 4 {
		t.Errorf("%d grants checked, want 4", seen)
	}

	var run struct {
		FoldersOmitted bool
		Groups         []struct {
			Account, Folder string
			Messages        int64
		}
	}
	w.fetchJSON(w.creds["x"], "/api/retention/runs/1", &run)
	if len(run.Groups) != 2 || !run.FoldersOmitted {
		t.Fatalf("the run: left out %v, groups %+v", run.FoldersOmitted, run.Groups)
	}
	for _, g := range run.Groups {
		if want := map[string]int64{"info": 200, "second": 1}[g.Account]; g.Folder != "" || g.Messages != want {
			t.Errorf("the run: %+v, want %d messages without a folder", g, want)
		}
	}

	// The log says so for each, but not which folders.
	for route, n := range map[string]int{"GET /api/accounts": 3, "GET /api/retention/rules": 1, "GET /api/auditor-grants": 1, "GET /api/auditor-grants/{id}": 1, "GET /api/retention/runs/{id}": 1} {
		if got := strings.Count(logs.String(), fmt.Sprintf(`level=WARN msg="folders left out: the answer would be too large" route=%q`, route)); got != n {
			t.Errorf("%d log lines for %s, want %d", got, route, n)
		}
	}
	if strings.Contains(logs.String(), "<<<") {
		t.Error("the log names folders")
	}

	// Below the limit nothing is left out, and nothing says so.
	w.sql(`DELETE FROM deletion_candidates`)
	w.sql(`ALTER TABLE message_locations DISABLE TRIGGER message_locations_retention_guard`)
	w.sql(`DELETE FROM message_locations WHERE folder_id IN (SELECT id FROM folders WHERE name LIKE '<%')`)
	w.sql(`DELETE FROM folders WHERE name LIKE '<%'`)
	if _, body := w.fetch(w.creds["a"], "/api/accounts"); bytes.Contains(body, []byte("foldersOmitted")) {
		t.Errorf("left out below the limit: %s", body)
	}
}

// TestAuditPageBytes: a page of the Log with large entries is shorter, and
// the pages together have every entry once, in order.
func TestAuditPageBytes(t *testing.T) {
	f := newAuthFixture(t)
	f.addUser("admin", keyPassword, true)
	f.loginOK("admin", keyPassword)
	f.exec(`INSERT INTO audit_log (at, actor, action, details) SELECT now() - i * interval '1 second', 'cli', 'data.backup', jsonb_build_object('n', i, 'text', repeat('<', 40000)) FROM generate_series(1, 120) i`)
	next, seen, pages := "", 0, 0
	for {
		out := f.expect("GET", "/api/audit?action=data.backup&limit=100&cursor="+next, nil, 200)
		entries := auditEntries(t, out)
		for _, e := range entries {
			if n := e["details"].(map[string]any)["n"].(float64); int(n) != seen+1 {
				t.Fatalf("entry %v after %d", n, seen)
			}
			seen++
		}
		if pages++; len(entries) == 0 || len(entries) > 35 {
			t.Fatalf("page %d has %d entries of 240 kB each", pages, len(entries))
		}
		if next, _ = out["nextCursor"].(string); next == "" {
			break
		}
	}
	if seen != 120 {
		t.Errorf("%d entries on %d pages, want 120", seen, pages)
	}
}

// TestOfflinePageBytes: the same for the walk through an account, by folder,
// UIDVALIDITY and UID.
func TestOfflinePageBytes(t *testing.T) {
	w := newOfflineWorld(t)
	acc := w.imapAccount("mail", w.alice)
	fo := w.folder(acc.ID, "INBOX")
	for n := range 200 {
		w.save(fo, n)
	}
	w.sql(`UPDATE message_locations SET flags = ARRAY[repeat('f', 60000)]`)
	c := w.copyOf(w.offlineDevice())
	last, seen, pages := uint32(0), 0, 0
	for after := ""; ; {
		var p struct {
			Locations []offlineLocationJSON
			After     *string
		}
		if st, body := w.get(c.access, walkPath(acc.ID, after), &p); st != 200 {
			t.Fatalf("%d %s", st, body)
		}
		for _, l := range p.Locations {
			if l.UID != last+1 {
				t.Fatalf("UID %d after %d", l.UID, last)
			}
			last++
			seen++
		}
		if pages++; len(p.Locations) == 0 || len(p.Locations) > 140 {
			t.Fatalf("page %d has %d locations of 60 kB each", pages, len(p.Locations))
		}
		if p.After == nil {
			break
		}
		after = *p.After
	}
	if seen != 200 {
		t.Errorf("%d locations on %d pages, want 200", seen, pages)
	}
}

// TestOfflineChangesLong: a device whose accounts have more folder names
// than a request may load gets its whole copy and keeps it, and so does one
// whose changes are large.
func TestOfflineChangesLong(t *testing.T) {
	w := newOfflineWorld(t)
	acc := w.imapAccount("mail", w.alice)
	fo := w.folder(acc.ID, "INBOX")
	for n := range 200 {
		w.save(fo, n)
	}
	w.sql(`INSERT INTO folders (account_id, name) SELECT $1, repeat('<', 995) || i FROM generate_series(10001, 22000) i`, acc.ID)
	c := w.copyOf(w.offlineDevice())
	c.sync()
	if c.resyncs != 1 || len(c.entries) != 200 {
		t.Fatalf("%d starts, %d locations", c.resyncs, len(c.entries))
	}
	w.sql(`UPDATE message_locations SET flags = ARRAY[repeat('f', 60000)]`)
	id := w.save(fo, 500)
	pages := c.pages
	c.sync()
	if _, ok := c.entries[id]; !ok || c.resyncs != 1 || c.pages < pages+3 {
		t.Errorf("after the change: %d starts, %d pages, the new location %v", c.resyncs, c.pages-pages, ok)
	}
	for id, e := range c.walk(acc.ID) {
		if c.entries[id] != e {
			t.Fatalf("location %d is %.300s, a fresh walk has %.300s", id, c.entries[id].raw, e.raw)
		}
	}
}

// TestOfflineAccountsStream: GET /api/offline/accounts, sent while the
// folders are read in pages of 1,000, is what json.Marshal makes of the
// whole, and the tags are those of version 1.16, so that no device loads
// anything again after an upgrade.
func TestOfflineAccountsStream(t *testing.T) {
	w := newOfflineWorld(t)
	tok := w.offlineDevice()
	for i, n := range []string{"a<b", "leer", "m3"} {
		a := w.imapAccount(n, w.alice)
		if i != 1 {
			w.save(w.folder(a.ID, "INBOX"), 1)
			w.sql(`INSERT INTO folders (account_id, name, delimiter) SELECT $1, 'Größe <&> "' || i || E'\\' || repeat('x', i % 900), CASE WHEN i % 2 = 0 THEN '/' END FROM generate_series(1, 2999 + $2) i`, a.ID, i)
		}
	}
	tags := func() []string {
		t.Helper()
		var p offlinePage
		if st, body := w.get(tok.access, changesPath(""), &p); st != 200 {
			t.Fatalf("%d %s", st, body)
		}
		out := []string{}
		for _, a := range p.Accounts {
			out = append(out, a.Tag)
		}
		return out
	}
	if got := tags(); !slices.Equal(got, []string{"mKjOKwkWqpODDhReCws4ow", "zRYrOeRoG2GFzY6hfIPJfQ", "TPLvw3vyH5DBCWw-9Z3x8Q"}) {
		t.Errorf("the tags are %q", got)
	}

	// 1,000 and 2,001 folders, and an account the group does not let onto
	// devices.
	for _, a := range []struct {
		name string
		n    int
	}{{"page", 1000}, {"three", 2001}, {"locked", 3}} {
		w.sql(`INSERT INTO folders (account_id, name) SELECT $1, 'f' || i FROM generate_series(1, $2::int) i`, w.imapAccount(a.name, w.alice).ID, a.n)
	}
	var locked int64
	w.must(w.c.QueryRow(context.Background(), `SELECT id FROM accounts WHERE name = 'locked'`).Scan(&locked))
	storetest.SetContentState(t, w.dbURL, locked, "on")
	w.sql(`UPDATE customer_groups SET no_offline_copies = true`)
	st, body := w.get(tok.access, "/api/offline/accounts", nil)
	var want offlineAccountsJSON
	rows, err := w.c.Query(context.Background(), `SELECT a.id, a.name, f.id, f.name, f.delimiter, f.uidvalidity
		FROM accounts a LEFT JOIN folders f ON f.account_id = a.id AND a.name <> 'locked' ORDER BY a.name, f.id`)
	w.must(err)
	for rows.Next() {
		var id int64
		var name string
		var folder, uidvalidity *int64
		var fname, delimiter *string
		w.must(rows.Scan(&id, &name, &folder, &fname, &delimiter, &uidvalidity))
		if n := len(want.Accounts); n == 0 || want.Accounts[n-1].ID != id {
			a := offlineAccountJSON{ID: id, Name: name, Kind: "imap", Offline: name != "locked", Folders: []offlineFolderJSON{}}
			if name == "locked" {
				a.Reason = "group_setting"
			}
			want.Accounts = append(want.Accounts, a)
		}
		if folder != nil {
			a := &want.Accounts[len(want.Accounts)-1]
			fo := offlineFolderJSON{ID: *folder, Name: *fname, Delimiter: delimiter}
			fo.UIDValidity = uint32(*uidvalidity) //nolint:gosec // as stored
			a.Folders = append(a.Folders, fo)
		}
	}
	w.must(rows.Err())
	b, err := json.Marshal(want)
	w.must(err)
	if st != 200 || strings.TrimSpace(body) != string(b) || len(want.Accounts) != 6 {
		t.Errorf("%d, %d bytes of %d accounts, want the %d of json.Marshal", st, len(body), len(want.Accounts), len(b))
	}

	// An error in the first piece is an answer of its own, one after it
	// cuts the connection.
	w.sql(`ALTER TABLE folders RENAME TO folders_of_test`)
	for _, c := range []struct {
		what    string
		account string
	}{{"in the first account", "a<b"}, {"in the last", "three"}} {
		w.sql(fmt.Sprintf(`CREATE OR REPLACE VIEW folders AS SELECT f.* FROM folders_of_test f JOIN accounts a ON a.id = f.account_id
			WHERE a.name <> '%s' OR 1 / (f.id - (SELECT max(id) FROM folders_of_test l WHERE l.account_id = a.id AND l.id < f.id + 1)) IS NULL`, c.account))
		req, _ := http.NewRequest("GET", w.srv.URL+"/api/offline/accounts", nil)
		req.Header.Set("Authorization", "Bearer "+tok.access)
		resp, err := http.DefaultClient.Do(req)
		w.must(err)
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if first := c.account == "a<b"; first != (resp.StatusCode == 500 && err == nil && !strings.Contains(string(b), "accounts")) || !first && (resp.StatusCode != 200 || err == nil) {
			t.Errorf("an error %s: %d, %d bytes, %v", c.what, resp.StatusCode, len(b), err)
		}
	}
}

// TestOfflineAccountsFreesConnection: while a device takes its time to read
// the folders, the request holds no connection to the database.
func TestOfflineAccountsFreesConnection(t *testing.T) {
	_, dbURL := storetest.NewWithURL(t)
	one, err := store.Open(context.Background(), storetest.WithMaxConns(t, dbURL, 1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(one.Close)
	f := newAuthFixtureOn(t, Options{Syncer: &archive.Syncer{}, Runner: &archive.Runner{}}, io.Discard, one, dbURL)
	alice := f.addUser("alice", keyPassword, false)
	f.loginOK("alice", keyPassword)
	tok := f.offlineDevice()
	f.exec(`INSERT INTO folders (account_id, name) SELECT $1, repeat('<', 995) || i FROM generate_series(10001, 16000) i`, f.imapAccount("mail", alice).ID)
	req, _ := http.NewRequest("GET", f.srv.URL+"/api/offline/accounts", nil)
	req.Header.Set("Authorization", "Bearer "+tok.access)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	// The answer has begun; 36 MB of it do not fit into the connection.
	ctx, cancel := context.WithTimeout(context.Background(), testwait.Limit(t))
	defer cancel()
	if _, err := one.GetUserByName(ctx, "alice"); err != nil {
		t.Errorf("another request gets no connection: %v", err)
	}
	n, err := io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != 200 || err != nil || n < 6000*6*995 {
		t.Errorf("%d, %d bytes, %v", resp.StatusCode, n, err)
	}
}

// TestManyLocations: a message in more than 1,000 places shows the first
// 1,000 and their number. What is said about the message as a whole counts
// the others too: hold, retention, and whose shared account was read.
func TestManyLocations(t *testing.T) {
	w := newGroupWorld(t)
	w.account("x", "a-many")
	w.put("x/a-many", "INBOX", "M", msgShared)
	w.sql(`INSERT INTO message_locations (store_id, message_sha256, folder_id, uidvalidity, uid)
		SELECT l.store_id, l.message_sha256, l.folder_id, l.uidvalidity, 1000 + i FROM message_locations l JOIN folders f ON f.id = l.folder_id, generate_series(1, 999) i WHERE f.account_id = $1`, w.accounts["x/a-many"].ID)
	// Listed after those: x's own account with the hold and the longest
	// retention, and shared accounts, created against the order of names.
	w.account("x", "z-own")
	w.put("x/z-own", "INBOX", "M", msgShared)
	want := []string{"a/z1", "a/z2", "a/z3", "a/z4", "a/z5", "a/z6", "a/z7"}
	for _, key := range slices.Backward(want) {
		w.account("a", strings.TrimPrefix(key, "a/"))
		w.put(key, "INBOX", "M", msgShared)
		w.share(key, "x")
	}
	ctx := context.Background()
	for _, key := range append([]string{"x/a-many", "x/z-own"}, want...) {
		years := 1
		if key == "x/z-own" {
			years = 30
		}
		if _, err := w.st.AddRetentionRule(ctx, store.NewRetentionRule{AccountID: w.accounts[key].ID, Years: years}); err != nil {
			t.Fatal(err)
		}
	}
	own := w.accounts["x/z-own"].ID
	if _, err := w.st.AddLegalHold(ctx, store.NewLegalHold{Name: "case", Reason: "court", AccountID: &own}); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"", "/html", "/raw", "/parts/1"} {
		n := len(auditLog(t, w.st))
		status, body := w.fetch(w.creds["x"], "/api/messages/"+w.ids["M"]+path)
		entries := newEntries(t, w.st, n)
		if status != 200 || len(entries) != 1 {
			t.Fatalf("%q: %d, %d entries: %.300s", path, status, len(entries), body)
		}
		if via := viaKeys(details(t, entries[0])); !slices.Equal(via, want) {
			t.Errorf("%q: read through the accounts %q, want %q", path, via, want)
		}
		if path != "" {
			continue
		}
		var m messageJSON
		if err := json.Unmarshal(body, &m); err != nil {
			t.Fatal(err)
		}
		if len(m.Locations) != 1000 || m.LocationsTotal != 1008 {
			t.Errorf("%d locations of %d, want 1000 of 1008", len(m.Locations), m.LocationsTotal)
		}
		for _, l := range m.Locations {
			if l.Account != "a-many" || l.OnHold == nil || *l.OnHold {
				t.Fatalf("a location listed: %+v", l)
			}
		}
		if m.OnHold == nil || !*m.OnHold {
			t.Error("not on hold, but a copy that is not listed is")
		}
		if m.RetainUntil == nil || m.RetainUntil.Year() < 2050 {
			t.Errorf("kept until %v, want 30 years", m.RetainUntil)
		}
	}
}

// partWriter calls atFirst before the first byte of an answer.
type partWriter struct {
	*httptest.ResponseRecorder
	atFirst func()
	sent    int64
	keep    bool
}

func (w *partWriter) Write(p []byte) (int, error) {
	if w.atFirst != nil {
		w.atFirst()
		w.atFirst = nil
	}
	w.sent += int64(len(p))
	if !w.keep {
		return len(p), nil
	}
	return w.ResponseRecorder.Write(p)
}

// partWorld is an API fixture with one message whose part 1 has the given
// body, and a function that asks the server's handler for it.
func partWorld(t *testing.T, encoding string, body io.Reader) (f *apiFixture, sha string, get func(method string, w http.ResponseWriter) (cut bool)) {
	t.Helper()
	f = newAPIFixture(t)
	ctx := context.Background()
	accs, err := f.st.ListAccounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw := io.MultiReader(strings.NewReader("Message-ID: <part@x>\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary=\"B\"\r\n\r\n"+
		"--B\r\nContent-Type: text/plain\r\n\r\ntext\r\n--B\r\nContent-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"a.bin\"\r\nContent-Transfer-Encoding: "+encoding+"\r\n\r\n"),
		body, strings.NewReader("\r\n--B--\r\n"))
	meta, err := archive.PutMeta(ctx, f.st, f.blobs, raw, accs[0].ID, true)
	if err != nil {
		t.Fatal(err)
	}
	fo, err := f.st.GetOrCreateFolder(ctx, accs[0].ID, "INBOX")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.st.SaveBatch(ctx, fo.ID, 99, []store.MessageMeta{meta}, []store.Location{{FolderID: fo.ID, UIDValidity: 1, UID: 99}}); err != nil {
		t.Fatal(err)
	}
	h := f.srv.Config.Handler
	return f, meta.SHA256, func(method string, w http.ResponseWriter) (cut bool) {
		defer func() {
			if v := recover(); v != nil {
				if v != http.ErrAbortHandler { //nolint:errorlint // the value itself
					panic(v)
				}
				cut = true
			}
		}()
		h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, method, "http://127.0.0.1/api/messages/"+meta.SHA256+"/parts/1", http.NoBody))
		return false
	}
}

// base64Lines is body in base64, in lines of 76 characters.
func base64Lines(body []byte) io.Reader {
	s := base64.StdEncoding.EncodeToString(body)
	var out strings.Builder
	for line := range slices.Chunk([]byte(s), 76) {
		out.Write(line)
		out.WriteString("\r\n")
	}
	return strings.NewReader(out.String())
}

// TestPartStreams: an attachment comes whole, with its size, and is never in
// memory as a whole.
func TestPartStreams(t *testing.T) {
	want := bytes.Repeat([]byte("0123456789abcde\n"), 16<<16) // 16 MiB
	f, _, get := partWorld(t, "base64", base64Lines(want))
	w := &partWriter{ResponseRecorder: httptest.NewRecorder(), keep: true}
	if cut := get("GET", w); cut || w.Code != 200 || w.Header().Get("Content-Length") != fmt.Sprint(len(want)) || !bytes.Equal(w.Body.Bytes(), want) {
		t.Fatalf("%d, cut %v, length %s, %d bytes", w.Code, cut, w.Header().Get("Content-Length"), w.Body.Len())
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	w = &partWriter{ResponseRecorder: httptest.NewRecorder()}
	if get("GET", w); w.sent != int64(len(want)) {
		t.Fatalf("%d bytes sent", w.sent)
	}
	runtime.ReadMemStats(&after)
	if got := after.TotalAlloc - before.TotalAlloc; got > 4*mib {
		t.Errorf("%d KiB allocated for a part of 16 MiB", got>>10)
	}
	w = &partWriter{ResponseRecorder: httptest.NewRecorder(), keep: true}
	if get("HEAD", w); w.Code != 200 || w.sent != 0 || w.Header().Get("Content-Length") != fmt.Sprint(len(want)) {
		t.Errorf("HEAD: %d, %d bytes, length %s", w.Code, w.sent, w.Header().Get("Content-Length"))
	}
	checkGate(t, f.server.streams, 0)
	checkGate(t, f.server.partWalks, 0)
}

// zeros is n bytes of text without end.
func zeros(n int64) io.Reader {
	return io.LimitReader(endless{}, n)
}

type endless struct{}

func (endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = '0'
		if i%72 == 71 {
			p[i] = '\n'
		}
	}
	return len(p), nil
}

// TestPartErrors: an attachment that cannot be read, or is too large, is an
// error before the first byte. One that fails later is cut off and never
// looks complete.
func TestPartErrors(t *testing.T) {
	for name, body := range map[string]struct {
		encoding string
		body     io.Reader
	}{
		"broken":    {"base64", io.MultiReader(base64Lines(make([]byte, 1<<20)), strings.NewReader("!!!!"))},
		"too large": {"7bit", zeros(maxPartSize + 100)},
	} {
		_, _, get := partWorld(t, body.encoding, body.body)
		w := &partWriter{ResponseRecorder: httptest.NewRecorder(), keep: true}
		if cut := get("GET", w); cut || w.Code != 500 || strings.TrimSpace(w.Body.String()) != `{"error":"cannot read part"}` {
			t.Errorf("%s: %d, cut %v, %d bytes: %.100s", name, w.Code, cut, w.sent, w.Body)
		}
	}
	f, sha, get := partWorld(t, "7bit", zeros(8*mib))
	accs, err := f.st.ListAccounts(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	sid, err := f.st.AccountStoreID(context.Background(), accs[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(f.blobs.Root(), blobstore.RelPathIn(sid, sha))
	w := &partWriter{ResponseRecorder: httptest.NewRecorder(), atFirst: func() {
		if err := os.Chmod(file, 0o600); err != nil { //nolint:gosec // of this test
			t.Error(err)
		}
		if err := os.Truncate(file, 2*mib); err != nil {
			t.Error(err)
		}
	}}
	if cut := get("GET", w); !cut || w.sent == 0 || w.sent >= 8*mib {
		t.Errorf("a file that ends early: cut %v after %d bytes", cut, w.sent)
	}
	checkGate(t, f.server.streams, 0)
	checkGate(t, f.server.partWalks, 0)
}

// lateDone is a context that ends when it was asked for its error n times.
type lateDone struct {
	context.Context
	cancel context.CancelFunc
	n      atomic.Int64
}

func (l *lateDone) Err() error {
	if l.n.Add(-1) == 0 {
		l.cancel()
	}
	return l.Context.Err()
}

// TestPartEndsWithRequest: the first pass over an attachment, which sends
// nothing, ends when the request does. It asks before each piece it reads,
// everything before it only a few times.
func TestPartEndsWithRequest(t *testing.T) {
	f, sha, _ := partWorld(t, "7bit", zeros(8*mib))
	ctx := &lateDone{}
	ctx.Context, ctx.cancel = context.WithCancel(context.Background())
	defer ctx.cancel()
	ctx.n.Store(500)
	w := &partWriter{ResponseRecorder: httptest.NewRecorder()}
	f.srv.Config.Handler.ServeHTTP(w, httptest.NewRequestWithContext(ctx, "GET", "http://127.0.0.1/api/messages/"+sha+"/parts/1", http.NoBody))
	if ctx.Context.Err() == nil || w.sent > 1000 || w.Code == 200 {
		t.Errorf("ended %v, status %d, %d bytes sent", ctx.Context.Err(), w.Code, w.sent)
	}
}

// TestPartAudited: the entry in the Log is there before the first byte of an
// attachment, and without it nothing is sent.
func TestPartAudited(t *testing.T) {
	f, _, get := partWorld(t, "7bit", strings.NewReader("content"))
	n := len(auditLog(t, f.st))
	var atFirst []store.AuditRecord
	w := &partWriter{ResponseRecorder: httptest.NewRecorder(), keep: true, atFirst: func() { atFirst = newEntries(t, f.st, n) }}
	if get("GET", w); w.Body.String() != "content" || len(atFirst) != 1 || atFirst[0].Action != "message.part" {
		t.Errorf("%q sent with the entries %+v", w.Body, atFirst)
	}
	breakAudit(t, f.dbURL)
	w = &partWriter{ResponseRecorder: httptest.NewRecorder(), keep: true}
	if get("GET", w); w.Code != 503 || strings.HasSuffix(w.Body.String(), "content") {
		t.Errorf("without the entry: %d %q", w.Code, w.Body)
	}
}
