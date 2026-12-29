package store_test

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/db"
	"github.com/pklnx/archivum/internal/store/storetest"
)

type searchMsg struct {
	sha     string
	id      string // Message-ID
	subject string
	from    string
	sent    string // RFC 3339
	body    string
	data    store.IndexData
}

// searchFixture stores messages in two accounts of one user: "privat"
// (INBOX, Sent) and "arbeit" (INBOX).
type searchFixture struct {
	t       *testing.T
	ctx     context.Context
	st      *store.Store
	owner   int64
	folders map[string]int64 // "account/folder"
	uid     uint32
}

func newSearchFixture(t *testing.T) *searchFixture {
	t.Helper()
	f := &searchFixture{t: t, ctx: context.Background(), st: storetest.New(t), folders: map[string]int64{}}
	u, err := f.st.CreateUser(f.ctx, "alice", "h", false)
	if err != nil {
		t.Fatal(err)
	}
	f.owner = u.ID
	accounts := map[string]int64{}
	for _, path := range []string{"privat/INBOX", "privat/Sent", "arbeit/INBOX"} {
		account, folder, _ := strings.Cut(path, "/")
		if _, ok := accounts[account]; !ok {
			acc := &store.Account{Name: account, Host: "h", Port: 993, TLSMode: store.TLSModeTLS, Username: "u", PasswordEnc: []byte{1}, OwnerID: &u.ID}
			if err := f.st.CreateAccount(f.ctx, acc); err != nil {
				t.Fatal(err)
			}
			accounts[account] = acc.ID
		}
		fo, err := f.st.GetOrCreateFolder(f.ctx, accounts[account], folder)
		if err != nil {
			t.Fatal(err)
		}
		f.folders[path] = fo.ID
	}
	return f
}

func (f *searchFixture) add(path string, m searchMsg) {
	f.t.Helper()
	sent, err := time.Parse(time.RFC3339, m.sent)
	if err != nil {
		f.t.Fatal(err)
	}
	m.data.BodyText = m.body
	meta := store.MessageMeta{
		SHA256: m.sha, Size: 1, StoredPath: m.sha, MessageID: m.id, Subject: m.subject, From: m.from, SentAt: &sent, IndexData: m.data,
	}
	f.uid++
	folder := f.folders[path]
	loc := store.Location{FolderID: folder, UIDValidity: 1, UID: f.uid}
	if _, err := f.st.SaveBatch(f.ctx, folder, f.uid, []store.MessageMeta{meta}, []store.Location{loc}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *searchFixture) search(filter store.SearchFilter) []string {
	f.t.Helper()
	if filter.Scope.Viewer == 0 {
		filter.Scope = storetest.Viewer(f.t, f.st, f.owner)
	}
	if filter.Limit == 0 {
		filter.Limit = 50
	}
	rows, err := f.st.SearchMessages(f.ctx, filter)
	if err != nil {
		f.t.Fatal(err)
	}
	out := []string{}
	for _, r := range rows {
		out = append(out, strings.TrimSpace(r.SHA256)) // CHAR(64) pads short test hashes
	}
	return out
}

func date(s string) *time.Time {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		panic(err)
	}
	return &t
}

func TestSearchFilters(t *testing.T) {
	f := newSearchFixture(t)
	f.add("privat/Sent", searchMsg{
		sha: "steuer", subject: "Einspruch Steuerbescheid", from: "Alice <alice@example.com>", sent: "2024-03-10T09:00:00Z",
		body: "Sehr geehrte Damen und Herren, anbei der Einspruch.",
		data: store.IndexData{
			To: "Finanzamt Köln <poststelle@fa-koeln.example>", Cc: "Steuerberater Weber <weber@kanzlei.example>",
			AttachmentNames: []string{"Einspruch.pdf", "Belege 2023.zip"}, HasAttachment: true,
		},
	})
	f.add("privat/INBOX", searchMsg{
		sha: "bescheid", subject: "Ihr Bescheid", from: "Finanzamt Köln <poststelle@fa-koeln.example>", sent: "2024-01-15T09:00:00Z",
		body: "Den Bescheid finden Sie im Anhang.",
		data: store.IndexData{To: "alice@example.com", AttachmentNames: []string{"Bescheid_2023.pdf"}, HasAttachment: true},
	})
	f.add("privat/INBOX", searchMsg{
		sha: "rabatt", subject: "100% Rabatt", from: "shop@example.com", sent: "2023-06-01T09:00:00Z",
		body: "Nur heute.",
		data: store.IndexData{To: "alice+100%@example.com"},
	})
	f.add("arbeit/INBOX", searchMsg{
		sha: "meeting", subject: "Termin", from: "Bob <bob@firma.example>", sent: "2023-01-20T09:00:00Z",
		body: "Termin mit dem Finanzamt am Montag.",
		data: store.IndexData{To: "alice@firma.example", Cc: "team_lead@firma.example", HasAttachment: true}, // unnamed attachment
	})

	cases := []struct {
		name   string
		filter store.SearchFilter
		want   []string
	}{
		{"all", store.SearchFilter{}, []string{"steuer", "bescheid", "rabatt", "meeting"}},
		{"to name", store.SearchFilter{To: "finanzamt"}, []string{"steuer"}},
		{"to address", store.SearchFilter{To: "poststelle@FA-koeln"}, []string{"steuer"}},
		{"to matches cc", store.SearchFilter{To: "weber"}, []string{"steuer"}},
		{"to escapes %", store.SearchFilter{To: "+100%@"}, []string{"rabatt"}},
		{"to escapes _", store.SearchFilter{To: "team_lead"}, []string{"meeting"}},
		{"to _ is literal", store.SearchFilter{To: "team_"}, []string{"meeting"}},
		{"to % is literal", store.SearchFilter{To: "alice%"}, []string{}},
		{"from", store.SearchFilter{From: "Finanzamt"}, []string{"bescheid"}},
		{"from address", store.SearchFilter{From: "bob@"}, []string{"meeting"}},
		{"attachment", store.SearchFilter{Attachment: "einspruch"}, []string{"steuer"}},
		{"attachment second name", store.SearchFilter{Attachment: "belege"}, []string{"steuer"}},
		{"has attachment", store.SearchFilter{HasAttachment: true}, []string{"steuer", "bescheid", "meeting"}},
		{"after inclusive", store.SearchFilter{After: date("2024-01-15")}, []string{"steuer", "bescheid"}},
		{"before exclusive", store.SearchFilter{Before: date("2024-01-15")}, []string{"rabatt", "meeting"}},
		{"date range", store.SearchFilter{After: date("2023-06-01"), Before: date("2024-03-10")}, []string{"bescheid", "rabatt"}},
		{"to and query", store.SearchFilter{To: "finanzamt", Query: "Einspruch"}, []string{"steuer"}},
		{"to and other query", store.SearchFilter{To: "finanzamt", Query: "Termin"}, []string{}},
		{"account", store.SearchFilter{HasAttachment: true, Scope: f.own("privat")}, []string{"steuer", "bescheid"}},
		{"folder", store.SearchFilter{HasAttachment: true, Scope: f.own("privat"), Folder: "Sent"}, []string{"steuer"}},
		{"to and dates", store.SearchFilter{To: "alice", After: date("2023-01-01"), Before: date("2024-01-01")}, []string{"rabatt", "meeting"}},
		{"from and attachment", store.SearchFilter{From: "finanzamt", Attachment: "bescheid"}, []string{"bescheid"}},
		// Free text stays on subject, sender and body.
		{"query skips recipients", store.SearchFilter{Query: "Weber"}, []string{}},
		{"query skips recipient address", store.SearchFilter{Query: "poststelle@fa-koeln.example"}, []string{"bescheid"}},
		{"query skips attachment names", store.SearchFilter{Query: "Belege"}, []string{}},
		{"query body", store.SearchFilter{Query: "Finanzamt"}, []string{"bescheid", "meeting"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := f.search(c.filter); !slices.Equal(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}

	// The cursor continues a filtered listing.
	rows, err := f.st.SearchMessages(f.ctx, store.SearchFilter{Scope: storetest.Viewer(t, f.st, f.owner), HasAttachment: true, Limit: 1})
	if err != nil || len(rows) != 1 || !rows[0].HasAttachment {
		t.Fatalf("first page = %+v, %v", rows, err)
	}
	next := f.search(store.SearchFilter{HasAttachment: true, CursorAt: &rows[0].SortAt, CursorSHA: strings.TrimSpace(rows[0].SHA256)})
	if !slices.Equal(next, []string{"bescheid", "meeting"}) {
		t.Errorf("second page = %v", next)
	}
	all, err := f.st.SearchMessages(f.ctx, store.SearchFilter{Scope: storetest.Viewer(t, f.st, f.owner), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if r.HasAttachment != (strings.TrimSpace(r.SHA256) != "rabatt") {
			t.Errorf("%s: HasAttachment = %v", r.SHA256, r.HasAttachment)
		}
	}
}

// explainer is a db.DBTX that records the query instead of running it.
type explainer struct {
	sql  string
	args []any
}

var errRecorded = errors.New("recorded")

func (e *explainer) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, errRecorded
}

func (e *explainer) Query(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
	e.sql, e.args = sql, args
	return nil, errRecorded
}

// QueryRow records a :one query; its row fails with errRecorded.
func (e *explainer) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	e.sql, e.args = sql, args
	return recordedRow{}
}

type recordedRow struct{}

func (recordedRow) Scan(...any) error { return errRecorded }

// messageIndex finds the indexes of messages in a plan.
var messageIndex = regexp.MustCompile(`\bmessages_[a-z_]+(_idx|_pkey)\b|\bmessages_pkey\b`)

// The lists and searches and reindex use their indexes on an archive of
// 50,000 messages, a quarter of them with attachments. The plans are those
// of the statements with the given parameters. Counter-proof of the searches: drop the OFFSET 0
// fence of the message arm of TextCandidates and the plan walks
// messages_sort_idx; drop messages_keys_idx.
func TestSearchFilterPlans(t *testing.T) {
	st, url := storetest.NewWithURL(t)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	seed := `
INSERT INTO users (name, password_hash, group_id) SELECT 'plan', 'x', min(id) FROM customer_groups;
INSERT INTO accounts (name, host, port, tls_mode, username, password_enc, owner_id)
VALUES ('a', 'h', 993, 'tls', 'u', '\x00', (SELECT id FROM users));
INSERT INTO folders (account_id, name, uidvalidity) SELECT id, 'INBOX', 1 FROM accounts;
INSERT INTO messages (sha256, size, stored_path, subject, from_addr, sent_at, to_addr, cc_addr,
                      attachment_names, has_attachment, index_version)
SELECT encode(sha256(i::text::bytea), 'hex'), 1000, 'x', 'Betreff ' || i, 'sender' || (i % 500) || '@example.com',
       timestamptz '2020-01-01' + i * interval '1 hour',
       CASE WHEN i % 5000 = 0 THEN 'Finanzamt <poststelle@finanzamt.example>' ELSE 'kunde' || i || '@example.com' END,
       CASE WHEN i % 3 = 0 THEN 'kopie' || (i % 100) || '@example.com' END,
       CASE WHEN i % 4 = 0 THEN 'rechnung-' || i || '.pdf' END,
       i % 4 = 0, 2
FROM generate_series(1, 50000) i;
INSERT INTO message_locations (message_sha256, folder_id, uidvalidity, uid)
SELECT encode(sha256(i::text::bytea), 'hex'), (SELECT id FROM folders), 1, i FROM generate_series(1, 50000) i;
UPDATE message_locations SET gone_at = now() WHERE uid % 1000 = 0;
-- Two folders with old mail only, one with more than maxAddressMatches.
INSERT INTO folders (account_id, name, uidvalidity) SELECT a.id, n, 1 FROM accounts a, unnest(ARRAY['Rare', 'Old']) n;
UPDATE message_locations l SET folder_id = f.id FROM folders f WHERE f.name = 'Rare' AND l.uid <= 10 OR f.name = 'Old' AND l.uid BETWEEN 11 AND 21000;
INSERT INTO accounts (name, host, port, tls_mode, username, password_enc, owner_id, kind)
VALUES ('j', '', 0, 'none', '', '\x00', (SELECT id FROM users), 'smtp');
INSERT INTO folders (account_id, name, uidvalidity) SELECT id, 'INBOX', 1 FROM accounts WHERE kind = 'smtp';
INSERT INTO message_locations (message_sha256, folder_id, uidvalidity, uid)
SELECT encode(sha256(i::text::bytea), 'hex'), (SELECT f.id FROM folders f JOIN accounts a ON a.id = f.account_id WHERE a.kind = 'smtp'), 1, i
FROM generate_series(1, 50000) i;
INSERT INTO envelopes (location_id, mail_from, rcpt_to, rcpt_text, addr_keys)
SELECT l.id, 'sender@example.com', ARRAY['bcc' || l.uid || '@example.com', 'kunde' || l.uid || '@example.com'],
       'bcc' || l.uid || E'@example.com\nkunde' || l.uid || '@example.com',
       ARRAY['bcc' || l.uid || '@example.com', 'kunde' || l.uid || '@example.com', 'sender@example.com']
FROM message_locations l JOIN folders f ON f.id = l.folder_id JOIN accounts a ON a.id = f.account_id WHERE a.kind = 'smtp';
-- A second user with an empty account of their own, who has the first
-- user's imap account shared (#389).
INSERT INTO users (name, password_hash, group_id) SELECT 'reader', 'x', min(id) FROM customer_groups;
INSERT INTO accounts (name, host, port, tls_mode, username, password_enc, owner_id)
VALUES ('own', 'h', 993, 'tls', 'u', '\x00', (SELECT id FROM users WHERE name = 'reader'));
INSERT INTO folders (account_id, name, uidvalidity)
SELECT id, 'INBOX', 1 FROM accounts WHERE owner_id = (SELECT id FROM users WHERE name = 'reader');
INSERT INTO account_shares (account_id, user_id)
SELECT a.id, u.id FROM accounts a, users u WHERE a.name = 'a' AND u.name = 'reader';
-- Attachment text of every message with an attachment; half of them are
-- done (#390).
INSERT INTO attachment_texts (message_sha256, part_index, filename, status, body_text)
SELECT sha256, 1, 'rechnung.pdf', 'ok', 'Rechnung Betrag ' || substr(sha256, 1, 12) FROM messages WHERE has_attachment;
INSERT INTO attachment_index_state (message_sha256, version)
SELECT sha256, {done} FROM messages WHERE has_attachment AND sort_at < timestamptz '2022-11-01';
INSERT INTO jobs (kind, key, message_sha256, priority, max_attempts, state, finished_at)
SELECT 'attachment_text', message_sha256, message_sha256, 100, 3, 'done', now() FROM attachment_index_state;
ANALYZE;`
	// Done: at the current version (store.AttachmentIndexVersion).
	seed = strings.ReplaceAll(seed, "{done}", strconv.Itoa(store.AttachmentIndexVersion))
	if _, err := conn.Exec(ctx, legacySeed(seed)); err != nil {
		t.Fatal(err)
	}
	// Merge the GIN pending lists, as autovacuum does on a live archive.
	if _, err := conn.Exec(ctx, "VACUUM ANALYZE envelopes, attachment_texts"); err != nil {
		t.Fatal(err)
	}
	var owner, reader int64
	if err := conn.QueryRow(ctx, `SELECT id FROM users WHERE name = 'plan'`).Scan(&owner); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRow(ctx, `SELECT id FROM users WHERE name = 'reader'`).Scan(&reader); err != nil {
		t.Fatal(err)
	}
	// Every case runs with the owner's scope and with the reader's, as the
	// web server builds them.
	scopes := []struct {
		name string
		sc   store.Scope
	}{
		{"owner", storetest.Viewer(t, st, owner)},
		{"shared user", storetest.Viewer(t, st, reader)},
	}
	if len(scopes[0].sc.Accounts) != 2 || len(scopes[1].sc.Accounts) != 2 || !scopes[1].sc.HasShared() {
		t.Fatalf("scopes %+v", scopes)
	}
	// And with the reader's shared account restricted to its folder, as
	// an auditor's scope is (#393).
	var folder int64
	if err := conn.QueryRow(ctx, `SELECT f.id FROM folders f JOIN accounts a ON a.id = f.account_id WHERE a.name = 'a' AND f.name = 'INBOX'`).Scan(&folder); err != nil {
		t.Fatal(err)
	}
	shared := scopes[1].sc.Shared()
	scopes = append(scopes, struct {
		name string
		sc   store.Scope
	}{"restricted", shared.Restrict(map[int64][]int64{shared.Accounts[0].ID: {folder}}, nil, nil)})

	explain := func(t *testing.T, rec *explainer) string {
		t.Helper()
		rows, err := conn.Query(ctx, "EXPLAIN "+rec.sql, rec.args...)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(lines, "\n")
	}
	// The lists and searches: the statements as textPage sends them, with their
	// arguments, explained in a transaction with the settings it sent. No
	// text reaches any index but those of the search keys, and every lookup
	// by hash goes through the key it is for. Counter-proof, fails: LocalList
	// for a search with a text too; has_attachment alone in ScopeNewest.
	t.Run("lists", func(t *testing.T) {
		type sent struct {
			sql  string
			args []any
		}
		var mu sync.Mutex
		var got []sent
		traced, err := store.Open(ctx, url, store.WithQueryStartArgsHook(func(sql string, args []any) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, sent{sql, args})
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer traced.Close()
		var word string
		if err := conn.QueryRow(ctx, `SELECT substr(message_sha256, 1, 12) FROM attachment_texts LIMIT 1`).Scan(&word); err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, `UPDATE message_locations SET attachment_text_ok = true WHERE message_sha256 LIKE $1 || '%'`, word); err != nil {
			t.Fatal(err)
		}
		uses := map[string][]string{
			"TextCandidates":         {"messages_keys_idx"},
			"GoneCandidates":         {"message_locations_gone_idx"},
			"ScopeNewest":            {"messages_store_sort_idx"},
			"SearchMessagesPage":     {"sha_idx on message_locations"},
			"SearchThreadsPage":      {"sha_idx on message_locations", "messages_thread_idx"},
			"CountThreadPageMatches": {"sha_idx on message_locations", "messages_thread_idx"},
			"AttachmentSnippets":     {"attachment_texts_pkey"},
			"VisibleByFolder":        {"message_locations_folder"},
			"FolderSizes":            {"message_locations_folder"},
			"FolderMessages":         {"message_locations_folder"},
			"SearchStores":           {"store_holdings_search_idx"},
		}
		seen := map[string]bool{}
		hour := func(h int) *time.Time {
			at := time.Date(2021, 3, 1, h, 0, 0, 0, time.UTC)
			return &at
		}
		check := func(filters []store.SearchFilter) {
			for _, scope := range scopes {
				for _, f := range filters {
					for _, threads := range []bool{false, true} {
						f.Scope, f.Limit = scope.sc, 51
						got = nil
						search := traced.SearchMessages
						if threads {
							search = traced.SearchThreads
						}
						if _, err := search(ctx, f); err != nil {
							t.Fatal(err)
						}
						tx, err := conn.Begin(ctx)
						if err != nil {
							t.Fatal(err)
						}
						for _, q := range got {
							name, _, _ := strings.Cut(strings.TrimPrefix(q.sql, "-- name: "), " ")
							if name == "LocalSearch" || name == "LocalList" {
								if _, err := tx.Exec(ctx, q.sql, q.args...); err != nil {
									t.Fatal(err)
								}
							}
							want, ok := uses[name]
							if !ok {
								continue
							}
							seen[name] = true
							plan := explain(t, &explainer{sql: q.sql, args: q.args})
							if name == "ScopeNewest" && f.Thread != "" {
								want = []string{"messages_thread_idx"}
							}
							if name == "TextCandidates" {
								// Switched off, a scan is still taken where the
								// planner finds no other.
								if strings.Contains(plan, "Disabled: true") {
									t.Errorf("%s, %+v, threads %v: a scan of %s is switched off:\n%s", scope.name, f, threads, name, plan)
								}
								if f.Query != "" {
									want = append(slices.Clone(want), "attachment_texts_keys_idx")
								}
								if f.To != "" && len(store.ScopeEnvelopeIDs(scope.sc)) > 0 {
									want = append(slices.Clone(want), "envelopes_keys_idx")
								}
							}
							for _, index := range want {
								if !strings.Contains(plan, index) {
									t.Errorf("%s, %+v, threads %v: %s does not use %s:\n%s", scope.name, f, threads, name, index, plan)
								}
							}
							for _, index := range messageIndex.FindAllString(plan, -1) {
								if !storeIndexes[index] {
									t.Errorf("%s, %+v, threads %v: %s uses %s, which has no store:\n%s", scope.name, f, threads, name, index, plan)
								}
							}
							for _, index := range []string{"Seq Scan on m", "Seq Scan on attachment_texts", "Seq Scan on envelopes"} {
								if strings.Contains(plan, index) {
									t.Errorf("%s, %+v, threads %v: %s uses %s:\n%s", scope.name, f, threads, name, index, plan)
								}
							}
						}
						if err := tx.Rollback(ctx); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
		}
		check([]store.SearchFilter{
			{Query: "Zahlungsziel"}, {Query: "Betreff"}, {Query: word}, {Query: "-Betreff"}, {From: "sender42@"}, {To: "finanzamt"}, {To: "bcc4200@"},
			{Attachment: "rechnung-4200"}, {Gone: true}, {Query: "Betreff", Gone: true}, {}, {HasAttachment: true}, {Thread: "m4240@x"},
			{Folder: "Rare"}, {Folder: "Old"},
		})
		// Sparse attachments and narrow date bounds still read by store only
		// (see TestSearchFilterPlans, TestListReadsOwnStoresOnly).
		attached := func(which string) {
			if _, err := conn.Exec(ctx, `SET session_replication_role = replica; UPDATE messages SET has_attachment = `+which+` WHERE has_attachment <> `+which+`;
				RESET session_replication_role; ANALYZE messages`); err != nil {
				t.Fatal(err)
			}
		}
		attached(`(coalesce(attachment_names, '') ~ '000')`)
		check([]store.SearchFilter{
			{HasAttachment: true}, {HasAttachment: true, Folder: "Old"}, {HasAttachment: true, After: hour(0), Before: hour(8)}, {HasAttachment: true, Query: "Betreff"},
			{After: hour(0), Before: hour(8)}, {After: hour(0), Before: hour(8), Query: "Betreff"},
		})
		attached(`(attachment_names IS NOT NULL)`)
		for name := range uses {
			if !seen[name] {
				t.Errorf("no search sent %s", name)
			}
		}
	})

	// The backfill walks the messages with attachments newest first and
	// looks up each one's state by key. The jobs that are not done are
	// read once per batch (the queue holds about one batch of them).
	t.Run("attachment pending", func(t *testing.T) {
		var rec explainer
		at := time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)
		after := strings.Repeat("8", 64)
		for _, p := range []db.ListAttachmentPendingParams{
			{Version: store.AttachmentIndexVersion, RowLimit: 1000},
			{Version: store.AttachmentIndexVersion, RowLimit: 1000, AfterSortAt: &at, AfterSha: &after},
		} {
			if _, err := db.New(&rec).ListAttachmentPending(ctx, p); !errors.Is(err, errRecorded) {
				t.Fatalf("record: %v", err)
			}
			plan := explain(t, &rec)
			for _, index := range []string{"messages_attachment_sort_idx", "attachment_index_state_pkey"} {
				if !strings.Contains(plan, index) {
					t.Errorf("plan does not use %s:\n%s", index, plan)
				}
			}
			if strings.Contains(strings.ReplaceAll(plan, "Seq Scan on jobs", ""), "Seq Scan") {
				t.Errorf("plan has a Seq Scan:\n%s", plan)
			}
		}
	})

	// Counting the lost messages of a run starts from the gone locations.
	t.Run("lost messages", func(t *testing.T) {
		var rec explainer
		p := db.LostMessagesParams{AccountID: 1, RunID: 1, Baseline: []int64{}}
		if _, err := db.New(&rec).LostMessages(ctx, p); !errors.Is(err, errRecorded) {
			t.Fatalf("record: %v", err)
		}
		plan := explain(t, &rec)
		if !strings.Contains(plan, "message_locations_gone_idx") || strings.Contains(plan, "Seq Scan on message_locations") {
			t.Errorf("plan does not start from the gone locations:\n%s", plan)
		}
	})

	// Each reindex batch seeks to its start in the index by store and hash
	// instead of reading from the first row again. Right after the upgrade, every row
	// is pending.
	t.Run("reindex batch", func(t *testing.T) {
		if _, err := conn.Exec(ctx, `UPDATE messages SET index_version = 0; ANALYZE messages`); err != nil {
			t.Fatal(err)
		}
		var rec explainer
		p := db.ListUnindexedParams{IndexVersion: store.IndexVersion, After: strings.Repeat("8", 64), RowLimit: 200}
		if _, err := db.New(&rec).ListUnindexed(ctx, p); !errors.Is(err, errRecorded) {
			t.Fatalf("record: %v", err)
		}
		// The cursor is the whole key (#35), store by store.
		if plan := explain(t, &rec); !strings.Contains(plan, "Index Cond: (ROW(store_id, sha256) >") {
			t.Errorf("plan does not seek by store and hash:\n%s", plan)
		}
	})
}

// own is the fixture owner's scope narrowed to their account of this name.
func (f *searchFixture) own(name string) store.Scope {
	f.t.Helper()
	return storetest.OwnAccount(f.t, f.st, f.owner, name)
}
