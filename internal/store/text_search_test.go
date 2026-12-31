package store_test

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// textWorld is a random archive for the comparisons of the search with a
// text: a reader with import accounts, an account with content encryption
// and a journal, one account and one journal of somebody else that they may
// read, and accounts of others that hold much of the same mail.
type textWorld struct {
	t   *testing.T
	st  *store.Store
	url string
	c   *pgx.Conn
	ctx context.Context
	r   *rand.Rand

	reader, ann, other                                        *store.User
	first, second, sealed, journal, shared, addressed, theirs *store.Account
	folders                                                   map[int64][]int64
	uid                                                       uint32
	n                                                         int
	mails                                                     []store.MessageMeta
}

// textWords are few, so that random filters meet the random mail. No word
// shares a run of three letters with another one, except the two forms of
// a stem and the pair "bat" and "combat".
var textWords = []string{"Rechnung", "Rechnungen", "quartz", "Müller", "bat", "combat", "x9", "Ağız", "foo_bar", "100%"}

func newTextWorld(t *testing.T, seed uint64, deduplicate, upgraded bool) *textWorld {
	t.Helper()
	st, url := storetest.NewWithURL(t)
	st.SetContentKeys(storetest.ContentKeys(t))
	w := &textWorld{t: t, st: st, url: url, c: connect(t, url), ctx: context.Background(), r: rand.New(rand.NewPCG(seed, 7)), folders: map[int64][]int64{}}
	g, err := st.CreateGroupWith(w.ctx, "G", deduplicate)
	w.must(err)
	user := func(name string) *store.User {
		u, err := st.CreateUserInGroup(w.ctx, store.NewUser{Name: name, PasswordHash: "h", GroupID: g.ID})
		w.must(err)
		return u
	}
	w.reader, w.ann, w.other = user("reader"), user("ann"), user("other")
	imp := func(owner *store.User, name string) *store.Account {
		a := &store.Account{Kind: store.KindImport, Name: name, OwnerID: &owner.ID}
		w.must(st.CreateAccount(w.ctx, a))
		return a
	}
	smtp := func(owner *store.User, name string) *store.Account {
		a := &store.Account{Name: name, Enabled: true, OwnerID: &owner.ID}
		w.must(st.CreateSMTPAccount(w.ctx, a, []string{name + "@archive.test"}))
		return a
	}
	w.first, w.second, w.shared, w.theirs = imp(w.reader, "first"), imp(w.reader, "second"), imp(w.other, "shared"), imp(w.other, "theirs")
	w.journal, w.addressed = smtp(w.reader, "journal"), smtp(w.other, "addressed")
	imp(w.ann, "empty")
	_, err = st.ShareAccount(w.ctx, w.shared.Ref(), w.reader.ID)
	w.must(err)
	for _, u := range []*store.User{w.reader, w.ann} {
		_, err = st.AddAddressAccess(w.ctx, w.addressed.Ref(), u.ID, "rcpt1@example.com", "2024-01-01", "2024-12-31")
		w.must(err)
	}
	accounts := []*store.Account{w.first, w.second, w.shared, w.theirs, w.journal, w.addressed}
	if upgraded {
		w.fill(accounts, 90)
		storetest.Upgraded(t, url)
		w.settleSome()
	}
	if !deduplicate {
		w.sealed = imp(w.reader, "sealed")
		storetest.SetContentState(t, url, w.sealed.ID, store.ContentOn)
		accounts = append(accounts, w.sealed)
	}
	w.fill(accounts, 90)
	w.exec(`UPDATE message_locations SET gone_at = now() WHERE id % 4 = 0`)
	w.exec(`UPDATE message_locations SET attachment_text_ok = false WHERE id % 5 = 0`)
	return w
}

// newTestRand is for fixtures that need no other seed.
func newTestRand() *rand.Rand { return rand.New(rand.NewPCG(1, 7)) }

func (w *textWorld) must(err error) {
	w.t.Helper()
	if err != nil {
		w.t.Fatal(err)
	}
}

func (w *textWorld) exec(sql string, args ...any) {
	w.t.Helper()
	if _, err := w.c.Exec(w.ctx, sql, args...); err != nil {
		w.t.Fatalf("%s: %v", sql, err)
	}
}

func (w *textWorld) word() string { return textWords[w.r.IntN(len(textWords))] }

func (w *textWorld) words(n int) string {
	out := make([]string, n)
	for i := range out {
		out[i] = w.word()
	}
	return strings.Join(out, " ")
}

// fill stores n new mails, each in one to three of the accounts and
// sometimes in one more that has it already: copies without a Date header
// get the date of their row, so copies differ.
func (w *textWorld) fill(accounts []*store.Account, n int) {
	w.t.Helper()
	for range n {
		w.n++
		address := func(i int) string { return fmt.Sprintf("%s <rcpt%d@example.com>", w.word(), i) }
		m := store.MessageMeta{
			SHA256: fmt.Sprintf("7e%062x", w.n), Size: 100, StoredPath: fmt.Sprintf("p%d", w.n),
			MessageID: fmt.Sprintf("m%d@example.com", w.n), Subject: w.words(w.r.IntN(3)), From: w.word() + fmt.Sprintf(" <sender%d@example.com>", w.r.IntN(5)),
			IndexData: store.IndexData{BodyText: w.words(w.r.IntN(4)), To: address(w.r.IntN(4)), ReferenceIDs: []string{}},
		}
		m.ThreadID = m.MessageID
		if w.r.IntN(2) == 0 {
			m.Cc = address(w.r.IntN(4))
		}
		if w.r.IntN(4) > 0 {
			at := day("2024-03-01T00:00:00Z").AddDate(0, 0, w.r.IntN(200))
			m.SentAt = &at
		}
		if w.r.IntN(3) == 0 && len(w.mails) > 0 {
			parent := w.mails[w.r.IntN(len(w.mails))]
			m.InReplyTo, m.ReferenceIDs, m.ThreadID = parent.MessageID, []string{parent.ThreadID}, parent.ThreadID
		}
		if w.r.IntN(3) == 0 {
			m.HasAttachment, m.AttachmentNames = true, []string{w.word() + ".pdf", "scan.png"}
		}
		w.mails = append(w.mails, m)
		at := w.r.Perm(len(accounts))[:1+w.r.IntN(3)]
		if w.r.IntN(3) == 0 {
			m, at = w.mails[w.r.IntN(len(w.mails))], at[:1]
		}
		for _, i := range at {
			w.save(accounts[i], m)
		}
	}
}

func (w *textWorld) save(a *store.Account, m store.MessageMeta) {
	w.t.Helper()
	w.uid++
	if a.Kind == store.KindSMTP {
		env := store.Envelope{MailFrom: "bounce@example.com", RcptTo: []string{"rcpt1@example.com", strings.ToLower(w.word()) + "-bcc@example.com"}[w.r.IntN(2):], ReceivedAt: day("2024-06-01T00:00:00Z"), HELO: "mx.example.com"}
		_, err := w.st.ReceiveMessage(w.ctx, a.ID, m, env, func() bool { return true })
		w.must(err)
	} else {
		name := []string{"INBOX", "Archive"}[w.r.IntN(2)]
		if w.r.IntN(25) == 0 {
			name = "Rare"
		}
		fo, err := w.st.GetOrCreateFolder(w.ctx, a.ID, name)
		w.must(err)
		if !slices.Contains(w.folders[a.ID], fo.ID) {
			w.folders[a.ID] = append(w.folders[a.ID], fo.ID)
			w.must(w.st.ResetFolder(w.ctx, fo.ID, 1))
		}
		_, err = w.st.SaveBatch(w.ctx, fo.ID, w.uid, []store.MessageMeta{m}, []store.Location{{FolderID: fo.ID, UIDValidity: 1, UID: w.uid}})
		w.must(err)
	}
	if !m.HasAttachment {
		return
	}
	rows, err := w.c.Query(w.ctx, `SELECT store_id FROM messages m WHERE sha256 = $1
		AND NOT EXISTS (SELECT 1 FROM attachment_texts a WHERE a.message_sha256 = m.sha256 AND a.store_id = m.store_id)`, m.SHA256)
	w.must(err)
	stores, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	w.must(err)
	for _, id := range stores {
		k := store.MessageKey{Store: id, SHA256: m.SHA256}
		needed, err := w.st.AttachmentTextNeeded(w.ctx, k)
		w.must(err)
		// The text of a copy can differ, as after an update of the
		// extraction.
		_, err = w.st.SaveAttachmentTexts(w.ctx, k, []store.AttachmentText{{Part: 1, Filename: m.AttachmentNames[0], Status: "ok", Text: w.words(2)}}, needed, 0)
		w.must(err)
	}
}

// settleSome does part of the storage split: some rows with one holder are
// assigned to it, and some rows with several get a copy for one of them.
func (w *textWorld) settleSome() {
	w.t.Helper()
	rows, err := w.st.SplitRows(w.ctx, 0, 1000)
	w.must(err)
	var shared []string
	for _, r := range rows {
		switch {
		case w.r.IntN(2) == 0:
		case r.Holders > 1:
			shared = append(shared, r.Key.SHA256)
		default:
			w.must(w.st.AssignSearchStore(w.ctx, r.Key))
		}
	}
	var own bool
	w.must(w.c.QueryRow(w.ctx, `SELECT account_id IS NOT NULL FROM message_stores s JOIN accounts a ON a.store_id = s.id WHERE a.id = $1`, w.first.ID).Scan(&own))
	if own {
		storetest.SplitToStore(w.t, w.url, w.first.ID, shared...)
	}
}

// scopes are the kinds of reader.
func (w *textWorld) scopes() map[string]store.Scope {
	w.t.Helper()
	all, ann := storetest.Viewer(w.t, w.st, w.reader.ID), storetest.Viewer(w.t, w.st, w.ann.ID)
	from, until, since := day("2024-04-01T00:00:00Z"), day("2024-08-01T00:00:00Z"), day("2024-01-01T00:00:00Z")
	// Little of the newest mail is in this folder: two rounds do not fill a
	// page.
	rare := func(a *store.Account) int64 {
		fo, err := w.st.GetOrCreateFolder(w.ctx, a.ID, "Rare")
		w.must(err)
		return fo.ID
	}
	return map[string]store.Scope{
		"everything":             all,
		"one account":            all.Only(w.first.ID),
		"shared account":         all.Only(w.shared.ID),
		"own journal":            all.Only(w.journal.ID),
		"by address":             ann.Only(w.addressed.ID),
		"address and own":        ann,
		"folders":                all.Restrict(map[int64][]int64{w.first.ID: w.folders[w.first.ID][:1], w.second.ID: w.folders[w.second.ID][:1]}, nil, nil),
		"one in full, one not":   all.Restrict(map[int64][]int64{w.first.ID: nil, w.second.ID: w.folders[w.second.ID][:1]}, nil, nil),
		"period":                 all.Restrict(nil, &from, &until),
		"period and folders":     all.Restrict(map[int64][]int64{w.first.ID: nil, w.shared.ID: w.folders[w.shared.ID][:1]}, &from, nil),
		"rare folders in period": all.Restrict(map[int64][]int64{w.first.ID: {rare(w.first)}, w.second.ID: {rare(w.second)}}, &since, nil),
		"nothing they may open":  all.Restrict(map[int64][]int64{w.first.ID: {}}, nil, nil),
		"journal, all addresses": all.Restrict(map[int64][]int64{w.journal.ID: nil, w.addressed.ID: nil}, nil, nil),
	}
}

// filter is a random filter that has a text or asks for gone mail.
func (w *textWorld) filter() store.SearchFilter {
	var f store.SearchFilter
	part := func() string {
		v := []rune([]string{w.word(), "rcpt1@example.com", "sender2@", "example", "-bcc", "scan.png", "ller <r", "\n"}[w.r.IntN(8)])
		i := w.r.IntN(len(v))
		return string(v[i:min(len(v), i+1+w.r.IntN(7))])
	}
	switch w.r.IntN(8) {
	case 0:
		f.Query = w.word()
	case 1:
		f.Query = `"` + w.words(2) + `"`
	case 2:
		f.Query = w.word() + " -" + w.word()
	case 3:
		f.Query = "-" + w.word()
	case 4:
		f.Query = w.word() + " or " + w.word()
	case 5:
		f.Query = part()
	}
	for _, field := range []*string{&f.From, &f.To, &f.Attachment} {
		if w.r.IntN(4) == 0 {
			*field = part()
		}
	}
	f.Gone = w.r.IntN(6) == 0
	if strings.TrimSpace(f.Query+f.From+f.To+f.Attachment) == "" {
		f.Gone = true
	}
	f.HasAttachment = w.r.IntN(6) == 0
	if w.r.IntN(6) == 0 {
		f.Folder = "INBOX"
	}
	if w.r.IntN(10) == 0 {
		f.Thread = w.mails[w.r.IntN(len(w.mails))].ThreadID
	}
	if w.r.IntN(4) == 0 {
		at := day("2024-03-01T00:00:00Z").AddDate(0, 0, w.r.IntN(200))
		f.After = &at
	}
	if w.r.IntN(4) == 0 {
		at := day("2024-05-01T00:00:00Z").AddDate(0, 0, w.r.IntN(200))
		f.Before = &at
	}
	f.Limit = []int{2, 7, 50}[w.r.IntN(3)]
	return f
}

func showRows(rows []store.MessageSummary) string {
	var b strings.Builder
	for _, r := range rows {
		fmt.Fprintf(&b, "%s %s %q %q thread %s count %d gone %v %q %v\n", r.SHA256[60:], r.SortAt.UTC().Format(time.RFC3339Nano), r.Subject, r.From, r.Thread, r.Count, r.Gone, r.Snippet, r.MatchedAttachment)
	}
	return b.String()
}

// plainList returns up to maxRows reference results from PlainTextSearch
// starting at the beginning of the list. Because searchParams clamps Limit
// to 500, it continues with the cursor only if a fixture ever returns a full
// 500-row chunk before reaching maxRows.
func (w *textWorld) plainList(f store.SearchFilter, threads bool, maxRows int) []store.MessageSummary {
	w.t.Helper()
	f.CursorAt, f.CursorSHA = nil, ""
	all := []store.MessageSummary{}
	for len(all) < maxRows {
		f.Limit = min(maxRows-len(all), 500)
		chunk, err := w.st.PlainTextSearch(w.ctx, f, threads)
		w.must(err)
		all = append(all, chunk...)
		if len(chunk) < f.Limit {
			break
		}
		last := chunk[len(chunk)-1]
		f.CursorAt, f.CursorSHA = &last.SortAt, last.SHA256
	}
	return all
}

// eachTextWorld runs fn on an archive whose accounts have stores of their
// own, on one whose group shares a store, and on both after an upgrade in
// the middle of the storage split.
func eachTextWorld(t *testing.T, fn func(t *testing.T, w *textWorld)) {
	for i, c := range []struct {
		name                  string
		deduplicate, upgraded bool
	}{{"own stores", false, false}, {"shared store", true, false}, {"upgraded", false, true}, {"upgraded, shared store", true, true}} {
		t.Run(c.name, func(t *testing.T) { fn(t, newTextWorld(t, uint64(i+1), c.deduplicate, c.upgraded)) }) //nolint:gosec // small
	}
}

// TestTextSearchEqual: random filters give the lists, conversations and
// counts, page after page, that the filters give over every row of the
// archive, for every kind of reader, also when accounts read in part are
// over the limit and go through the indexes.
//
// Counter-proofs, each fails: maxCandidates as an end of the search instead
// of a page size; keep a duplicate candidate of the page; the attachment or
// the envelope arm of TextCandidates only for the store of the found text
// or location; row stores without those of the envelope accounts; the
// prefixes without store_holdings.search_store.
func TestTextSearchEqual(t *testing.T) {
	eachTextWorld(t, func(t *testing.T, w *textWorld) {
		scopes := w.scopes()
		names := make([]string, 0, len(scopes))
		for name := range scopes {
			names = append(names, name)
		}
		slices.Sort(names)
		compared, found := 0, map[string]int{}
		defer store.SetMaxAddressMatches(20000)()
		for i := range 400 {
			store.SetMaxAddressMatches([]int{20000, 4}[i%2])
			name, f := names[w.r.IntN(len(names))], w.filter()
			f.Scope = scopes[name]
			for _, threads := range []bool{false, true} {
				list := w.st.SearchMessages
				if threads {
					list = w.st.SearchThreads
				}
				const maxPages = 4
				all := w.plainList(f, threads, maxPages*f.Limit)
				f.CursorAt, f.CursorSHA = nil, ""
				for page := range maxPages {
					got, err := list(w.ctx, f)
					w.must(err)
					offset := page * f.Limit
					want := []store.MessageSummary{}
					if offset < len(all) {
						want = all[offset:min(offset+f.Limit, len(all))]
					}
					compared++
					found[name] += len(want)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("filter %d, %s, threads %v: %+v\nfound\n%s\nwant\n%s", i, name, threads, f, showRows(got), showRows(want))
					}
					if len(want) < f.Limit {
						break
					}
					last := want[len(want)-1]
					f.CursorAt, f.CursorSHA = &last.SortAt, last.SHA256
				}
			}
		}
		t.Logf("%d pages compared; rows: %v", compared, found)
		for _, name := range names {
			if found[name] == 0 && name != "nothing they may open" {
				t.Errorf("no filter found anything for %q", name)
			}
		}
	})
}

// TestListEqual: the lists of messages and of conversations without a text
// give, for random filters and every kind of scope, page by page what the page
// statement gives on every row.
//
// Counter-proofs, each fails: no store in the cursor of ScopeNewest; the
// stores of the scope instead of the prefixes; leave out the messages of the
// accounts read in part; stop after the first round; after byFolder leave
// out the messages of the small folders, or do not look for the others; in
// byPeriod leave out the newest message.
func TestListEqual(t *testing.T) {
	eachTextWorld(t, func(t *testing.T, w *textWorld) {
		scopes := w.scopes()
		names := slices.Sorted(maps.Keys(scopes))
		found := map[string]int{}
		defer store.SetMaxAddressMatches(20000)()
		for i := range 400 {
			store.SetMaxAddressMatches([]int{20000, 4}[i%2])
			name, f := names[i%len(names)], w.filter()
			f.Query, f.From, f.To, f.Attachment, f.Gone, f.Scope = "", "", "", "", false, scopes[name]
			f.Limit = []int{1, 3, 50}[w.r.IntN(3)]
			if w.r.IntN(3) == 0 {
				f.Folder = []string{"Rare", "Archive", "Nowhere"}[w.r.IntN(3)]
			}
			for _, threads := range []bool{false, true} {
				list := w.st.SearchMessages
				if threads {
					list = w.st.SearchThreads
				}
				const maxPages = 60
				all := w.plainList(f, threads, maxPages*f.Limit)
				f.CursorAt, f.CursorSHA = nil, ""
				for page := range maxPages {
					got, err := list(w.ctx, f)
					w.must(err)
					offset := page * f.Limit
					want := []store.MessageSummary{}
					if offset < len(all) {
						want = all[offset:min(offset+f.Limit, len(all))]
					}
					found[name] += len(want)
					found["folder "+f.Folder] += len(want)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("filter %d, %s, threads %v: %+v\nfound\n%s\nwant\n%s", i, name, threads, f, showRows(got), showRows(want))
					}
					if len(want) < f.Limit {
						break
					}
					last := want[len(want)-1]
					f.CursorAt, f.CursorSHA = &last.SortAt, last.SHA256
				}
			}
		}
		t.Logf("rows: %v", found)
		for _, name := range append(names, "folder Rare", "folder Archive") {
			if found[name] == 0 && name != "nothing they may open" {
				t.Errorf("nothing found for %q", name)
			}
		}
	})
}

// TestLongTextSearch: a filter longer than what the queries over the search
// keys ask for finds what it finds over every row of the archive, on
// plaintext and on sealed rows, and these queries stay small: they do not
// grow with the length of the text, and a list of alternatives becomes
// more of them, not larger ones.
//
// Counter-proofs, each fails: no limit on the words of an alternative
// (firstLexemes returns n), no limit on the runs of a value (keyRuns), one
// query for all alternatives (treeArms, anyKeys); a limit that finds too
// little: the first alternatives only, or a word that is in no row in the
// place of those left out.
func TestLongTextSearch(t *testing.T) {
	w := newTextWorld(t, 5, false, false)
	// words are n words that no other mail has.
	words := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("%s%04dq", prefix, i)
		}
		return out
	}
	join := func(words []string) string { return strings.Join(words, " ") }
	long := words("long", 100)
	reversed := slices.Clone(long)
	slices.Reverse(reversed)
	value := strings.Repeat("abcdefghij", 40)
	for i, m := range []store.MessageMeta{
		{Subject: "all words", IndexData: store.IndexData{BodyText: join(long)}},
		{Subject: "another order", IndexData: store.IndexData{BodyText: join(reversed)}},
		{Subject: "the first words only", IndexData: store.IndexData{BodyText: join(long[:99])}},
		{Subject: "one more word", IndexData: store.IndexData{BodyText: join(long) + " extra"}},
		{Subject: "value " + value + " end", From: value + "end <s@example.com>", IndexData: store.IndexData{To: value + "end <r@example.com>"}},
		{Subject: "value " + value + " other", From: value + "other <s@example.com>", IndexData: store.IndexData{To: value + "other <r@example.com>"}},
	} {
		for j, a := range []*store.Account{w.first, w.sealed} {
			m := m
			m.SHA256, m.Size, m.StoredPath = fmt.Sprintf("7f%062x", 10*i+j), 1, fmt.Sprintf("long%d-%d", i, j)
			m.MessageID, m.ReferenceIDs = m.StoredPath+"@example.com", []string{}
			m.ThreadID = m.MessageID
			w.save(a, m)
		}
	}
	scope := w.scopes()["everything"]
	const every = 1000 // most of the mail
	size := func(f store.SearchFilter) (queries, keys, largest int) {
		t.Helper()
		qs, err := w.st.SearchKeyQueries(w.ctx, f)
		w.must(err)
		for _, q := range qs {
			n := strings.Count(strings.ReplaceAll(q, "''", ""), "'") / 2
			keys, largest = keys+n, max(largest, n)
		}
		return len(qs), keys, largest
	}
	absent := words("absent", 2000)
	negated := make([]string, 90)
	for i := range negated {
		negated[i] = "-" + absent[i]
	}
	for _, c := range []struct {
		name string
		f    store.SearchFilter
		want int
		// longer is the same filter with much more text; list: it has more
		// alternatives.
		longer store.SearchFilter
		list   bool
	}{
		{"words", store.SearchFilter{Query: join(long)}, 6, store.SearchFilter{Query: join(absent)}, false},
		{"words, one negated", store.SearchFilter{Query: join(long) + " -extra"}, 4, store.SearchFilter{Query: join(absent) + " -extra"}, false},
		{"negated words, then one", store.SearchFilter{Query: join(negated) + " extra"}, 2, store.SearchFilter{}, false},
		{"phrase", store.SearchFilter{Query: `"` + join(long) + `"`}, 5, store.SearchFilter{Query: `"` + join(absent) + `"`}, false},
		{"alternatives", store.SearchFilter{Query: strings.Join(absent[:700], " or ") + " or extra"}, 2, store.SearchFilter{Query: strings.Join(absent, " or ")}, true},
		{"negated alternatives", store.SearchFilter{Query: "-" + strings.Join(absent[:700], " or -")}, every, store.SearchFilter{Query: "-" + strings.Join(absent, " or -")}, true},
		{"long alternatives", store.SearchFilter{Query: join(absent[:100]) + " or " + join(long) + " or " + join(absent[100:300])}, 6, store.SearchFilter{}, false},
		// A part of the subject and of no word: the substring match alone.
		{"value in the subject", store.SearchFilter{Query: value[5:] + " en"}, 1, store.SearchFilter{Query: strings.Repeat(value, 500)}, false},
		// On sealed rows the beginning of a word decides, which both mails share.
		{"sender", store.SearchFilter{From: value + "end"}, 3, store.SearchFilter{From: strings.Repeat(value, 500)}, false},
		{"recipient", store.SearchFilter{To: value + "end"}, 3, store.SearchFilter{To: strings.Repeat(value, 500)}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := *w
			w.t = t
			c.f.Scope, c.longer.Scope = scope, scope
			c.f.Limit, c.longer.Limit = every, every
			for _, f := range []store.SearchFilter{c.f, c.longer} {
				if f.Query+f.From+f.To == "" {
					continue
				}
				for _, threads := range []bool{false, true} {
					list := w.st.SearchMessages
					if threads {
						list = w.st.SearchThreads
					}
					got, err := list(w.ctx, f)
					w.must(err)
					want, err := w.st.PlainTextSearch(w.ctx, f, threads)
					w.must(err)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("threads %v, found\n%s\nwant\n%s", threads, showRows(got), showRows(want))
					}
					if f.Query == c.f.Query && f.From == c.f.From && f.To == c.f.To {
						if ok := len(got) == c.want || c.want == every && len(got) > 50; !ok {
							t.Errorf("threads %v: %d rows, want %d\n%s", threads, len(got), c.want, showRows(got))
						}
					}
				}
			}
			queries, keys, largest := size(c.f)
			// The key of the rows without keys comes on top.
			if largest > store.MaxQueryKeys+1 {
				t.Errorf("a query with %d keys", largest)
			}
			if c.longer.Query+c.longer.From+c.longer.To == "" {
				return
			}
			moreQueries, moreKeys, largest := size(c.longer)
			t.Logf("%d queries with %d keys; longer: %d with %d, at most %d", queries, keys, moreQueries, moreKeys, largest)
			if largest > store.MaxQueryKeys+1 {
				t.Errorf("longer: a query with %d keys", largest)
			}
			if !c.list && (moreQueries > queries || moreKeys > keys) {
				t.Errorf("longer: %d queries with %d keys, before %d with %d", moreQueries, moreKeys, queries, keys)
			}
			// 700 to 2000 alternatives.
			if c.list && moreKeys > 4*keys {
				t.Errorf("longer: %d keys, before %d", moreKeys, keys)
			}
		})
	}
}
