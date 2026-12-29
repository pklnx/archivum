package store_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// The previews of a search (preview.go). No test here gives a database a
// query that costs more than milliseconds with the search's own query, so
// that a counter-proof is harmless: a word occurs at most 4 or 5 times, and
// more only in the tests without a database.

// querySize is what a preview query costs, counted from its text.
type querySize struct {
	lists    int // each needs a word of the text
	smallest int // terms of the smallest alternative
	words    int
	phrases  int // words in phrases
	copies   map[string]int
}

var tsqueryToken = regexp.MustCompile(`'(?:[^'\\]|''|\\.)*'|<(?:-|\d+)>|[&|()]`)

// sizeOf counts a tsquery without negations: as ts_headline, it turns the
// query into lists, where an AND adds those of its sides and an OR
// multiplies them.
func sizeOf(t *testing.T, query string) querySize {
	t.Helper()
	s := querySize{smallest: 1, copies: map[string]int{}}
	tokens := tsqueryToken.FindAllString(query, -1)
	if strings.Join(tokens, "") != strings.ReplaceAll(query, " ", "") {
		t.Fatalf("not a preview query: %q", query)
	}
	i, inPhrase := 0, 0
	at := func(op byte) bool { return i < len(tokens) && tokens[i][0] == op }
	var or func() int // each returns the lists of what it read
	atom := func() int {
		lists := 1
		if at('(') {
			i++
			lists = or()
		} else {
			s.words++
			s.copies[tokens[i]]++
		}
		i++
		return lists
	}
	term := func() int {
		start := s.words
		lists := atom()
		if !at('<') {
			return lists
		}
		for inPhrase++; at('<'); {
			i++
			atom()
		}
		if inPhrase--; inPhrase == 0 {
			s.phrases += s.words - start
		}
		return 1
	}
	and := func() int {
		lists := term()
		for at('&') {
			i++
			lists += term()
		}
		return lists
	}
	or = func() int {
		n := and()
		lists, least, alone := n, n, true
		for at('|') {
			i++
			n = and()
			lists, least, alone = lists*n, min(least, n), false
		}
		if !alone {
			s.smallest = max(s.smallest, least)
		}
		return lists
	}
	if len(tokens) > 0 {
		s.lists = or()
	}
	return s
}

func checkSize(t *testing.T, name, query string) {
	t.Helper()
	s := sizeOf(t, query)
	if s.lists > 64 || s.lists > 32*s.smallest || s.words > 96 || s.phrases > 24 {
		t.Errorf("%s: %d lists, smallest alternative %d, %d words, %d in phrases: %.200q", name, s.lists, s.smallest, s.words, s.phrases, query)
	}
	for w, n := range s.copies {
		if n > 12 {
			t.Errorf("%s: %s occurs %d times: %.200q", name, w, n, query)
		}
	}
}

func preview(t *testing.T, simple, german, english string) string {
	t.Helper()
	q, err := store.PreviewQueryForTest(simple, german, english)
	if err != nil {
		t.Fatalf("%v: %.200q", err, simple)
	}
	return q
}

func times(s, sep string, n int) string {
	return strings.TrimSuffix(strings.Repeat(s+sep, n), sep)
}

// TestPreviewQueryLimits: what previewQuery makes of a search text, and that
// it stays within the limits whatever that is.
//
// Counter-proofs, each applied and run: remove one of the five limits (each
// fails here); count for the occurrences only the words outside phrases ("a
// phrase of five equal words", "with phrases"); do not merge alternatives of
// equal terms ("a word"); keep the negated terms ("negations").
func TestPreviewQueryLimits(t *testing.T) {
	phrase := func(n int) string { return times("'x'", " <-> ", n) }
	numbered := func(prefix string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("'%s%d'", prefix, i)
		}
		return out
	}
	any32 := strings.Join(numbered("w", 32), " | ")
	for _, c := range []struct {
		name                    string
		simple, german, english string // german and english "" for the same as simple
		want                    string
	}{
		{"nothing", "", "", "", ""},
		{"a word", `'x'`, "", "", `('x' | 'x' | 'x')`},
		{"three forms", `'rechnungen'`, `'rechnung'`, `'rechnungen'`, `(('rechnungen' | 'rechnungen') | 'rechnung')`},
		{"common words", `'der' & 'x'`, `'x'`, `'der' & 'x'`, `('x' | 'x') & ('x' | ('der' | 'der'))`},
		{"negations", `'a' & !'b' & !( 'c' <-> 'd' ) | !'e'`, "", "", `('a' | 'a' | 'a')`},
		{"only negations", `!'a' | !( 'b' <-> 'c' )`, "", "", ""},
		{"distances", `'a' <2> 'b' <-> 'c'`, `'a' <3> 'b'`, `'a' <-> ( 'b' <2> 'c' )`, `('a' <2> 'b' <-> 'c' | 'a' <3> 'b' | 'a' <-> ('b' <2> 'c'))`},
		{"quotes", `'o''b\\c'`, "", "", `('o''b\\c' | 'o''b\\c' | 'o''b\\c')`},
		{"4 times", times(`'x'`, " & ", 4), "", "", "(" + times(`'x'`, " | ", 12) + ")"},
		{"5 times", times(`'x'`, " & ", 5), "", "", "(" + times(`'x'`, " | ", 5) + ")"},
		{"12 times", times(`'x'`, " & ", 12), "", "", "(" + times(`'x'`, " | ", 12) + ")"},
		{"13 times", times(`'x'`, " & ", 13), "", "", `'x'`},
		{"32 times", times(`'x'`, " & ", 32), "", "", `'x'`},
		{"a phrase of four equal words", phrase(4), "", "", "(" + times(phrase(4), " | ", 3) + ")"},
		{"a phrase of five equal words", phrase(5), "", "", phrase(5)},
		{"with phrases", `'x' & 'x' & 'x' & 'x' <-> 'x'`, "", "", `('x' | 'x' | 'x') & 'x' <-> 'x'`},
		{"64 lists", strings.Join(numbered("w", 8), " & ") + " | " + strings.Join(numbered("v", 8), " & "), "", "",
			"((" + times3(numbered("w", 8), " & ") + ") | (" + times3(numbered("v", 8), " & ") + "))"},
		{"32 words", strings.Join(numbered("w", 32), " & "), "", "", times3(numbered("w", 32), " & ")},
		{"33 words", strings.Join(numbered("w", 33), " & "), "", "", any32},
		{"96 alternatives", strings.Join(numbered("w", 96), " | "), "", "", "(" + strings.Join(numbered("w", 96), " | ") + ")"},
		{"97 alternatives", strings.Join(numbered("w", 97), " | "), "", "", any32},
		{"a phrase of 24 words", strings.Join(numbered("w", 24), " <-> "), "", "", strings.Join(numbered("w", 24), " <-> ")},
		{"a phrase of 25 words", strings.Join(numbered("w", 25), " <-> "), "", "", strings.Join(numbered("w", 25), " | ")},
	} {
		if c.german == "" && c.english == "" {
			c.german, c.english = c.simple, c.simple
		}
		got := preview(t, c.simple, c.german, c.english)
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
		checkSize(t, c.name, got)
	}
	for _, bad := range []string{`'a':*`, `'a' &`} {
		if q, err := store.PreviewQueryForTest("", bad, ""); err == nil {
			t.Errorf("%q gives %q", bad, q)
		}
	}

	r := rand.New(rand.NewPCG(3, 9))
	reduced := 0
	for i := range 20_000 {
		simple, german, english := randomQuery(r, 1000)
		got := preview(t, simple, german, english)
		checkSize(t, "random "+strconv.Itoa(i), got)
		if strings.ContainsAny(got, "&(") {
			reduced++
		}
		if t.Failed() {
			t.Fatalf("random %d: %.300q", i, simple)
		}
	}
	if reduced < 2_000 {
		t.Errorf("only %d random queries were not a plain list of words", reduced)
	}
}

// times3 joins the words, each three times as one list.
func times3(words []string, sep string) string {
	out := make([]string, len(words))
	for i, w := range words {
		out[i] = "(" + times(w, " | ", 3) + ")"
	}
	return strings.Join(out, sep)
}

// randomQuery writes a random search text of at most limit characters as
// the three configurations would parse it: few or many different words, some
// with another form in german or english, some left out there, phrases,
// negations and alternatives.
func randomQuery(r *rand.Rand, limit int) (simple, german, english string) {
	different, long := 1+r.IntN(1+r.IntN(40)), 1+r.IntN(1+r.IntN(limit/2))
	pOr, pPhrase, pNot := r.Float64()/2, r.Float64()/3, r.Float64()/4
	var out [3]strings.Builder
	var open [3]bool // the alternative has a term
	size := 0
	for size < long {
		if size > 0 && r.Float64() < pOr {
			for k := range out {
				if open[k] {
					out[k].WriteString(" | ")
				}
				open[k] = false
			}
		}
		n := 1
		if r.Float64() < pPhrase {
			n = 2 + r.IntN(5)
		}
		not := r.Float64() < pNot
		words := make([]int, n)
		for i := range words {
			words[i] = r.IntN(different)
		}
		size += 2 * n
		for k := range out {
			if k > 0 && n == 1 && words[0]%7 == 3 {
				continue // a stop word there
			}
			if open[k] {
				out[k].WriteString(" & ")
			}
			open[k] = true
			parts := make([]string, n)
			for i, w := range words {
				parts[i] = fmt.Sprintf("'w%d'", w)
				if w%(k+3) == 1 {
					parts[i] = fmt.Sprintf("'w%d%c'", w, 'a'+k)
				}
			}
			term := strings.Join(parts, " <-> ")
			if not {
				term = "!( " + term + " )"
			}
			out[k].WriteString(term)
		}
	}
	for k := range out {
		s := strings.TrimSuffix(out[k].String(), " | ")
		switch k {
		case 0:
			simple = s
		case 1:
			german = s
		case 2:
			english = s
		}
	}
	return simple, german, english
}

// configurations returns the search text as SearchText parses it.
func configurations(t *testing.T, c *pgx.Conn, q string) (simple, german, english string) {
	t.Helper()
	if err := c.QueryRow(context.Background(), `SELECT websearch_to_tsquery('simple', $1)::text, websearch_to_tsquery('german', $1)::text,
		websearch_to_tsquery('english', $1)::text`, q).Scan(&simple, &german, &english); err != nil {
		t.Fatalf("%q: %v", q, err)
	}
	return simple, german, english
}

// previewText is a text of the words of real mail, under 2 kB.
const previewText = `Sehr geehrte Frau Müller, vielen Dank für Ihre Anfrage vom Montag. Das Angebot für die neue Heizung liegt bei,
die alten Rechnungen finden Sie im Anhang. Bitte prüfen Sie die Rechnung und den Vertrag bis Ende der Woche. Größere Änderungen
am Gebäude müssen wir mit der Behörde klären; die Behörden antworten meist in zwei Wochen. Wegen des Termins rufen Sie bitte an
oder schreiben an service@heizung.example, Kopie an anna.schmidt@example.com. The big dog sleeps in the old house while the dogs of
the neighbours are running and barking. Please check the invoice and the running costs before you sign the contracts. Die Kosten der
Wartung stehen im Vertrag auf Seite drei. Eine Wartung im Jahr reicht aus, eine zweite Wartung kostet extra. Der Zähler im Keller
zeigt 4711 Einheiten, der Zähler im Haus nur 815. Unsere Preisliste steht unter https://heizung.example/preise/liste?jahr=2026 im
Netz. Mit freundlichen Grüßen, Jörg Weiß, Kunden-Service. PS: Das Büro ist am Freitag geschlossen, am Montag sind wir wieder da.
Anbei die Mahnung vom März: Betrag offen, Zahlung bis zum fünfzehnten. Old invoices are archived for ten years.`

// previewWords are the words of random searches: of the text in the form it
// has them and in others.
var previewWords = strings.Fields(`Rechnung Rechnungen rechnung Vertrag Verträge Vertrags Angebot Angebote Behörde Behörden Woche Wochen Heizung
	Wartung Kosten Zähler Montag bitte die der und im the of dog dogs running run invoice invoices contract contracts costs house old big
	Müller Grüßen Weiß Büro Änderungen Größere 4711 service@heizung.example anna.schmidt@example.com heizung.example Kunden-Service Mahnung März
	Zahlung zahlen archived archive years year sleeps neighbours Seite Keller Einheiten Preisliste Anhang prüfen`)

// TestPreviewSame: the preview query gives exactly the preview of the
// search's own query, the OR of the three configurations, for searches of up
// to four words; so it does for a search with a negated word that is not in
// the text. If that word is there in another form, the search's own query
// marks it and the preview query does not.
//
// Counter-proofs, each applied and run: write each term once instead of as
// often as it occurs; put the other alternatives' words into the list of a
// common term instead of one of their own; write every distance as <->; keep
// the negated terms (the last case fails).
func TestPreviewSame(t *testing.T) {
	_, url := storetest.NewWithURL(t)
	c := connect(t, url)
	const options = `'MaxFragments=1, MaxWords=30, MinWords=12, StartSel=<<, StopSel=>>'`
	both := func(text, q string) (own, reduced string) {
		t.Helper()
		p := preview3(t, c, q)
		if err := c.QueryRow(context.Background(), `SELECT ts_headline('german', $1, websearch_to_tsquery('simple', $2) || websearch_to_tsquery('german', $2) ||
			websearch_to_tsquery('english', $2), `+options+`), ts_headline('german', $1, $3::text::tsquery, `+options+`)`, text, q, p).Scan(&own, &reduced); err != nil {
			t.Fatalf("%q: %v", q, err)
		}
		return own, reduced
	}
	marked, differ := 0, 0
	check := func(q string) {
		t.Helper()
		own, reduced := both(previewText, q)
		if strings.Contains(own, "<<") {
			marked++
		}
		if own != reduced {
			if differ++; differ <= 5 {
				t.Errorf("%q:\n own %q\nhere %q", q, own, reduced)
			}
		}
	}
	for _, q := range []string{
		"Rechnung", "Rechnungen", "Behörde Heizung", "die Rechnung", "der Vertrag im Haus", "Rechnung Rechnung", "Wartung Wartung Wartung",
		"Rechnung or invoice", "Rechnung or invoice or Mahnung Zahlung", "running costs", `"running costs"`, `"big dog" sleeps`,
		`"dogs of the neighbours"`, `"Rechnung und den Vertrag"`, `"Angebot für die neue Heizung"`, "service@heizung.example", "anna.schmidt@example.com",
		"Kunden-Service", "https://heizung.example/preise/liste?jahr=2026", "Müller Weiß Büro", "4711 Einheiten", "the", "der die das",
		"Rechnung -Lieferschein", "-Lieferschein", `Vertrag -"blaues Auto"`, "Mahnung or Zahlung -Fahrrad", "nichtda", "Rechnung nichtda",
	} {
		check(q)
	}
	r := rand.New(rand.NewPCG(11, 4))
	word := func() string { return previewWords[r.IntN(len(previewWords))] }
	text := strings.Fields(previewText)
	for range 600 {
		var parts []string
		for n := 1 + r.IntN(4); n > 0; {
			k := 1
			switch x := r.IntN(10); {
			case x < 2 && n > 1: // a phrase of the text
				k = 2 + r.IntN(n-1)
				at := r.IntN(len(text) - k)
				parts = append(parts, `"`+strings.Join(text[at:at+k], " ")+`"`)
			case x < 3:
				parts = append(parts, "-"+[]string{"Lieferschein", "Fahrrad", "umbrella"}[r.IntN(3)])
			default:
				parts = append(parts, word())
			}
			if n -= k; n > 0 && r.IntN(4) == 0 {
				parts = append(parts, "or")
			}
		}
		check(strings.Join(parts, " "))
	}
	if marked < 300 {
		t.Errorf("only %d previews have a mark", marked)
	}

	own, reduced := both("Bitte senden Sie den Vertrag an uns zurück. Der Vertrag liegt bei.", "Bitte -Vertrags")
	if !strings.Contains(own, "<<Vertrag>>") || strings.Contains(reduced, "<<Vertrag>>") || !strings.Contains(reduced, "<<Bitte>>") {
		t.Errorf("an excluded word that is there in another form:\n own %q\nhere %q", own, reduced)
	}
}

// preview3 is the preview query of a search text.
func preview3(t *testing.T, c *pgx.Conn, q string) string {
	t.Helper()
	simple, german, english := configurations(t, c, q)
	return preview(t, simple, german, english)
}

// TestSearchPreview: every statement that makes previews gets the preview
// query of the search and nothing else: for stored texts, for attachments
// and for sealed texts, in both lists, also when the search went through the
// messages of an account read in part and not through the keys. A word is
// typed four times: harmless with the search's own query as well.
//
// Counter-proofs, each applied and run: pass the search text to one of the
// three statements (each fails); pass the page statement's empty preview on
// (drop the call of textSnippets).
func TestSearchPreview(t *testing.T) {
	f := newSealedFixture(t)
	var mu sync.Mutex
	got := map[string][]string{} // the preview queries, by statement
	statement := regexp.MustCompile(`-- name: (TextSnippets|AttachmentSnippets|Headlines) `)
	traced, err := store.Open(f.ctx, f.url, store.WithQueryStartArgsHook(func(sql string, args []any) {
		if m := statement.FindStringSubmatch(sql); m != nil {
			mu.Lock()
			defer mu.Unlock()
			got[m[1]] = append(got[m[1]], fmt.Sprint(args[1])) // after the time
		}
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(traced.Close)
	traced.SetContentKeys(f.keys)
	var inbox int64
	if err := f.c.QueryRow(f.ctx, `SELECT id FROM folders WHERE account_id = $1`, f.plain.ID).Scan(&inbox); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, word string
		scope      store.Scope
		want       []string
	}{
		{"stored", "Zahlungsziel", f.scope(t, f.plain), []string{"TextSnippets"}},
		{"sealed", "Zahlungsziel", f.scope(t, f.enc), []string{"Headlines"}},
		{"attachment", "Zahlungserinnerung", f.scope(t, f.plain), []string{"AttachmentSnippets"}},
		{"sealed attachment", "Zahlungserinnerung", f.scope(t, f.enc), []string{"AttachmentSnippets", "Headlines"}},
		{"read in part", "Zahlungsziel", f.scope(t, f.plain).Restrict(map[int64][]int64{f.plain.ID: {inbox}}, nil, nil), []string{"TextSnippets"}},
	} {
		q := times(c.word, " ", 4)
		want := preview3(t, f.c, q)
		for _, search := range []func(context.Context, store.SearchFilter) ([]store.MessageSummary, error){traced.SearchMessages, traced.SearchThreads} {
			clear(got)
			rows, err := search(f.ctx, store.SearchFilter{Scope: c.scope, Query: q, Limit: 50})
			if err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
			if len(rows) != 1 || !strings.Contains(rows[0].Snippet, store.HighlightStart+c.word+store.HighlightEnd) {
				t.Errorf("%s: %+v", c.name, rows)
			}
			for _, name := range []string{"TextSnippets", "AttachmentSnippets", "Headlines"} {
				var expect []string
				if slices.Contains(c.want, name) {
					expect = []string{want}
				}
				if !slices.Equal(got[name], expect) {
					t.Errorf("%s: %s got %q, want %q", c.name, name, got[name], expect)
				}
			}
		}
	}
}

// TestSearchPreviewLong: a search whose preview query is only its German
// part (a word five times) or only its first words (97 alternatives) lists
// the same messages as a short one and marks a word.
//
// Counter-proof, applied and run: return nothing as the last resort (no word
// is marked).
func TestSearchPreviewLong(t *testing.T) {
	f := newSealedFixture(t)
	many := []string{"Zahlungsziel"}
	for i := range 96 {
		many = append(many, "w"+strconv.Itoa(i))
	}
	for _, a := range []*store.Account{f.plain, f.enc} {
		for _, q := range []string{times("Zahlungsziel", " ", 5), strings.Join(many, " or ")} {
			rows, err := f.st.SearchMessages(f.ctx, store.SearchFilter{Scope: f.scope(t, a), Query: q, Limit: 50})
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].SHA256 != searchSHA(1) || !strings.Contains(rows[0].Snippet, store.HighlightStart+"Zahlungsziel"+store.HighlightEnd) {
				t.Errorf("%s, %.60q: %+v", a.Name, q, rows)
			}
		}
	}
}

// TestPreviewTextGuard: each of the three statements puts a blank after
// every 510 printable ASCII characters without one and into "<!--", and
// changes nothing else. The texts are written to the database directly: a
// save has prepared them since 1.16.1 (mime.IndexText).
//
// Counter-proof, applied and run: take the guard out of one statement (each
// of the three fails).
func TestPreviewTextGuard(t *testing.T) {
	f := newSealedFixture(t)
	a510, a90, kanji := strings.Repeat("a", 510), strings.Repeat("a", 90), strings.Repeat("漢", 600)
	const word = "Zahlungsziel"
	marked := store.HighlightStart + word + store.HighlightEnd
	for _, c := range []struct{ name, text, want string }{
		{"600 characters", word + " " + a510 + a90 + " Ende", marked + " " + a510 + " " + a90 + " Ende"},
		{"510 characters", word + " " + a510 + " Ende", marked + " " + a510 + " Ende"},
		{"no blanks in Japanese", word + " " + kanji + " Ende", marked + " " + kanji + " Ende"},
		{"start of a comment", word + " eins <!-- zwei Ende", marked + " eins <! -- zwei Ende"},
	} {
		search := func(statement string) {
			t.Helper()
			rows, err := f.st.SearchMessages(f.ctx, store.SearchFilter{Scope: f.scope(t, f.plain), Query: word, Limit: 50})
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || (rows[0].MatchedAttachment != nil) != (statement == "AttachmentSnippets") || rows[0].Snippet != c.want {
				t.Errorf("%s, %s: %+v", statement, c.name, rows)
			}
		}
		write := func(body, attachment string) {
			t.Helper()
			for sql, text := range map[string]string{
				`UPDATE messages SET body_text = $1 WHERE sha256 = $2 AND crypt_version = 0`:                 body,
				`UPDATE attachment_texts SET body_text = $1 WHERE message_sha256 = $2 AND crypt_version = 0`: attachment,
			} {
				if tag, err := f.c.Exec(f.ctx, sql, text, searchSHA(1)); err != nil || tag.RowsAffected() == 0 {
					t.Fatalf("%s: %v %v", sql, tag, err)
				}
			}
		}
		write(c.text, "Anbei")
		search("TextSnippets")
		write("Anbei", c.text)
		search("AttachmentSnippets")
		got, err := f.st.HeadlinesForTest(f.ctx, preview3(t, f.c, word), []string{c.text})
		if err != nil || len(got) != 1 || got[0] != c.want {
			t.Errorf("Headlines, %s: %q %v", c.name, got, err)
		}
	}
}

// TestPreviewBudget: without time for previews a search lists the same
// messages in the same order, and each shows the first 240 characters of its
// text, also of an attachment and of sealed ones.
//
// Counter-proof, applied and run: swap the branches of the CASE in one of
// the three statements (each fails).
func TestPreviewBudget(t *testing.T) {
	f := newSealedFixture(t)
	row := func(m store.MessageSummary) string {
		name := ""
		if m.MatchedAttachment != nil {
			name = m.MatchedAttachment.Filename
		}
		return fmt.Sprint(m.SHA256, m.Subject, m.Count, name)
	}
	for _, c := range []struct {
		word string
		a    *store.Account
		text string // the attachment's; "" for the body
	}{
		{"Angebot or Rechnung or Urlaubsantrag", f.plain, ""}, {"Angebot or Rechnung or Urlaubsantrag", f.enc, ""},
		{"Zahlungserinnerung", f.plain, "Betrag zweiundvierzig Euro, Zahlungserinnerung folgt."},
		{"Zahlungserinnerung", f.enc, "Betrag zweiundvierzig Euro, Zahlungserinnerung folgt."},
	} {
		for name, search := range map[string]func(context.Context, store.SearchFilter) ([]store.MessageSummary, error){
			"messages": f.st.SearchMessages, "threads": f.st.SearchThreads,
		} {
			list := func() []store.MessageSummary {
				t.Helper()
				rows, err := search(f.ctx, store.SearchFilter{Scope: f.scope(t, c.a), Query: c.word, Limit: 50})
				if err != nil {
					t.Fatal(err)
				}
				return rows
			}
			with := list()
			restore := store.SetPreviewBudget(0)
			without := list()
			restore()
			if len(with) == 0 || len(with) != len(without) {
				t.Fatalf("%s, %s in %s: %d rows, %d without time", c.word, name, c.a.Name, len(with), len(without))
			}
			for i := range with {
				want := c.text
				if want == "" {
					m, _ := searchMail(numbers(t, []string{with[i].SHA256})[0])
					want = m.BodyText
				}
				if !strings.ContainsAny(with[i].Snippet, store.HighlightStart) && c.text != "" {
					t.Errorf("%s in %s: %q has no mark", c.word, c.a.Name, with[i].Snippet)
				}
				if without[i].Snippet != want {
					t.Errorf("%s in %s without time: %q, want %q", c.word, c.a.Name, without[i].Snippet, want)
				}
				if row(with[i]) != row(without[i]) {
					t.Errorf("%s in %s: %s, without time %s", c.word, c.a.Name, row(with[i]), row(without[i]))
				}
			}
		}
	}
	defer store.SetPreviewBudget(0)()
	long := strings.Repeat("Größe ", 60)
	got, err := f.st.HeadlinesForTest(f.ctx, `'größe'`, []string{long})
	if err != nil || len(got) != 1 || got[0] != long[:len(strings.Repeat("Größe ", 40))] {
		t.Errorf("a long text without time: %q %v", got, err)
	}
}
