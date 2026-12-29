package store_test

import (
	"cmp"
	"context"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/mime/mimetest"
	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// TestSearchKeysCoverILike: whatever ILIKE '%value%' finds in a field, the
// query over its search keys finds too, for random texts and values with
// letters whose cases are special and with the characters that LIKE, a
// tsquery and a lexeme treat specially.
//
// Counter-proof, fails: upper instead of lower in message_search_keys (and
// in SearchText).
func TestSearchKeysCoverILike(t *testing.T) {
	_, url := storetest.NewWithURL(t)
	ctx, c := context.Background(), connect(t, url)
	letters := []rune("aAbBiIıİsSßẞſσΣςǄǅǆkKK åÅÅöÖ\u0308\u0307éÉ漢字😀%_\\'\":*&|!()<-> \n\t,@.")
	r := rand.New(rand.NewPCG(3, 9))
	text := func(n int) string {
		out := make([]rune, n)
		for i := range out {
			out[i] = letters[r.IntN(len(letters))]
		}
		return string(out)
	}
	const n = 20000
	values, needles, patterns := make([]string, n), make([]string, n), make([]string, n)
	for i := range n {
		v := []rune(text(1 + r.IntN(20)))
		a := r.IntN(len(v))
		needle := string(v[a:min(len(v), a+1+r.IntN(9))])
		switch r.IntN(4) {
		case 0:
			needle = strings.ToUpper(needle)
		case 1:
			needle = strings.ToLower(needle)
		case 2:
			needle = text(1 + r.IntN(3))
		}
		values[i], needles[i] = string(v), needle
		patterns[i] = "%" + strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(needle) + "%"
	}
	rows, err := c.Query(ctx, `SELECT lower(n), v ILIKE p FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY AS x (v, n, p, i) ORDER BY i`, values, needles, patterns)
	if err != nil {
		t.Fatal(err)
	}
	queries, like := map[string][]string{}, make([]bool, 0, n)
	var lowered string
	var is bool
	if _, err := pgx.ForEachRow(rows, []any{&lowered, &is}, func() error {
		for _, f := range []string{"s", "f", "r", "a"} {
			queries[f] = append(queries[f], store.KeyRunsForTest("17", f, lowered))
		}
		like = append(like, is)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for f, call := range map[string]string{
		"s": "message_search_keys(17, NULL, v, NULL, NULL, NULL, NULL)", "f": "message_search_keys(17, NULL, NULL, v, NULL, NULL, NULL)",
		"r": "message_search_keys(17, NULL, NULL, NULL, v, NULL, NULL)", "a": "message_search_keys(17, NULL, NULL, NULL, NULL, v, NULL)",
		"envelope": "envelope_search_keys(17, v, NULL)",
	} {
		q := queries[f]
		if f == "envelope" {
			q = queries["r"]
		}
		rows, err := c.Query(ctx, `SELECT `+call+` @@ q::tsquery FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS x (v, q, i) ORDER BY i`, values, q)
		if err != nil {
			t.Fatal(err)
		}
		found, err := pgx.CollectRows(rows, pgx.RowTo[bool])
		if err != nil {
			t.Fatal(err)
		}
		missed, liked := 0, 0
		for i := range like {
			if like[i] {
				liked++
				if !found[i] {
					if missed++; missed <= 3 {
						t.Errorf("%s: %q contains %q, not found by %s", f, values[i], needles[i], q[i])
					}
				}
			}
		}
		if missed > 0 || liked < n/2 {
			t.Errorf("%s: %d of %d values missed", f, missed, liked)
		}
	}
}

// TestSearchKeysNeverFail: a mail is saved, and found by each of its
// fields, whatever is in them: more keys than a tsvector holds, a key
// longer than a lexeme can be, nothing at all, a long text, a value longer
// than a lexeme in the search itself.
//
// Counter-proof, fails: leave the key "!" out of anyKey.
func TestSearchKeysNeverFail(t *testing.T) {
	st, url := storetest.NewWithURL(t)
	ctx, c := context.Background(), connect(t, url)
	u, err := st.CreateUser(ctx, "u", "h", false)
	if err != nil {
		t.Fatal(err)
	}
	a := &store.Account{Kind: store.KindImport, Name: "a", OwnerID: &u.ID}
	if err := st.CreateAccount(ctx, a); err != nil {
		t.Fatal(err)
	}
	w := &textWorld{t: t, st: st, url: url, c: c, ctx: ctx, r: newTestRand(), folders: map[int64][]int64{}}
	// Every run of three characters occurs once.
	many := make([]rune, 0, 200000)
	for i := range 200000 {
		many = append(many, rune(0x4e00+i%20000), rune(0xac00+i/20000))
	}
	words := make([]string, 30000)
	for i := range words {
		words[i] = fmt.Sprintf("word%06d", i)
	}
	mails := map[string]store.MessageMeta{
		"too many keys": {From: "quartz", IndexData: store.IndexData{To: "quartz " + string(many), BodyText: "quartz"}},
		"long word":     {From: "quartz", IndexData: store.IndexData{To: "quartz", BodyText: "quartz " + strings.Repeat("x", 2045)}},
		"empty":         {},
		"long text":     {From: "quartz", IndexData: store.IndexData{To: "quartz", BodyText: "quartz " + strings.Join(words, " ")}},
	}
	for name, m := range mails {
		m.SHA256, m.Size, m.StoredPath, m.ReferenceIDs = namedHash(name), 1, "x", []string{}
		w.save(a, m)
	}
	if got := (&offlineWorld{t: t, ctx: ctx, c: c}).strings(`SELECT DISTINCT 'large' FROM messages m
		WHERE message_search_keys(coalesce(search_store, store_id), search, subject, from_addr, coalesce(to_addr, '') || E'\n' || coalesce(cc_addr, ''), attachment_names, tokens)
		      @@ (quote_literal(store_id || '!'))::tsquery`); len(got) != 1 {
		t.Fatal("no mail has too many keys for the index")
	}
	sc := storetest.Viewer(t, st, u.ID)
	for name, f := range map[string]store.SearchFilter{
		"text": {Query: "quartz"}, "from": {From: "quartz"}, "to": {To: "quartz"},
	} {
		f.Scope, f.Limit = sc, 10
		rows, err := st.SearchMessages(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range rows {
			got = append(got, r.SHA256)
		}
		for mail := range mails {
			if want := mail != "empty"; slices.Contains(got, namedHash(mail)) != want {
				t.Errorf("%s: %q found %v, want %v", name, mail, !want, want)
			}
		}
	}
	for _, f := range []store.SearchFilter{{Query: strings.Repeat("y", 2046)}, {Query: "-" + strings.Repeat("y", 2046) + " quartz"}, {From: strings.Repeat("y", 5000)}} {
		f.Scope, f.Limit = sc, 10
		got, err := st.SearchMessages(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		want, err := st.PlainTextSearch(ctx, f, false)
		if err != nil || len(got) != len(want) {
			t.Errorf("%.10s…: %d found, want %d %v", cmp.Or(f.Query, f.From), len(got), len(want), err)
		}
	}
}

// TestSearchKeysParallel: no index over the keys is built by parallel
// workers, which need several times its size in temporary files, on a
// restore and a REINDEX too.
//
// Counter-proof, fails: PARALLEL SAFE on one of the functions.
func TestSearchKeysParallel(t *testing.T) {
	_, url := storetest.NewWithURL(t)
	w := &offlineWorld{t: t, ctx: context.Background(), c: connect(t, url)}
	if got := w.strings(`SELECT DISTINCT p.proname || ' ' || p.proparallel::text FROM pg_index i
		JOIN pg_depend d ON d.objid = i.indexrelid AND d.refclassid = 'pg_proc'::regclass JOIN pg_proc p ON p.oid = d.refobjid
		WHERE p.proname LIKE '%search_keys' ORDER BY 1`); !slices.Equal(got, []string{"attachment_search_keys u", "envelope_search_keys u", "message_search_keys u"}) {
		t.Errorf("functions of the key indexes: %v", got)
	}
}

// TestHoldsEqual: random filters hold the messages they find among all
// messages of the owner's plaintext accounts, page after page, and of the
// encrypted one those the sealed pass finds when it reads the tokens of
// every row. The first hold is by "has attachment" alone.
//
// Counter-proofs, each fails: no tokens in message_search_keys, none in
// attachment_search_keys; the key "x" missing in the lookup of the sealed
// pass; "more" false in holdPage.
func TestHoldsEqual(t *testing.T) {
	defer store.SetHoldMatchPage(7)()
	eachTextWorld(t, func(t *testing.T, w *textWorld) {
		o := &offlineWorld{t: t, ctx: w.ctx, c: w.c}
		held, sealed, bare := 0, 0, 0 // bare: by the first, "has attachment" alone
		for i := range 60 {
			var f store.SearchFilter
			for f = w.filter(); strings.TrimSpace(f.Query+f.From+f.To+f.Attachment) == ""; f = w.filter() {
			}
			if i == 0 {
				f = store.SearchFilter{HasAttachment: true}
			}
			filter := &store.HoldFilter{Query: f.Query, From: f.From, To: f.To, Attachment: f.Attachment, HasAttachment: f.HasAttachment}
			match := func(account *int64) []string {
				id, err := w.st.AddLegalHold(w.ctx, store.NewLegalHold{Name: fmt.Sprint("h", i), Reason: "r", OwnerID: &w.reader.ID, AccountID: account, Filter: filter})
				w.must(err)
				_, err = w.st.MatchLegalHold(w.ctx, id)
				w.must(err)
				return o.strings(`SELECT trim(message_sha256) FROM legal_hold_messages WHERE hold_id = $1 ORDER BY 1`, id)
			}
			got := match(nil)
			sc, err := w.st.OwnerScope(w.ctx, w.reader.ID)
			w.must(err)
			want := []string{}
			if w.sealed != nil {
				restore := store.SetSealedHoldLookup(false)
				want = match(&w.sealed.ID)
				restore()
				sealed += len(want)
				folders := map[int64][]int64{}
				for _, a := range sc.Accounts {
					if a.ID != w.sealed.ID {
						folders[a.ID] = nil
					}
				}
				sc = sc.Restrict(folders, nil, nil)
			}
			rows, err := w.st.PlainTextSearch(w.ctx, store.SearchFilter{Scope: sc.WithoutEnvelopes(), Query: f.Query, From: f.From, To: f.To,
				Attachment: f.Attachment, HasAttachment: f.HasAttachment, Limit: 10000}, false)
			w.must(err)
			for _, r := range rows {
				want = append(want, r.SHA256)
			}
			slices.Sort(want)
			want = slices.Compact(want)
			held += len(want)
			if i == 0 {
				bare = len(want)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("hold %d %+v: %d held, want %d\n%v\n%v", i, *filter, len(got), len(want), got, want)
			}
		}
		if held < 200 || bare < 8 || w.sealed != nil && sealed < 50 {
			t.Errorf("%d messages held in all, %d sealed, %d by attachment alone", held, sealed, bare)
		}
	})
}

// schemaAll describes every table, index, constraint, trigger and function
// of the database.
func schemaAll(o *offlineWorld) []string {
	o.t.Helper()
	return o.strings(`
		SELECT 'column ' || c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' ' || a.attnotnull || ' ' || coalesce(a.attstattarget::text, 'default') || coalesce(pg_get_expr(d.adbin, d.adrelid), '')
		FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
		WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'v', 'i')
		UNION ALL SELECT 'constraint ' || conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid) || convalidated FROM pg_constraint WHERE connamespace = 'public'::regnamespace AND contype <> 'n'
		UNION ALL SELECT 'index ' || indexdef FROM pg_indexes WHERE schemaname = 'public'
		UNION ALL SELECT 'trigger ' || pg_get_triggerdef(oid) || ' ' || tgenabled::text FROM pg_trigger WHERE NOT tgisinternal
		UNION ALL SELECT 'function ' || pg_get_functiondef(p.oid) FROM pg_proc p
			WHERE pronamespace = 'public'::regnamespace AND prokind = 'f' AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = p.oid AND d.deptype = 'e')
		ORDER BY 1`)
}

// replacedIndex finds the indexes of the old schema that the search keys and
// 00065 and 00066 replace.
var replacedIndex = regexp.MustCompile(`^index CREATE INDEX (messages_(thread|search|subject_trgm|from_trgm|rcpt_trgm|attachment_trgm|tokens)|attachment_texts_(search|tokens)|envelopes_rcpt_(trgm|tokens)|message_locations_sha)_idx `)

// TestSearchMigration: over a filled archive, new and upgraded, the three
// migrations of the search keep every trigger, and every index they do not
// replace, word for word, change no
// value that was there, give every row its place, and searches find what
// they found. Down gives the schema and the data of before. An archive
// that stopped after the first of them is not ready, and Migrate goes on
// with the second.
//
// Counter-proofs, each fails: leave out one CREATE TRIGGER of 00064, up or
// down; leave out an index in the down of 00064, or one of those 00065
// builds again; give rows with several
// holders to one of them; leave out the UPDATE of store_holdings; leave out
// fastupdate = off of either index in 00065.
func TestSearchMigration(t *testing.T) {
	eachTextWorld(t, func(t *testing.T, w *textWorld) {
		o := &offlineWorld{t: t, ctx: w.ctx, c: w.c}
		after := schemaAll(o)
		data := func() []string {
			return o.strings(`
				SELECT 'messages ' || md5(coalesce(string_agg((to_jsonb(m) - 'search_store')::text, '' ORDER BY sha256, store_id), '')) FROM messages m
				UNION ALL SELECT 'texts ' || md5(coalesce(string_agg((to_jsonb(a) - 'search_store')::text, '' ORDER BY message_sha256, store_id, part_index), '')) FROM attachment_texts a
				UNION ALL SELECT 'envelopes ' || md5(coalesce(string_agg((to_jsonb(e) - 'account_id')::text, '' ORDER BY location_id), '')) FROM envelopes e
				UNION ALL SELECT 'holdings ' || md5(coalesce(string_agg((to_jsonb(h) - 'search_store')::text, '' ORDER BY store_id, sha256), '')) FROM store_holdings h
				UNION ALL SELECT 'locations ' || md5(coalesce(string_agg(to_jsonb(l)::text, '' ORDER BY id), '')) FROM message_locations l`)
		}
		before := data()
		same := func(step string, got, want []string) {
			t.Helper()
			if slices.Equal(got, want) {
				return
			}
			for _, s := range got {
				if !slices.Contains(want, s) {
					t.Errorf("%s: new: %s", step, s)
				}
			}
			for _, s := range want {
				if !slices.Contains(got, s) {
					t.Errorf("%s: missing: %s", step, s)
				}
			}
			t.Fatalf("%s: %d entries, want %d", step, len(got), len(want))
		}
		down := func() []string {
			migrateDownTo(t, w.st, "00066_grouped_list_keys.sql", "00065_search_keys.sql", "00064_search_store.sql")
			return schemaAll(o)
		}
		old := down()
		same("data after down", data(), before)
		applied, err := w.st.Migrate(w.ctx)
		if err != nil || len(applied) < 3 {
			t.Fatalf("up: %v %v", applied, err)
		}
		up := schemaAll(o)
		same("up", up, after)
		if got := o.strings(`SELECT relname || ' ' || coalesce(reloptions::text, 'default') FROM pg_class WHERE relname IN ('messages_keys_idx', 'envelopes_keys_idx', 'attachment_texts_keys_idx') ORDER BY 1`); !slices.Equal(got, []string{
			"attachment_texts_keys_idx default", "envelopes_keys_idx {fastupdate=off}", "messages_keys_idx {fastupdate=off}",
		}) {
			t.Errorf("options of the search indexes: %q", got)
		}
		for _, s := range old {
			if (strings.HasPrefix(s, "trigger ") || strings.HasPrefix(s, "index ") && !replacedIndex.MatchString(s)) && !slices.Contains(up, s) {
				t.Errorf("up lost or changed %s", s)
			}
		}
		same("data after up", data(), before)
		if p := searchStoreProblems(t, w.c); len(p) != 0 {
			t.Error(strings.Join(p, "\n"))
		}
		if n := o.str(`SELECT count(*) FROM envelopes e JOIN message_locations l ON l.id = e.location_id JOIN folders f ON f.id = l.folder_id WHERE e.account_id <> f.account_id`); n != "0" {
			t.Errorf("%s envelopes with another account", n)
		}
		// Rows of the retired store: assigned with one holder, else not.
		if wrong := o.strings(`SELECT format('%s: %s holders, belongs to %s', right(m.sha256, 4), count(h.store_id), m.search_store)
			FROM messages m JOIN store_holdings h ON h.row_store_id = m.store_id AND h.sha256 = m.sha256 WHERE m.store_id = 0
			GROUP BY m.sha256, m.search_store HAVING (count(*) = 1) <> (m.search_store IS NOT NULL) OR m.search_store <> min(h.store_id)`); len(wrong) != 0 {
			t.Errorf("rows of the retired store:\n%s", strings.Join(wrong, "\n"))
		}
		scopes := w.scopes()
		for range 40 {
			f := w.filter()
			f.Scope = scopes["everything"]
			got, err := w.st.SearchMessages(w.ctx, f)
			w.must(err)
			want, err := w.st.PlainTextSearch(w.ctx, f, false)
			w.must(err)
			if showRows(got) != showRows(want) {
				t.Fatalf("%+v found\n%swant\n%s", f, showRows(got), showRows(want))
			}
		}

		same("down again", down(), old)
		if _, err = w.st.Migrate(w.ctx); err != nil {
			t.Fatal(err)
		}
		migrateDownTo(t, w.st, "00066_grouped_list_keys.sql", "00065_search_keys.sql")
		if ok, err := w.st.MigrationStatus(w.ctx); err != nil || !slices.ContainsFunc(ok, func(m store.MigrationStatus) bool {
			return strings.HasSuffix(m.Path, "00065_search_keys.sql") && !m.Applied
		}) {
			t.Fatalf("00065 is not pending: %v", err)
		}
		var wal int64
		w.must(w.c.QueryRow(w.ctx, `SELECT pg_size_bytes(current_setting('max_wal_size'))`).Scan(&wal))
		if n, err := w.st.SearchMigrationSpace(w.ctx); err != nil || n <= wal {
			t.Errorf("space for 00065: %d %v, max_wal_size is %d", n, err, wal)
		}
		if _, err = w.st.Migrate(w.ctx); err != nil {
			t.Fatal(err)
		}
		same("finished", schemaAll(o), after)
		if n, err := w.st.SearchMigrationSpace(w.ctx); err != nil || n != 0 {
			t.Errorf("space with both applied: %d %v", n, err)
		}
	})
}

// TestGroupedListMigration: 00066 gives messages_thread_idx the store as
// its second column, and the date in it and in messages_store_sort_idx a
// form of its own; its down the indexes as 00065 left them.
//
// Counter-proofs, each fails: another column order in up; the store in
// down; the plain date in messages_store_sort_idx in up.
func TestGroupedListMigration(t *testing.T) {
	w := newOfflineWorld(t)
	def := func() string {
		return w.str(`SELECT pg_get_indexdef('messages_thread_idx'::regclass) || E'\n' || pg_get_indexdef('messages_store_sort_idx'::regclass)`)
	}
	const (
		before = "CREATE INDEX messages_thread_idx ON public.messages USING btree (COALESCE(thread_id, thread_tag, (sha256)::text), sort_at DESC, sha256 DESC)\n" +
			"CREATE INDEX messages_store_sort_idx ON public.messages USING btree (COALESCE(search_store, store_id), sort_at DESC, sha256 DESC)"
		after = "CREATE INDEX messages_thread_idx ON public.messages USING btree (COALESCE(thread_id, thread_tag, (sha256)::text), COALESCE(search_store, store_id), GREATEST(sort_at, '-infinity'::timestamp with time zone) DESC, sha256 DESC)\n" +
			"CREATE INDEX messages_store_sort_idx ON public.messages USING btree (COALESCE(search_store, store_id), GREATEST(sort_at, '-infinity'::timestamp with time zone) DESC, sha256 DESC)"
	)
	if got := def(); got != after {
		t.Errorf("new: %s", got)
	}
	migrateDownTo(t, w.st, "00066_grouped_list_keys.sql")
	if got := def(); got != before {
		t.Errorf("down: %s", got)
	}
	if applied, err := w.st.Migrate(w.ctx); err != nil || len(applied) != 1 {
		t.Fatalf("up: %v %v", applied, err)
	}
	if got := def(); got != after {
		t.Errorf("up: %s", got)
	}
}

// TestSearchMigrationLargeTexts: the migrations of the search take the largest texts an
// older version stored: a body and an attachment text just below
// PostgreSQL's limit of a tsvector, which fitText would shorten today, and
// a sealed row with as many tokens as fit. Every row is found afterwards,
// and saving and reindexing them goes on. The fill does not parse a text
// again: a mail that took PostgreSQL's parser minutes would stop the
// upgrade for as long.
//
// Counter-proofs, each fails: 2,000,000 for the 1,000,000 in
// message_search_keys (54000); leave out DROP TRIGGER
// messages_content_guard and its CREATE TRIGGER in 00064, or the same for
// attachment_texts_content_guard (the text parsed again).
func TestSearchMigrationLargeTexts(t *testing.T) {
	f := newWriteFixture(t)
	edge, parsed := writeMeta(2), writeMeta(3)
	parsed.BodyText = "quartz"
	if err := f.save(t, f.plainFol, 10, edge, parsed); err != nil {
		t.Fatal(err)
	}
	// They lie in a retired store, so that the fill writes them.
	storetest.Upgraded(t, f.url)
	codes := writeMeta(1)
	codes.BodyText = "quartz " + mimetest.Codes(mimetest.ManyCodes)
	if err := f.save(t, f.encFolder, 10, codes); err != nil {
		t.Fatal(err)
	}
	migrateDownTo(t, f.st, "00066_grouped_list_keys.sql", "00065_search_keys.sql", "00064_search_store.sql")

	// As before 1.16.1: whatever PostgreSQL takes, unchecked. The largest
	// start of the text it takes, found in steps of 2 kB.
	text, stored := "quartz "+mimetest.TooLong(250_000), 0
	for n := len(text); stored == 0 && n > 0; n -= 2000 {
		_, err := f.c.Exec(f.ctx, `UPDATE messages SET body_text = $1 WHERE sha256 = $2`, text[:n], edge.SHA256)
		if state, _ := store.SQLState(err); err != nil && state != "54000" {
			t.Fatal(err)
		} else if err == nil {
			stored = n
		}
	}
	m := store.MessageMeta{BodyText: text[:stored]}
	if err := f.st.FitBody(f.ctx, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.BodyText) == stored {
		t.Fatalf("a text of %d bytes, which fitText takes whole, is not at the limit", stored)
	}
	if _, err := f.c.Exec(f.ctx, `INSERT INTO attachment_texts (store_id, message_sha256, part_index, filename, status, body_text)
		SELECT store_id, sha256, 1, 'a.txt', 'ok', body_text FROM messages WHERE sha256 = $1`, edge.SHA256); err != nil {
		t.Fatal(err)
	}
	// From here on a text parsed again loses its words.
	configs := []string{"simple", "german", "english"}
	for _, c := range configs {
		if _, err := f.c.Exec(f.ctx, `ALTER TEXT SEARCH CONFIGURATION `+c+` DROP MAPPING FOR asciiword`); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.st.Migrate(f.ctx); err != nil {
		t.Fatal(err)
	}
	if n := f.count(t, `SELECT count(*) FROM messages WHERE search_store IS NOT NULL AND search @@ 'quartz'::tsquery`); n != 2 {
		t.Errorf("the text of %d of 2 mails is as it was stored", n)
	}
	if n := f.count(t, `SELECT count(*) FROM attachment_texts WHERE search_store IS NOT NULL AND search @@ 'quartz'::tsquery`); n != 1 {
		t.Errorf("the text of %d of 1 attachments is as it was stored", n)
	}
	for _, c := range configs {
		if _, err := f.c.Exec(f.ctx, `ALTER TEXT SEARCH CONFIGURATION `+c+` ADD MAPPING FOR asciiword WITH simple`); err != nil {
			t.Fatal(err)
		}
	}

	large := func() int {
		return f.count(t, `SELECT count(*) FROM messages WHERE message_search_keys(coalesce(search_store, store_id), search, subject, from_addr,
			coalesce(to_addr, '') || E'\n' || coalesce(cc_addr, ''), attachment_names, tokens) @@ quote_literal(coalesce(search_store, store_id) || '!')::tsquery`)
	}
	if large() == 0 {
		t.Error("no row has too many keys for the index")
	}
	owner, err := f.st.GetAccount(f.ctx, f.plain.ID)
	if err != nil {
		t.Fatal(err)
	}
	found := func(step string) {
		t.Helper()
		rows, err := f.st.SearchMessages(f.ctx, store.SearchFilter{Scope: storetest.Viewer(t, f.st, *owner.OwnerID), Query: "quartz", Limit: 10})
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		var got []string
		for _, r := range rows {
			got = append(got, r.SHA256)
		}
		slices.Sort(got)
		if want := []string{codes.SHA256, edge.SHA256, parsed.SHA256}; !slices.Equal(got, want) {
			t.Errorf("%s: found %v, want %v", step, got, want)
		}
	}
	found("after the migration")

	if _, err := f.c.Exec(f.ctx, `UPDATE messages SET index_version = 0`); err != nil {
		t.Fatal(err)
	}
	if n, err := f.st.SetIndexData(f.ctx, []store.Indexed{
		{SHA256: edge.SHA256, Store: 0, IndexData: store.IndexData{BodyText: text}},
		{SHA256: codes.SHA256, Store: f.storeOf(t, f.enc), IndexData: codes.IndexData},
	}); err != nil || n != 2 {
		t.Fatalf("reindex: %d rows, %v", n, err)
	}
	found("after a reindex")
	if err := f.save(t, f.plainFol, 20, codes); err != nil {
		t.Fatalf("save the codes in plaintext: %v", err)
	}
	found("after another save")
}

// TestSearchMigrationIndexSizes: the migration rewrites every row, and no
// index of the tables it fills keeps room for the old versions: built once
// more, none gets smaller by more than a page.
//
// Counter-proofs, each fails: leave out any one REINDEX of 00065; keep an
// index in 00064 instead of dropping it.
func TestSearchMigrationIndexSizes(t *testing.T) {
	w := newOfflineWorld(t)
	migrateDownTo(t, w.st, "00066_grouped_list_keys.sql", "00065_search_keys.sql", "00064_search_store.sql")
	// 4,000 messages of the retired store, each with one holder.
	w.exec(`
		SET session_replication_role = replica;
		INSERT INTO folders (id, account_id, name) OVERRIDING SYSTEM VALUE VALUES (1, 1, 'f');
		INSERT INTO messages (sha256, store_id, size, stored_path, sent_at, subject, message_id, index_version)
			SELECT encode(sha256(i::text::bytea), 'hex'), 0, 1, 'x', '2020-01-01'::timestamptz + i * interval '1 hour', 's' || i, i || '@x', 3 FROM generate_series(1, 4000) i;
		INSERT INTO message_locations (id, message_sha256, store_id, folder_id, uidvalidity, uid) OVERRIDING SYSTEM VALUE
			SELECT i, encode(sha256(i::text::bytea), 'hex'), 0, 1, 1, i FROM generate_series(1, 4000) i;
		INSERT INTO store_holdings (store_id, sha256, row_store_id, locations)
			SELECT 1, message_sha256, 0, 1 FROM message_locations;
		INSERT INTO attachment_texts (message_sha256, store_id, part_index, filename, status, body_text)
			SELECT message_sha256, 0, 1, 'a.pdf', 'ok', 't' || id FROM message_locations;
		INSERT INTO envelopes (location_id, mail_from, rcpt_to, rcpt_text, received_at, addr_keys)
			SELECT id, 'a', '{b}', 'b', now(), '{k}' FROM message_locations;
		RESET session_replication_role;`)
	if _, err := w.st.Migrate(w.ctx); err != nil {
		t.Fatal(err)
	}
	if got := w.str(`SELECT count(*) FROM messages WHERE search_store = 1`); got != "4000" {
		t.Fatalf("%s rows filled, want 4000", got)
	}
	sizes := `SELECT string_agg(indexrelid::regclass || ' ' || pg_relation_size(indexrelid) / 8192, ',' ORDER BY indexrelid::regclass::text) FROM pg_index
		WHERE indrelid IN ('messages'::regclass, 'attachment_texts'::regclass, 'store_holdings'::regclass, 'envelopes'::regclass)`
	before := strings.Split(w.str(sizes), ",")
	w.exec(`REINDEX TABLE messages; REINDEX TABLE attachment_texts; REINDEX TABLE store_holdings; REINDEX TABLE envelopes`)
	after := strings.Split(w.str(sizes), ",")
	if len(before) != len(after) || len(before) < 25 {
		t.Fatalf("%d indexes, then %d", len(before), len(after))
	}
	for i := range before {
		var name, again string
		var was, is int
		if _, err := fmt.Sscan(before[i]+" "+after[i], &name, &was, &again, &is); err != nil || name != again {
			t.Fatalf("%q %q: %v", before[i], after[i], err)
		}
		if was-is > 1 {
			t.Errorf("%s has %d pages after the migration, built again %d", name, was, is)
		}
	}
}
