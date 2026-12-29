package store_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
)

// TestSearchCost: with MAIL_ARCHIVE_BENCH_MESSAGES messages (default
// 250,000) in 200 accounts, a search and a grouped search take at most
// 500 ms in the median of 5 runs: for a reader with a quarter of all mail
// and for one with ten shared accounts, for words of no, 1,000 and 50,000
// matches, of matches only others have, and for each field; so does a list of
// conversations, also of a folder with a few old messages. The mail model
// is that of TestHoldMatchCost. It runs only with MAIL_ARCHIVE_BENCH=1,
// against a PostgreSQL limited to the target (2 cores, 4 GB):
//
//	MAIL_ARCHIVE_BENCH=1 go test -run TestSearchCost -v -timeout 2h ./internal/store/
func TestSearchCost(t *testing.T) {
	if os.Getenv("MAIL_ARCHIVE_BENCH") != "1" {
		t.Skip("set MAIL_ARCHIVE_BENCH=1 to run")
	}
	const accounts, limit = 200, 500 * time.Millisecond
	n := benchSize(t, "MAIL_ARCHIVE_BENCH_MESSAGES", 250000)
	st, url := storetest.NewWithURL(t)
	ctx, c := context.Background(), connect(t, url)
	benchTablespace(t, c)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	g, err := st.CreateGroupWith(ctx, "Bench", false)
	must(err)
	user := func(name string) *store.User {
		u, err := st.CreateUserInGroup(ctx, store.NewUser{Name: name, PasswordHash: "h", GroupID: g.ID})
		must(err)
		return u
	}
	// Account 0 is big's, with every fourth message; the others are org's,
	// the first ten of them shared with sue.
	big, org, sue := user("big"), user("org"), user("sue")
	stores, folders, old := make([]int64, accounts), make([]int64, accounts), make([]int64, accounts)
	for i := range accounts {
		owner := org
		if i == 0 {
			owner = big
		}
		a := &store.Account{Kind: store.KindImport, Name: fmt.Sprintf("a%d", i), OwnerID: &owner.ID}
		must(st.CreateAccount(ctx, a))
		fo, err := st.GetOrCreateFolder(ctx, a.ID, "INBOX")
		must(err)
		stores[i], err = st.AccountStoreID(ctx, a.ID)
		must(err)
		folders[i] = fo.ID
		fo, err = st.GetOrCreateFolder(ctx, a.ID, "Old")
		must(err)
		old[i] = fo.ID
		if i > 0 && i <= 10 {
			_, err := st.ShareAccount(ctx, a.Ref(), sue.ID)
			must(err)
		}
	}
	account := func(i int) int {
		if i%4 == 0 {
			return 0
		}
		return 1 + i%(accounts-1)
	}
	rng := rand.New(rand.NewPCG(22, 50))                               //nolint:gosec // a fixed synthetic fixture
	zipf := rand.NewZipf(rand.New(rand.NewPCG(5, 0)), 1.1, 1, 20000-1) //nolint:gosec // fixture
	word := func() string {
		k := zipf.Uint64()
		return fmt.Sprintf("%s%d", []string{"kaber", "lintomar", "rechnung", "gebot", "haus"}[k%5], k)
	} //nolint:lll // one line reads better
	words := func(k int) string {
		out := make([]string, k)
		for i := range out {
			out[i] = word()
		}
		return strings.Join(out, " ")
	}
	// The planted words end in x: often stands in every message but a few
	// of an account, rare in one of 60, each for big's and the others' mail.
	planted := func(i int) string {
		who := "others"
		if account(i) == 0 {
			who = "big"
		}
		out := ""
		if i%25 != 0 {
			out += " often" + who + "x"
		}
		if (i/4)%60 == 0 {
			out += " rare" + who + "x"
		}
		return out
	}
	sent := time.Date(2016, 1, 1, 0, 0, 0, 0, time.UTC)
	sha := func(i int) string { return fmt.Sprintf("%064x", i+1) }
	load := func(table string, columns []string, step int, row func(i int) []any) {
		t.Helper()
		_, err := c.CopyFrom(ctx, pgx.Identifier{table}, columns, pgx.CopyFromSlice((n+step-1)/step, func(k int) ([]any, error) { return row(k * step), nil }))
		must(err)
	}
	load("messages", []string{"store_id", "sha256", "size", "message_id", "subject", "from_addr", "sent_at", "stored_path", "body_text",
		"to_addr", "attachment_names", "has_attachment", "thread_id", "index_version"}, 1, func(i int) []any {
		p := planted(i)
		return []any{stores[account(i)], sha(i), int64(20000), fmt.Sprintf("%d@bench.example", i), words(4+i%5) + p,
			fmt.Sprintf("%s <sender%d@firma%d.example>", strings.TrimSpace(word()+p), i%1000, i%50), sent.Add(time.Duration(i) * time.Minute), "x",
			words(150+rng.IntN(301)) + p, fmt.Sprintf("kunde%d@example.com,%s", i%300, p), "anlage.pdf" + p, i%3 == 0, fmt.Sprintf("%d@bench.example", i-i%16), int16(store.IndexVersion)}
	})
	load("message_locations", []string{"store_id", "message_sha256", "folder_id", "uidvalidity", "uid", "attachment_text_ok"}, 1, func(i int) []any {
		folder := folders[account(i)]
		if i < 100 || account(i) > 0 && i < 8000 {
			folder = old[account(i)] // about 25 of each account
		}
		return []any{stores[account(i)], sha(i), folder, int64(1), int64(i + 1), true}
	})
	load("attachment_texts", []string{"store_id", "message_sha256", "part_index", "filename", "status", "body_text"}, 30, func(i int) []any {
		return []any{stores[account(i)], sha(i), int32(1), "a.pdf", "ok", words(200) + strings.ReplaceAll(planted(i), "often", "text")}
	})
	_, err = c.Exec(ctx, `VACUUM ANALYZE`)
	must(err)

	for _, u := range []*store.User{big, sue} {
		sc := storetest.Viewer(t, st, u.ID)
		own, foreign := "big", "others"
		if u == sue {
			own, foreign = foreign, own
		}
		for name, f := range map[string]store.SearchFilter{
			"word nowhere": {Query: "nowherex"}, "word of others": {Query: "often" + foreign + "x"}, "rare word": {Query: "rare" + own + "x"},
			"frequent word": {Query: "often" + own + "x"}, "word in attachments": {Query: "text" + own + "x"}, "two words": {Query: "rare" + own + "x often" + own + "x"},
			"from": {From: "rare" + own}, "from others": {From: "often" + foreign}, "to": {To: "often" + own}, "to others": {To: "often" + foreign},
			"attachment name": {Attachment: "rare" + own}, "attachment name others": {Attachment: "rare" + foreign},
			"list": {}, "list of a folder": {Folder: "Old"}, "list of a folder nowhere": {Folder: "Nowhere"},
		} {
			f.Scope, f.Limit = sc, 50
			for grouped, list := range map[bool]func(context.Context, store.SearchFilter) ([]store.MessageSummary, error){false: st.SearchMessages, true: st.SearchThreads} {
				var took []time.Duration
				rows := 0
				for range 5 {
					start := time.Now()
					got, err := list(ctx, f)
					must(err)
					took, rows = append(took, time.Since(start)), len(got)
				}
				d := medianOf(took)
				t.Logf("%s, %s, grouped %v: %v, %d rows", u.Name, name, grouped, d.Round(100*time.Microsecond), rows)
				if none := strings.Contains(name, "others") || strings.Contains(name, "nowhere"); none != (rows == 0) {
					t.Errorf("%s, %s: %d rows", u.Name, name, rows)
				}
				if d > limit {
					t.Errorf("%s, %s, grouped %v: %v, want at most %v", u.Name, name, grouped, d, limit)
				}
			}
		}
	}
}
