package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pklnx/archivum/internal/archive"
	"github.com/pklnx/archivum/internal/auth"
	"github.com/pklnx/archivum/internal/blobstore"
	"github.com/pklnx/archivum/internal/mime"
	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/store/storetest"
	"github.com/pklnx/archivum/internal/testwait"
)

// TestContentQueueRules covers the turn rules on the clock of
// testing/synctest: at most two builds at once and one per user, users take
// turns so one user's burst does not delay others, a cancelled waiter leaves
// cleanly, and all counts and map entries return to zero at the end, also
// after a panic while building or holding.
func TestContentQueueRules(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newContentQueue()
		ctx := t.Context()

		type req struct {
			turn chan *contentTurn
			err  chan error
		}
		start := func(c context.Context, user, need int64) req {
			r := req{turn: make(chan *contentTurn, 1), err: make(chan error, 1)}
			go func() {
				tr, err := q.enter(c, user, need)
				if err != nil {
					r.err <- err
					return
				}
				r.turn <- tr
			}()
			synctest.Wait()
			return r
		}
		granted := func(r req) *contentTurn {
			t.Helper()
			select {
			case tr := <-r.turn:
				return tr
			default:
				t.Fatal("expected turn to be granted")
				return nil
			}
		}
		waiting := func(r req, name string) {
			t.Helper()
			select {
			case tr := <-r.turn:
				tr.leave()
				t.Fatalf("%s was granted early", name)
			case err := <-r.err:
				t.Fatalf("%s failed early: %v", name, err)
			default:
			}
		}

		// User 1 queues 4 builds: only the first starts (1 build per user).
		u1a := start(ctx, 1, 4<<20)
		u1b := start(ctx, 1, 4<<20)
		u1c := start(ctx, 1, 4<<20)
		u1d := start(ctx, 1, 4<<20)
		t1a := granted(u1a)
		waiting(u1b, "u1b")
		waiting(u1c, "u1c")
		waiting(u1d, "u1d")

		// User 2 gets the second build place at once, despite User 1's backlog.
		u2a := start(ctx, 2, 4<<20)
		t2a := granted(u2a)

		// User 3 and a cancellable User 9 wait while both build places are taken.
		cancelCtx, cancel9 := context.WithCancel(ctx)
		u9 := start(cancelCtx, 9, 4<<20)
		u3a := start(ctx, 3, 4<<20)
		u4a := start(ctx, 4, 4<<20)
		waiting(u9, "u9")
		waiting(u3a, "u3a")
		waiting(u4a, "u4a")

		// User 9 cancels while waiting and leaves the queue.
		cancel9()
		synctest.Wait()
		select {
		case err := <-u9.err:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("u9 err = %v, want context.Canceled", err)
			}
		default:
			t.Fatal("cancelled waiter did not return")
		}
		q.mu.Lock()
		_, has9 := q.users[9]
		q.mu.Unlock()
		if has9 {
			t.Fatal("cancelled user 9 still in users map")
		}

		// When User 2 finishes building, User 1 is still building, so User 3 starts.
		t2a.done(1 << 20)
		synctest.Wait()
		t3a := granted(u3a)
		waiting(u1b, "u1b while u1a builds")

		// Order of remaining grants: u1a finishes -> u1b gets 1 turn and rotates
		// behind u4a, so when t1b finishes while t3a is still building, u4a gets
		// the slot before u1c and u1d.
		var order []string
		t1a.done(1 << 20)
		synctest.Wait()
		t1b := granted(u1b)
		order = append(order, "u1b")
		waiting(u4a, "u4a while 2 builds active")

		t1b.done(1 << 20)
		synctest.Wait()
		t4a := granted(u4a)
		order = append(order, "u4a")
		waiting(u1c, "u1c behind u4a")

		t3a.done(1 << 20)
		synctest.Wait()
		t1c := granted(u1c)
		order = append(order, "u1c")

		t4a.done(1 << 20)
		t1c.done(1 << 20)
		synctest.Wait()
		t1d := granted(u1d)
		order = append(order, "u1d")
		t1d.done(1 << 20)

		if want := []string{"u1b", "u4a", "u1c", "u1d"}; !slices.Equal(order, want) {
			t.Fatalf("grant order = %v, want %v", order, want)
		}

		for _, tr := range []*contentTurn{t1a, t2a, t3a, t1b, t4a, t1c, t1d} {
			tr.leave()
		}

		// A panic during build and a panic while holding both release everything.
		for _, holdFirst := range []bool{false, true} {
			panicked := false
			func() {
				defer func() {
					if recover() != nil {
						panicked = true
					}
				}()
				tr, err := q.enter(ctx, 7, 16<<20)
				if err != nil {
					t.Fatal(err)
				}
				defer tr.leave()
				if holdFirst {
					tr.done(8 << 20)
				}
				panic("simulated handler panic")
			}()
			if !panicked {
				t.Fatal("expected panic")
			}
		}

		// Zero-byte reservation also releases its build place cleanly.
		z, err := q.enter(ctx, 8, 0)
		if err != nil {
			t.Fatal(err)
		}
		z.done(0)
		z.leave()

		q.mu.Lock()
		defer q.mu.Unlock()
		if q.building != 0 || q.held != 0 || len(q.users) != 0 || len(q.ring) != 0 {
			t.Fatalf("queue not empty at end: building=%d held=%d users=%d ring=%d",
				q.building, q.held, len(q.users), len(q.ring))
		}
	})
}

// TestContentQueueUnreadAndLimits checks the per-user (104 MiB) and total
// (376 MiB) budgets, including opening a small message or the same 10 MiB
// mail while a 13 MiB HTML view is unread, and a third user starting a build
// capped at contentJSONMax without waiting while two slow users hold their
// full 104 MiB limit.
func TestContentQueueUnreadAndLimits(t *testing.T) {
	type heldSpec struct{ need, size int64 }
	html := func(size, n int64) heldSpec { return heldSpec{contentHTMLNeed(size), n} }
	js := func(size, n int64) heldSpec { return heldSpec{contentJSONNeed(size, 1), n} }

	for _, c := range []struct {
		name  string
		users int
		leave []heldSpec
		who   int64
		then  int64
		wait  bool
	}{
		{"same user, 13 MiB unread, 50 KiB message", 1, []heldSpec{html(10<<20, 13<<20)}, 0, contentJSONNeed(50<<10, 1), false},
		{"same user, 13 MiB unread, same 10 MiB mail", 1, []heldSpec{html(10<<20, 13<<20)}, 0, contentJSONNeed(10<<20, 1), false},
		{"same user, 16 MiB unread, largest JSON", 1, []heldSpec{html(10<<20, 16<<20)}, 0, contentJSONMax, false},
		{"same user, 20 MiB x4 unread, 50 KiB message", 1, []heldSpec{html(10<<20, 20<<20), html(10<<20, 20<<20), html(10<<20, 20<<20), html(10<<20, 20<<20)}, 0, contentJSONNeed(50<<10, 1), false},
		{"same user, 13 MiB x3 unread, mail over 2.6 MiB", 1, []heldSpec{html(10<<20, 13<<20), html(10<<20, 13<<20), html(10<<20, 13<<20)}, 0, contentJSONNeed(3<<20, 1), true},
		{"two users at limit, third gets largest JSON", 2, []heldSpec{html(4<<20, 32<<20), js(9<<20, 72<<20)}, 9, contentJSONMax, false},
		{"two users at limit, third builds mail in 50k locations", 2, []heldSpec{html(4<<20, 32<<20), js(9<<20, 72<<20)}, 9, contentJSONNeed(1<<10, 50_000), false},
		{"two users at limit, third builds large mail in 20k locations", 2, []heldSpec{html(4<<20, 32<<20), js(9<<20, 72<<20)}, 9, contentJSONNeed(10<<20, 20_000), false},
		{"two users, 20 MiB x4 + 8 MiB each, third builds large mail in 50k locations", 2, []heldSpec{html(4<<20, 20<<20), html(4<<20, 20<<20), html(4<<20, 20<<20), html(4<<20, 20<<20), js(50<<10, 8<<20)}, 9, contentJSONNeed(10<<20, 50_000), false},
		{"two users at limit, third builds largest HTML", 2, []heldSpec{html(4<<20, 32<<20), js(9<<20, 72<<20)}, 9, contentHTMLNeed(10 << 20), false},
		{"two users, 20 MiB x4 each, third gets largest JSON", 2, []heldSpec{html(4<<20, 20<<20), html(4<<20, 20<<20), html(4<<20, 20<<20), html(4<<20, 20<<20)}, 9, contentJSONMax, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q := newContentQueue()
				ctx := t.Context()
				var held []*contentTurn
				for u := range c.users {
					for _, h := range c.leave {
						tr, err := q.enter(ctx, int64(u), h.need)
						if err != nil {
							t.Fatal(err)
						}
						tr.done(h.size)
						held = append(held, tr)
					}
				}

				askCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				got := make(chan *contentTurn, 1)
				errs := make(chan error, 1)
				go func() {
					tr, err := q.enter(askCtx, c.who, c.then)
					if err != nil {
						errs <- err
						return
					}
					got <- tr
				}()
				synctest.Wait()

				select {
				case tr := <-got:
					if c.wait {
						tr.leave()
						t.Fatalf("started at once, want wait")
					}
					tr.leave()
				default:
					if !c.wait {
						t.Fatalf("waited, want at once")
					}
					// Freeing one unread answer lets the waiting request proceed.
					held[0].leave()
					held = held[1:]
					synctest.Wait()
					select {
					case tr := <-got:
						tr.leave()
					default:
						t.Fatalf("still waiting after unread answer left")
					}
				}

				for _, h := range held {
					h.leave()
				}
				synctest.Wait()
				if q.held != 0 || q.building != 0 || len(q.users) != 0 {
					t.Fatalf("left behind: held=%d building=%d users=%d", q.held, q.building, len(q.users))
				}
			})
		})
	}
}

// TestContentQueueOversizedAnswer checks that an answer larger than its
// build reservation counts with its full size until
// it leaves, and returns all counts to 0 at the end.
func TestContentQueueOversizedAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newContentQueue()
		ctx := t.Context()

		var held []*contentTurn
		for u := range int64(2) {
			tr, err := q.enter(ctx, u, contentJSONMax)
			if err != nil {
				t.Fatal(err)
			}
			tr.done(190 << 20)
			held = append(held, tr)
		}
		if q.held != 380<<20 {
			t.Fatalf("q.held = %d, want %d", q.held, 380<<20)
		}

		// A third user asking for a small HTML view must wait because 380 MiB > 376 MiB.
		got := make(chan *contentTurn, 1)
		go func() {
			tr, err := q.enter(ctx, 9, contentHTMLNeed(1<<20))
			if err == nil {
				got <- tr
			}
		}()
		synctest.Wait()
		select {
		case tr := <-got:
			tr.leave()
			t.Fatal("third user started while oversized answers exceed contentTotal")
		default:
		}

		held[0].leave() // drops q.held from 380 MiB to 190 MiB
		synctest.Wait()
		select {
		case tr := <-got:
			tr.done(1 << 20)
			tr.leave()
		default:
			t.Fatal("third user did not start once total fell to 190 MiB")
		}

		held[1].leave()
		synctest.Wait()
		if q.held != 0 || q.building != 0 || len(q.users) != 0 || len(q.ring) != 0 {
			t.Fatalf("queue not empty at end: held=%d building=%d users=%d ring=%d",
				q.building, q.held, len(q.users), len(q.ring))
		}
	})
}

// TestContentQueueNoStarvation checks that a large JSON request lacking room
// in contentTotal is not passed over in favor of smaller HTML views that
// arrive later and would fit.
func TestContentQueueNoStarvation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q := newContentQueue()
		ctx := t.Context()

		// Hold 334 MiB across users 1, 2, 3 so 42 MiB remain in contentTotal (376 MiB).
		h1, err := q.enter(ctx, 1, contentHTMLMax)
		if err != nil {
			t.Fatal(err)
		}
		h1.done(30 << 20)
		h2, err := q.enter(ctx, 2, contentJSONMax)
		if err != nil {
			t.Fatal(err)
		}
		h2.done(152 << 20)
		h3, err := q.enter(ctx, 3, contentJSONMax)
		if err != nil {
			t.Fatal(err)
		}
		h3.done(152 << 20)

		launch := func(user, need int64) chan *contentTurn {
			ch := make(chan *contentTurn, 1)
			go func() {
				tr, err := q.enter(ctx, user, need)
				if err == nil {
					ch <- tr
				}
			}()
			synctest.Wait()
			return ch
		}

		// User 4 asks for 72 MiB (lacks room in 376 MiB total, fits in 104 MiB per user).
		u4 := launch(4, contentJSONMax)
		// Users 5 and 6 later ask for ~13 MiB HTML views (which would fit in 42 MiB).
		u5 := launch(5, contentHTMLNeed(1<<20))
		u6 := launch(6, contentHTMLNeed(1<<20))

		if len(u4) != 0 || len(u5) != 0 || len(u6) != 0 {
			t.Fatalf("granted while head lacks room: u4=%d u5=%d u6=%d", len(u4), len(u5), len(u6))
		}

		// Releasing h1 frees 30 MiB (leaving 72 MiB free): User 4 alone fits and starts first.
		h1.leave()
		synctest.Wait()
		if len(u4) != 1 || len(u5) != 0 || len(u6) != 0 {
			t.Fatalf("after freeing 30 MiB: u4=%d u5=%d u6=%d, want only u4", len(u4), len(u5), len(u6))
		}
		t4 := <-u4
		t4.done(1 << 20)
		t4.leave()
		synctest.Wait()

		if len(u5) != 1 || len(u6) != 1 {
			t.Fatalf("after u4 finished: u5=%d u6=%d, want both granted", len(u5), len(u6))
		}
		(<-u5).leave()
		(<-u6).leave()
		h2.leave()
		h3.leave()
		synctest.Wait()
		if q.held != 0 || q.building != 0 || len(q.users) != 0 {
			t.Fatalf("left behind: held=%d building=%d users=%d", q.held, q.building, len(q.users))
		}
	})
}

func repeatBytes(unit string, n int) string {
	if n <= 0 || len(unit) == 0 {
		return ""
	}
	return strings.Repeat(unit, max(n/len(unit), 1))
}

func testMessageJSONOf(raw string) messageJSON {
	m := mime.Parse(strings.NewReader(raw))
	d := store.MessageDetail{
		MessageSummary: store.MessageSummary{
			SHA256:  strings.Repeat("a", 64),
			Size:    int64(len(raw)),
			Subject: m.Subject,
			From:    m.From,
			SortAt:  time.Date(2026, 10, 5, 10, 0, 0, 0, time.UTC),
		},
		MessageID: "id@example.com",
	}
	return toMessageJSON(&d, m, store.Scope{Viewer: 1}, false)
}

// TestNeedCovers checks that contentHTMLNeed and contentJSONNeed cover the
// served HTML and the sized JSON buffer capacity across charsets, rewrites,
// repeated inline images, empty parts and full-size headers and bodies.
func TestNeedCovers(t *testing.T) {
	texts := map[string]string{
		"<": "<", "&": "&", "ctl": "\x01", "bad": "\xff", "bad(": "\xff(",
		"a(": "a(", "rel": "rel ", "url(": "url(", "url(a)": "url(a)", "2028": "\u2028",
		"cid": "cid:a ", "img": "<img src=cid:a>", "cp1252 euro": "\x80", "cp1252 euro(": "\x80(",
		"&lt": "&lt ", "p": "<p>a", "a<": "a<", "href": "<a href=x>",
		"utf16 <": "<\x00", "utf16 2028": "\x28\x20", "utf16 cjk": "\x00\x4e",
		"gb": "\xb0\xa1", "big5 two runes": "\x88\x62", "sjis kana": "\xb1", "koi8": "\xc1",
	}
	charsets := []string{"utf-8", "windows-1252", "utf-16le", "gb18030", "big5", "shift_jis", "koi8-r", "iso-2022-jp", "euc-kr"}

	check := func(name, raw string) {
		t.Helper()
		m := mime.Parse(strings.NewReader(raw))
		open := func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(raw)), nil }
		size := int64(len(raw))
		if m.HTML != "" {
			b, _, err := servedMailHTML(m.HTML, m.Parts, open, testAppHosts)
			if err != nil {
				t.Fatalf("HTML %s: %v", name, err)
			}
			need := contentHTMLNeed(size)
			if int64(len(b)) > need {
				t.Errorf("HTML %s: size %d served %d > need %d", name, size, len(b), need)
			}
		}
		out := testMessageJSONOf(raw)
		b, err := encodeMessageJSON(&out)
		if err != nil {
			t.Fatalf("JSON %s: %v", name, err)
		}
		need := contentJSONNeed(size, 0)
		if int64(cap(b)) > need {
			t.Errorf("JSON %s: size %d cap %d > need %d", name, size, cap(b), need)
		}
	}

	// Under -race, keep the full sweep up to 100 KiB and run only the hardest
	// expansions at 4 MiB so the package stays well within CI's timeout.
	hardAt4MiB := map[[2]string]bool{
		{"<", "utf-8"}:                  true,
		{"bad", "utf-8"}:                true,
		{"bad(", "utf-8"}:               true,
		{"url(", "utf-8"}:               true,
		{"rel", "utf-8"}:                true,
		{"cp1252 euro", "windows-1252"}: true,
		{"utf16 <", "utf-16le"}:         true,
	}

	for _, size := range []int{0, 5 << 10, 100 << 10, 4<<20 - 300} {
		for tn, u := range texts {
			for _, cs := range charsets {
				if size > 100<<10 {
					if raceEnabled {
						if !hardAt4MiB[[2]string{tn, cs}] {
							continue
						}
					} else if cs != "utf-8" && cs != "windows-1252" && !strings.HasPrefix(tn, "utf16") {
						continue
					}
				}
				body := repeatBytes(u, size)
				for _, w := range [][3]string{{"plain", "", ""}, {"html", "<style>", "</style>"}, {"html", "<a ", ">"}, {"html", "", ""}} {
					check(fmt.Sprintf("%s %s %v %d", tn, cs, w[0], size),
						"Content-Type: text/"+w[0]+"; charset="+cs+"\r\n\r\n"+w[1]+body+w[2])
				}
			}
		}
	}
	for _, u := range []string{"<", "\xff(", "url(a)"} {
		body := repeatBytes(u, 4<<20+300)
		check("truncated plain "+u, "Content-Type: text/plain; charset=utf-8\r\n\r\n"+body)
		check("truncated html "+u, "Content-Type: text/html; charset=utf-8\r\n\r\n<style>"+body+"</style>")
	}

	// Small inline image used as often as the text allows, including at 36 KiB.
	for _, size := range []int{0, 36 << 10, 512 << 10} {
		for _, img := range []int{10, 1 << 10, 30 << 10} {
			b64 := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("\x89", img)))
			check(fmt.Sprintf("images %d %d", size, img),
				"Content-Type: multipart/related; boundary=b\r\n\r\n--b\r\nContent-Type: text/html\r\n\r\n<p>"+
					repeatBytes("cid:a ", max(6, size))+
					"\r\n--b\r\nContent-Type: image/png\r\nContent-ID: <a>\r\nContent-Transfer-Encoding: base64\r\n\r\n"+
					b64+"\r\n--b--\r\n")
		}
	}

	// ~1.33 MiB of 3-byte cp1252 expansion (just under maxBody 4 MiB UTF-8)
	// combined with 10 MiB of repeated small inline images (~14.6 MiB served from ~1.42 MiB raw).
	check("cp1252 euro plus inline budget",
		"Content-Type: multipart/related; boundary=b\r\n\r\n--b\r\nContent-Type: text/html; charset=windows-1252\r\n\r\n"+
			strings.Repeat("<img src=cid:a>", 260)+strings.Repeat("\x80", 1_380_000)+
			"\r\n--b\r\nContent-Type: image/png\r\nContent-ID: <a>\r\nContent-Transfer-Encoding: 8bit\r\n\r\n"+
			strings.Repeat("\x89", 30<<10)+"\r\n--b--\r\n")

	// Tiny mail and many empty parts.
	check("minimal 1-byte", "\n")
	for _, k := range []int{1, 100, 1000, 1200} {
		check(fmt.Sprintf("parts %d", k),
			"Content-Type: multipart/mixed; boundary=1\n\n"+strings.Repeat("--1\n\n", k)+"--1--\n")
	}

	// Large address headers and all fields near their limits.
	check("addresses", "To: "+strings.Repeat("a<b@c>,\r\n ", 50000)+"a@b\r\n\r\nx")
	check("names", "To: "+strings.Repeat("\"&\"<b@c>,\r\n ", 50000)+"a@b\r\n\r\nx")
	bigHdr := strings.Repeat("<", 200<<10)
	check("msgtext",
		"Subject: "+bigHdr+"\r\nFrom: "+bigHdr+"\r\nTo: "+bigHdr+"\r\nCc: "+bigHdr+"\r\nDate: "+bigHdr+
			"\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n"+strings.Repeat("<", 4<<20-200))
	check("msgamp", "Content-Type: text/html; charset=utf-8\r\n\r\n"+strings.Repeat("&", 4<<20-200))
	check("msgattrs", "Content-Type: text/html; charset=utf-8\r\n\r\n<a "+distinctAttrs(4<<20-200)+">")

	// Largest message JSON without locations: root header up to 1 MiB, body text at
	// 4 MiB, 1,000 parts with part headers up to 4 MiB, and all detail fields
	// at their limits.
	var mb strings.Builder
	hdr2k := strings.Repeat("<", 2000)
	mb.WriteString("Subject: " + hdr2k + "\r\n")
	mb.WriteString("From: " + hdr2k + "\r\n")
	mb.WriteString("To: " + strings.Repeat("<", 512<<10) + "\r\n")
	mb.WriteString("Cc: " + strings.Repeat("<", 500<<10) + "\r\n")
	mb.WriteString("Date: " + strings.Repeat("<", 8080) + "\r\n")
	mb.WriteString("Content-Type: multipart/mixed; boundary=b\r\n\r\n")
	mb.WriteString("--b\r\n\r\n" + strings.Repeat("<", 4<<20) + "\r\n")
	partCID := strings.Repeat("&", 4184)
	mb.WriteString("--b\r\nContent-Type: text/html\r\nContent-Id: " + partCID + "\r\n\r\n<svg>\r\n")
	for range mime.MaxParts - 2 {
		mb.WriteString("--b\r\nContent-Id: " + partCID + "\r\n\r\n\r\n")
	}
	mb.WriteString("--b\r\n\r\n\r\n--b--\r\n")
	maxRaw := mb.String()
	check("maxjson", maxRaw)

	maxParsed := mime.Parse(strings.NewReader(maxRaw))
	t0 := time.Date(2026, 10, 5, 10, 20, 30, 123456789, time.FixedZone("CEST", 2*3600))
	maxDetail := store.MessageDetail{
		MessageSummary: store.MessageSummary{
			SHA256:        strings.Repeat("f", 64),
			Size:          int64(len(maxRaw)),
			Subject:       hdr2k,
			From:          hdr2k,
			SentAt:        &t0,
			SortAt:        t0,
			HasAttachment: true,
			Thread:        hdr2k,
		},
		MessageID:   hdr2k,
		InReplyTo:   strings.Repeat("<", 250),
		RetainUntil: &t0,
	}
	maxOut := toMessageJSON(&maxDetail, maxParsed, store.Scope{Viewer: 1}, true)
	if len(maxOut.Parts) != mime.MaxParts || len(maxOut.Text) != 4<<20 || !maxOut.HasHTML || !maxOut.RemoteImagesRefused || !maxOut.Truncated {
		t.Fatalf("max message JSON did not reach limits: parts=%d text=%d hasHTML=%v refused=%v truncated=%v",
			len(maxOut.Parts), len(maxOut.Text), maxOut.HasHTML, maxOut.RemoteImagesRefused, maxOut.Truncated)
	}
	maxJSONBytes, err := encodeMessageJSON(&maxOut)
	if err != nil {
		t.Fatalf("encode max message JSON: %v", err)
	}
	maxNeed := contentJSONNeed(int64(len(maxRaw)), 0)
	t.Logf("max message JSON: raw=%d (%.2f MiB) answer=%d (%.2f MiB) cap=%d (%.2f MiB) need=%d (%.2f MiB)",
		len(maxRaw), float64(len(maxRaw))/(1<<20),
		len(maxJSONBytes), float64(len(maxJSONBytes))/(1<<20),
		cap(maxJSONBytes), float64(cap(maxJSONBytes))/(1<<20),
		maxNeed, float64(maxNeed)/(1<<20))
	if int64(cap(maxJSONBytes)) > maxNeed {
		t.Errorf("max message JSON: cap %d > need %d", cap(maxJSONBytes), maxNeed)
	}
}

// TestJSONWorkMemory checks that the peak live heap during a JSON build of an
// HTML mail with many attributes at 1 MiB and 4 MiB stays within
// contentJSONNeed + 64 MiB.
func TestJSONWorkMemory(t *testing.T) {
	prevGC := debug.SetGCPercent(10)
	defer debug.SetGCPercent(prevGC)
	for _, bodySize := range []int{1 << 20, 4<<20 - 200} {
		t.Run(fmt.Sprintf("%dMiB", (bodySize+(1<<19))>>20), func(t *testing.T) {
			raw := "Content-Type: text/html; charset=utf-8\r\n\r\n<a " + distinctAttrs(bodySize) + ">x"
			runtime.GC()
			runtime.GC()
			base := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
			metrics.Read(base)
			baseBytes := base[0].Value.Uint64()

			var peak atomic.Uint64
			peak.Store(baseBytes)
			ready := make(chan struct{})
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() {
				defer close(done)
				s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
				close(ready)
				for {
					select {
					case <-stop:
						return
					default:
					}
					metrics.Read(s)
					if v := s[0].Value.Uint64(); v > peak.Load() {
						peak.Store(v)
					}
					runtime.Gosched()
				}
			}()
			<-ready

			out := testMessageJSONOf(raw)
			body, err := encodeMessageJSON(&out)
			close(stop)
			<-done
			if err != nil || len(body) == 0 {
				t.Fatalf("encodeMessageJSON: len=%d err=%v", len(body), err)
			}
			runtime.KeepAlive(raw)

			live := int64(peak.Load() - baseBytes)
			need := contentJSONNeed(int64(len(raw)), 1)
			limit := need + 64<<20
			if live > limit {
				t.Errorf("peak live heap %.1f MiB > reservation (%.1f MiB) + 64 MiB (%.1f MiB)",
					float64(live)/(1<<20), float64(need)/(1<<20), float64(limit)/(1<<20))
			}
		})
	}
}

// TestEncodeMessageJSON checks that encodeMessageJSON produces the exact
// bytes of encodeJSON plus newline, with one allocation of the answer buffer.
func TestEncodeMessageJSON(t *testing.T) {
	check := func(name string, m messageJSON) {
		t.Helper()
		wantRaw, err := encodeJSON(m)
		if err != nil {
			t.Fatalf("%s encodeJSON: %v", name, err)
		}
		want := append(wantRaw, '\n')
		capEst := messageJSONCap(&m)
		if len(want) > capEst {
			t.Errorf("%s: encoded len %d > messageJSONCap %d", name, len(want), capEst)
		}
		got, err := encodeMessageJSON(&m)
		if err != nil {
			t.Fatalf("%s encodeMessageJSON: %v", name, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: output differs from encodeJSON\n got %q\nwant %q", name, got, want)
		}
	}

	t0 := time.Date(2026, 10, 5, 10, 20, 30, 123456789, time.FixedZone("CEST", 2*3600))
	tEarly := time.Date(-5, 1, 1, 0, 0, 0, 0, time.UTC)
	tLate := time.Date(12000, 1, 1, 0, 0, 0, 0, time.UTC)
	owner := "owner<&\u2028>"
	held := true

	check("empty", messageJSON{
		summaryJSON: summaryJSON{ID: strings.Repeat("0", 64), SortAt: t0},
		Parts:       []partJSON{},
		Locations:   []locationJSON{},
	})

	allEscapes := "<>&\"\\\b\f\n\r\t\x00\x01\x1f\x7f\u2028\u2029ä€漢字😀\xff\xfe"
	check("all fields and escapes", messageJSON{
		summaryJSON: summaryJSON{
			ID:                strings.Repeat("f", 64),
			Size:              123456,
			Subject:           allEscapes,
			From:              allEscapes,
			SentAt:            &tEarly,
			SortAt:            tLate,
			Snippet:           "" + allEscapes + "",
			HasAttachment:     true,
			Thread:            allEscapes,
			Count:             42,
			Gone:              true,
			MatchedAttachment: &matchedAttachmentJSON{Part: 3, Filename: allEscapes},
		},
		MessageID: allEscapes,
		InReplyTo: allEscapes,
		To:        allEscapes,
		Cc:        allEscapes,
		DateRaw:   allEscapes,
		Text:      strings.Repeat(allEscapes, 20),
		HasHTML:   true,
		Truncated: true,
		Parts: []partJSON{
			{Index: 0, ContentType: "text/html", Size: 10, Inline: true},
			{Index: 1, ContentType: allEscapes, Filename: allEscapes, ContentID: allEscapes, Size: 99, Attachment: true},
		},
		Locations: []locationJSON{
			{
				Account: allEscapes, Owner: &owner, Folder: allEscapes, UID: 77,
				Flags: []string{`\Seen`, allEscapes}, InternalDate: &t0, Superseded: true,
				GoneAt: &t0, LastSeenAt: t0, Filled: true,
				Fill:   &locationFillJSON{ID: 1, Username: allEscapes, Host: allEscapes},
				Import: &locationImportJSON{ID: 2, Label: allEscapes},
				Envelope: &envelopeJSON{
					MailFrom: allEscapes, RcptTo: []string{allEscapes, "b@c"},
					ReceivedAt: t0, ClientIP: "192.0.2.1", HELO: allEscapes,
				},
				RetainUntil: &t0, OnHold: &held,
			},
		},
		RetainUntil:         &t0,
		OnHold:              &held,
		RemoteImagesRefused: true,
	})

	// Random strings with escapes.
	rng := rand.New(rand.NewPCG(42, 99))
	alphabet := []string{"a", "<", ">", "&", "\"", "\\", "\n", "\r", "\t", "\x01", "\x1b", "\u2028", "\u2029", "ä", "€", "😀", "\xff"}
	randStr := func(maxN int) string {
		var b strings.Builder
		for range rng.IntN(maxN) {
			b.WriteString(alphabet[rng.IntN(len(alphabet))])
		}
		return b.String()
	}
	for i := range 300 {
		m := messageJSON{
			summaryJSON: summaryJSON{
				ID: strings.Repeat("a", 64), Size: int64(i),
				Subject: randStr(30), From: randStr(30), SortAt: t0,
			},
			MessageID: randStr(20), InReplyTo: randStr(10),
			To: randStr(30), Cc: randStr(30), DateRaw: randStr(20),
			Text:      randStr(200),
			Parts:     []partJSON{{Index: 0, ContentType: randStr(15), Filename: randStr(15), ContentID: randStr(15)}},
			Locations: []locationJSON{{Account: randStr(15), Folder: randStr(15), Flags: []string{randStr(10)}, LastSeenAt: t0}},
		}
		check(fmt.Sprintf("rand-%d", i), m)
	}

	// Single allocation of the answer buffer for every escape category.
	for _, unit := range []string{"<", ">", "&", "\"", "\\", "\x01", "\u2028", "\u2029", "\xff"} {
		big := messageJSON{
			summaryJSON: summaryJSON{ID: strings.Repeat("b", 64), SortAt: t0},
			Text:        repeatBytes(unit, 256<<10),
			Parts:       []partJSON{},
			Locations:   []locationJSON{},
		}
		// Warm up jsontext encoder pool.
		_, _ = encodeMessageJSON(&big)
		var got []byte
		alloc := allocatedBytes(func() {
			var err error
			got, err = encodeMessageJSON(&big)
			if err != nil {
				t.Fatal(err)
			}
		})
		if len(got) > messageJSONCap(&big) {
			t.Errorf("escape %q: len %d > estimated cap %d", unit, len(got), messageJSONCap(&big))
		}
		// One allocation of cap(got) bytes plus small MarshalJSON time buffers;
		// any buffer growth reallocation would add at least another ~256 KiB..1.5 MiB.
		if alloc > uint64(cap(got))+32<<10 {
			t.Errorf("escape %q: allocated %d bytes for answer cap %d (buffer reallocated)", unit, alloc, cap(got))
		}
	}
}

type blockingWriter struct {
	header        http.Header
	status        int
	written       int
	body          bytes.Buffer
	writing, free chan struct{}
	once          sync.Once
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		header:  http.Header{},
		writing: make(chan struct{}),
		free:    make(chan struct{}),
	}
}

func (b *blockingWriter) Header() http.Header { return b.header }
func (b *blockingWriter) WriteHeader(code int) {
	if b.status == 0 {
		b.status = code
	}
}
func (b *blockingWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	b.once.Do(func() {
		b.written = len(p)
		close(b.writing)
	})
	<-b.free
	return b.body.Write(p)
}

// TestContentHandlers checks through the real handlers that /api/messages/{sha}
// and /api/messages/{sha}/html wait in contentQueue under the real user IDs
// with contentJSONNeed / contentHTMLNeed before opening the stored file, and
// that the build place is released before the answer is written while each
// user's held count equals its answer's size.
func TestContentHandlers(t *testing.T) {
	f := newAPIFixture(t)
	ctx := context.Background()
	rich := f.ids["rich"]
	q := f.server.contentQueue

	testerUser, err := f.st.GetUserByName(ctx, "tester")
	if err != nil {
		t.Fatal(err)
	}
	otherUser, otherCookie := sessionFor(t, f.st, "other")
	if testerUser.ID <= 0 || otherUser.ID <= 0 || testerUser.ID == otherUser.ID {
		t.Fatalf("unexpected user IDs: tester=%d other=%d", testerUser.ID, otherUser.ID)
	}
	bobAcc, err := accountByName(f.st, "bob")
	if err != nil {
		t.Fatal(err)
	}
	// Give tester two locations of rich (alice/INBOX and alice/Archive) and
	// other one location (bob/INBOX).
	f.addMessage("alice", "Archive", "rich", msgRich, 1)
	f.addMessage("bob", "INBOX", "rich", msgRich, 2)
	if err := f.st.SetAccountOwner(ctx, bobAcc.Ref(), otherUser.ID, false); err != nil {
		t.Fatal(err)
	}

	scTester, err := f.st.ViewerScope(ctx, testerUser.ID)
	if err != nil {
		t.Fatal(err)
	}
	dTester, err := f.st.GetMessageDetail(ctx, scTester, rich)
	if err != nil {
		t.Fatal(err)
	}
	scOther, err := f.st.ViewerScope(ctx, otherUser.ID)
	if err != nil {
		t.Fatal(err)
	}
	dOther, err := f.st.GetMessageDetail(ctx, scOther, rich)
	if err != nil {
		t.Fatal(err)
	}

	// Hold both build places in the server's contentQueue.
	h1, err := q.enter(ctx, 901, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := q.enter(ctx, 902, 1<<20)
	if err != nil {
		h1.leave()
		t.Fatal(err)
	}

	// Move both users' stored message files aside while the queue is held: if
	// either handler parses before entering the queue, it fails immediately
	// with 500 instead of waiting for its turn.
	var blobPaths []string
	for _, storeID := range []int64{dTester.Store, dOther.Store} {
		p := filepath.Join(f.blobs.Root(), filepath.FromSlash(blobstore.RelPathIn(storeID, rich)))
		if !slices.Contains(blobPaths, p) {
			if err := os.Rename(p, p+".aside"); err != nil {
				for _, moved := range blobPaths {
					_ = os.Rename(moved+".aside", moved)
				}
				h1.leave()
				h2.leave()
				t.Fatal(err)
			}
			blobPaths = append(blobPaths, p)
		}
	}
	restored := false
	restoreBlobs := func() error {
		if restored {
			return nil
		}
		var firstErr error
		for _, p := range blobPaths {
			if err := os.Rename(p+".aside", p); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		restored = true
		return firstErr
	}

	type res struct {
		status int
		body   string
		err    error
	}
	call := func(path, cookie string) <-chan res {
		ch := make(chan res, 1)
		go func() {
			req, _ := http.NewRequest("GET", f.srv.URL+path, nil)
			if cookie != "" {
				req.AddCookie(&http.Cookie{Name: cookieName, Value: cookie})
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				ch <- res{err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- res{status: resp.StatusCode, body: string(b), err: rerr}
		}()
		return ch
	}

	jsonCh := call("/api/messages/"+rich, "")
	htmlCh := call("/api/messages/"+rich+"/html", otherCookie)
	var jsonRes, htmlRes res
	var gotJSON, gotHTML bool
	finishWaiting := sync.OnceFunc(func() {
		_ = restoreBlobs()
		h1.leave()
		h2.leave()
		if !gotJSON {
			jsonRes = <-jsonCh
		}
		if !gotHTML {
			htmlRes = <-htmlCh
		}
	})
	defer finishWaiting()

	deadline := time.Now().Add(testwait.Limit(t))
	for {
		select {
		case r := <-jsonCh:
			gotJSON = true
			t.Fatalf("message JSON answered while queue held: %+v", r)
		case r := <-htmlCh:
			gotHTML = true
			t.Fatalf("message HTML answered while queue held: %+v", r)
		default:
		}
		q.mu.Lock()
		n := 0
		for _, u := range q.ring {
			n += len(u.waiting)
		}
		q.mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for 2 queued requests (got %d)", n)
		}
		runtime.Gosched()
	}

	q.mu.Lock()
	var testerWaitCount, otherWaitCount int
	var testerWaitNeed, otherWaitNeed int64
	if u := q.users[testerUser.ID]; u != nil {
		testerWaitCount = len(u.waiting)
		if testerWaitCount == 1 {
			testerWaitNeed = u.waiting[0].need
		}
	}
	if u := q.users[otherUser.ID]; u != nil {
		otherWaitCount = len(u.waiting)
		if otherWaitCount == 1 {
			otherWaitNeed = u.waiting[0].need
		}
	}
	q.mu.Unlock()

	wantJSONNeed := contentJSONNeed(dTester.Size, len(dTester.Locations))
	wantHTMLNeed := contentHTMLNeed(dOther.Size)
	if testerWaitCount != 1 || testerWaitNeed != wantJSONNeed {
		t.Fatalf("waiting JSON turn for user %d: count=%d need=%d, want count=1 need=%d",
			testerUser.ID, testerWaitCount, testerWaitNeed, wantJSONNeed)
	}
	if otherWaitCount != 1 || otherWaitNeed != wantHTMLNeed {
		t.Fatalf("waiting HTML turn for user %d: count=%d need=%d, want count=1 need=%d",
			otherUser.ID, otherWaitCount, otherWaitNeed, wantHTMLNeed)
	}

	// Restore the blob files and release the two held build places.
	if err := restoreBlobs(); err != nil {
		t.Fatal(err)
	}
	finishWaiting()

	if r := jsonRes; r.err != nil || r.status != http.StatusOK || !strings.Contains(r.body, "Vertrag.pdf") {
		t.Fatalf("message JSON after wait: status=%d err=%v body=%.120q", r.status, r.err, r.body)
	}
	if r := htmlRes; r.err != nil || r.status != http.StatusOK || !strings.Contains(r.body, "Hier das Logo") {
		t.Fatalf("message HTML after wait: status=%d err=%v body=%.120q", r.status, r.err, r.body)
	}

	// Now verify the build place is freed BEFORE the answer is written:
	// two slow clients block inside Write for both /api/messages/{sha} and /html.
	w1, w2 := newBlockingWriter(), newBlockingWriter()
	done1, done2 := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done1)
		req := httptest.NewRequest("GET", "http://127.0.0.1/api/messages/"+rich, nil)
		f.srv.Config.Handler.ServeHTTP(w1, req)
	}()
	go func() {
		defer close(done2)
		req := httptest.NewRequest("GET", "http://127.0.0.1/api/messages/"+rich+"/html", nil)
		req.AddCookie(&http.Cookie{Name: cookieName, Value: otherCookie})
		f.srv.Config.Handler.ServeHTTP(w2, req)
	}()
	<-w1.writing
	<-w2.writing
	unblockWrites := sync.OnceFunc(func() {
		close(w1.free)
		close(w2.free)
		<-done1
		<-done2
	})
	defer unblockWrites()

	q.mu.Lock()
	buildingDuringWrite := q.building
	heldDuringWrite := q.held
	usersDuringWrite := len(q.users)
	var testerHeld, otherHeld int64
	_, hasTester := q.users[testerUser.ID]
	if hasTester {
		testerHeld = q.users[testerUser.ID].held
	}
	_, hasOther := q.users[otherUser.ID]
	if hasOther {
		otherHeld = q.users[otherUser.ID].held
	}
	q.mu.Unlock()

	if buildingDuringWrite != 0 {
		t.Fatalf("q.building = %d during Write, want 0 (build place must be free before writing)", buildingDuringWrite)
	}
	if usersDuringWrite != 2 || !hasTester || !hasOther {
		t.Fatalf("q.users during Write: len=%d hasTester(%d)=%v hasOther(%d)=%v, want 2 entries under real user IDs",
			usersDuringWrite, testerUser.ID, hasTester, otherUser.ID, hasOther)
	}
	jsonBodyLen := int64(w1.written)
	htmlBodyLen := int64(w2.written)
	if jsonBodyLen <= 1 || testerHeld < jsonBodyLen {
		t.Fatalf("JSON user %d held = %d during Write, want >= answer len %d",
			testerUser.ID, testerHeld, jsonBodyLen)
	}
	if htmlBodyLen <= 1 || otherHeld != htmlBodyLen {
		t.Fatalf("HTML user %d held = %d during Write, want == answer len %d",
			otherUser.ID, otherHeld, htmlBodyLen)
	}
	if heldDuringWrite != testerHeld+otherHeld {
		t.Fatalf("q.held = %d during Write, want %d", heldDuringWrite, testerHeld+otherHeld)
	}

	// While both slow clients are mid-write, new requests still build and answer at once.
	if resp := f.get("/api/messages/" + rich + "/html"); resp.StatusCode != http.StatusOK {
		t.Errorf("concurrent /html while two writes blocked: status %d", resp.StatusCode)
	}
	if resp := f.get("/api/messages/" + rich); resp.StatusCode != http.StatusOK {
		t.Errorf("concurrent JSON while two writes blocked: status %d", resp.StatusCode)
	}

	unblockWrites()
	if int64(w1.body.Len()) != jsonBodyLen || int64(w2.body.Len()) != htmlBodyLen {
		t.Fatalf("full written lengths (%d, %d) != first Write lengths (%d, %d)",
			w1.body.Len(), w2.body.Len(), jsonBodyLen, htmlBodyLen)
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.building != 0 || q.held != 0 || len(q.users) != 0 {
		t.Fatalf("queue not empty after writes finished: building=%d held=%d users=%d",
			q.building, q.held, len(q.users))
	}
}

// TestContentWriteDeadline checks over a real http.Server connection on the
// clock of testing/synctest that a request whose turn comes after WriteTimeout
// is still answered both with the mail and with an error, and that a build
// finishing after WriteTimeout is still answered with the mail.
func TestContentWriteDeadline(t *testing.T) {
	tempDir := t.TempDir()
	blobs, err := blobstore.New(tempDir)
	if err != nil {
		t.Fatal(err)
	}
	raw := "Subject: deadline\r\nFrom: a@example.com\r\nContent-Type: text/plain; charset=utf-8\r\n\r\n" +
		strings.Repeat("Hello deadline.\r\n", 1000)
	putRes, _, err := blobs.Put(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	goodSHA := putRes.SHA256
	missingSHA := strings.Repeat("e", 64)

	synctest.Test(t, func(t *testing.T) {
		s := &Server{
			blobs:        blobs,
			log:          slog.New(slog.DiscardHandler),
			contentQueue: newContentQueue(),
		}
		ln := make(pipeListener)
		srv := newHTTPServer("", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			user, _ := strconv.ParseInt(r.Header.Get("X-User"), 10, 64)
			sha := strings.TrimPrefix(r.URL.Path, "/")
			r = r.WithContext(context.WithValue(r.Context(), sessionKey{}, &store.Session{UserID: user}))
			d := store.MessageDetail{
				MessageSummary: store.MessageSummary{
					SHA256: sha,
					Size:   int64(len(raw)),
					SortAt: time.Date(2026, 10, 5, 10, 0, 0, 0, time.UTC),
				},
			}
			s.contentTurn(w, r, contentJSONNeed(d.Size, 1), func() (int64, func()) {
				m, err := s.parseStored(0, sha)
				if err != nil {
					return 0, func() { s.fail(w, r, http.StatusInternalServerError, "cannot read message", err) }
				}
				out := toMessageJSON(&d, m, store.Scope{Viewer: user}, false)
				body, err := encodeMessageJSON(&out)
				if err != nil {
					return 0, func() { s.fail(w, r, http.StatusInternalServerError, "internal error", err) }
				}
				return int64(cap(body)), func() { s.writeRawJSON(w, http.StatusOK, body) }
			})
		}))
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Serve(ln)
		}()
		transport := &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				a, b := net.Pipe()
				select {
				case ln <- b:
					return a, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}
		client := &http.Client{Transport: transport}
		defer func() {
			transport.CloseIdleConnections()
			_ = srv.Close()
			<-done
		}()

		type result struct {
			status int
			body   string
			err    error
		}
		ask := func(user int64, sha string) <-chan result {
			ch := make(chan result, 1)
			go func() {
				req, _ := http.NewRequestWithContext(t.Context(), "GET", "http://archive/"+sha, nil)
				req.Header.Set("X-User", strconv.FormatInt(user, 10))
				resp, err := client.Do(req)
				if err != nil {
					ch <- result{err: err}
					return
				}
				b, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				ch <- result{status: resp.StatusCode, body: string(b), err: rerr}
			}()
			synctest.Wait()
			return ch
		}

		// 1. Hold both build places past WriteTimeout; then answer one with mail and one with an error.
		h1, _ := s.contentQueue.enter(t.Context(), 100, 1<<20)
		h2, _ := s.contentQueue.enter(t.Context(), 101, 1<<20)
		mailAfterWait := ask(1, goodSHA)
		errAfterWait := ask(2, missingSHA)

		time.Sleep(writeTimeout + time.Minute)
		synctest.Wait()
		h1.leave()
		h2.leave()
		synctest.Wait()

		if r := <-mailAfterWait; r.err != nil || r.status != http.StatusOK || !strings.Contains(r.body, "Hello deadline.") {
			t.Fatalf("mail after queue wait > WriteTimeout: status=%d err=%v body=%.100q", r.status, r.err, r.body)
		}
		if r := <-errAfterWait; r.err != nil || r.status != http.StatusInternalServerError || !strings.Contains(r.body, "cannot read message") {
			t.Fatalf("error after queue wait > WriteTimeout: status=%d err=%v body=%.100q", r.status, r.err, r.body)
		}

		// 2. Build itself takes longer than WriteTimeout; second reset keeps the write alive.
		s.beforeContentBuild = func() {
			time.Sleep(writeTimeout + time.Minute)
		}
		slowBuild := ask(3, goodSHA)
		synctest.Wait()
		if r := <-slowBuild; r.err != nil || r.status != http.StatusOK || !strings.Contains(r.body, "Hello deadline.") {
			t.Fatalf("mail after build > WriteTimeout: status=%d err=%v body=%.100q", r.status, r.err, r.body)
		}
	})
}

// TestStreamMessagePart checks that handleMessagePart streams parts with
// identical headers and bytes, answers 404/500 as before on missing, corrupt
// or oversized parts without writing an audit entry, stays below 8 MiB
// allocated for a 64 MiB part, and aborts the connection if the second pass
// fails or changes size so a cut-off download never looks complete.
func TestStreamMessagePart(t *testing.T) {
	f := newAPIFixture(t)

	// 1. Empty part, inline image and attachment headers and bytes.
	emptyMail := crlf("Message-ID: <empty-part@x>\nFrom: a@example.com\nSubject: empty\nDate: Fri, 9 Oct 2026 10:00:00 +0000\n" +
		"Content-Type: multipart/mixed; boundary=b\n\n" +
		"--b\nContent-Type: application/octet-stream\nContent-Disposition: attachment; filename=\"zero.bin\"\n\n" +
		"--b\nContent-Type: image/png\nContent-Disposition: inline; filename=\"dot.png\"\nContent-Transfer-Encoding: base64\n\niVBORw0KGgo=\n" +
		"--b--\n")
	f.addMessage("alice", "INBOX", "empty-part", emptyMail, 20)

	resp0 := f.get("/api/messages/" + f.ids["empty-part"] + "/parts/0")
	b0, err := io.ReadAll(resp0.Body)
	if err != nil || resp0.StatusCode != http.StatusOK || len(b0) != 0 ||
		resp0.Header.Get("Content-Length") != "0" ||
		resp0.Header.Get("Content-Type") != "application/octet-stream" ||
		!strings.HasPrefix(resp0.Header.Get("Content-Disposition"), "attachment") ||
		resp0.Header.Get("Content-Security-Policy") != "default-src 'none'; sandbox" ||
		resp0.Header.Get("Cache-Control") != "no-store" ||
		resp0.Header.Get("Cross-Origin-Resource-Policy") != "same-origin" {
		t.Fatalf("empty part: status=%d err=%v len=%d headers=%v", resp0.StatusCode, err, len(b0), resp0.Header)
	}

	resp1 := f.get("/api/messages/" + f.ids["empty-part"] + "/parts/1")
	b1, err := io.ReadAll(resp1.Body)
	if err != nil || resp1.StatusCode != http.StatusOK || !bytes.Equal(b1, []byte("\x89PNG\r\n\x1a\n")) ||
		resp1.Header.Get("Content-Length") != "8" ||
		resp1.Header.Get("Content-Type") != "image/png" ||
		!strings.HasPrefix(resp1.Header.Get("Content-Disposition"), "inline") {
		t.Fatalf("inline png part: status=%d err=%v body=%q headers=%v", resp1.StatusCode, err, b1, resp1.Header)
	}

	// 2. Corrupt base64 (after valid initial lines) and oversized (> 64 MiB) parts answer 500 with no audit entry.
	line57 := strings.Repeat("QUJD", 19) + "\r\n" // 57 decoded bytes ("ABC" * 19)
	corruptRaw := "Message-ID: <corrupt-part@x>\r\nFrom: a@example.com\r\nSubject: corrupt\r\n" +
		"Content-Type: multipart/mixed; boundary=b\r\n\r\n" +
		"--b\r\nContent-Type: application/zip\r\nContent-Disposition: attachment; filename=\"bad.zip\"\r\nContent-Transfer-Encoding: base64\r\n\r\n" +
		strings.Repeat(line57, 400) + "!!!not-base64!!!\r\n--b--\r\n"
	f.addMessage("alice", "INBOX", "corrupt-part", corruptRaw, 21)

	beforeAudit := len(auditLog(t, f.st))
	respCorrupt := f.get("/api/messages/" + f.ids["corrupt-part"] + "/parts/0")
	bodyCorrupt, err := io.ReadAll(respCorrupt.Body)
	if err != nil || respCorrupt.StatusCode != http.StatusInternalServerError || !strings.Contains(string(bodyCorrupt), "cannot read part") {
		t.Fatalf("corrupt part: status=%d err=%v body=%q", respCorrupt.StatusCode, err, bodyCorrupt)
	}
	if entries := newEntries(t, f.st, beforeAudit); len(entries) != 0 {
		t.Fatalf("corrupt part wrote audit entry: %+v", entries)
	}

	// Build a 64 MiB exact part and a 64 MiB + 3 bytes oversized part.
	// 64 MiB = 67,108,864 bytes. 67,108,864 = 1,177,348 * 57 + 28.
	const fullLines = (64 << 20) / 57
	const remBytes = (64 << 20) - fullLines*57 // 28 bytes
	tailExact := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("Z"), remBytes)) + "\r\n"
	tailOver := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("Z"), remBytes+1)) + "\r\n"
	partPrefix := "Message-ID: <big-part@x>\r\nFrom: a@example.com\r\nSubject: big\r\n" +
		"Content-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"big.bin\"\r\nContent-Transfer-Encoding: base64\r\n\r\n"
	base64Body := strings.Repeat(line57, fullLines)

	f.addMessage("alice", "INBOX", "part-over", partPrefix+base64Body+tailOver, 22)
	shaOver := f.ids["part-over"]
	beforeAudit = len(auditLog(t, f.st))
	respOver := f.get("/api/messages/" + shaOver + "/parts/0")
	bodyOver, err := io.ReadAll(respOver.Body)
	if err != nil || respOver.StatusCode != http.StatusInternalServerError || !strings.Contains(string(bodyOver), "cannot read part") {
		t.Fatalf("oversized part: status=%d err=%v body=%q", respOver.StatusCode, err, bodyOver)
	}
	if entries := newEntries(t, f.st, beforeAudit); len(entries) != 0 {
		t.Fatalf("oversized part wrote audit entry: %+v", entries)
	}

	// 3. 64 MiB exact part streams with < 8 MiB total allocated bytes and matching SHA-256.
	f.addMessage("alice", "INBOX", "part-64", partPrefix+base64Body+tailExact, 23)
	sha64 := f.ids["part-64"]
	wantHash := sha256.New()
	chunk57 := bytes.Repeat([]byte("ABC"), 19)
	for range fullLines {
		wantHash.Write(chunk57)
	}
	wantHash.Write(bytes.Repeat([]byte("Z"), remBytes))
	wantSum := wantHash.Sum(nil)

	copyBuf := make([]byte, 32<<10)
	gotHash := sha256.New()
	var copied int64
	alloc := allocatedBytes(func() {
		req, _ := http.NewRequest("GET", f.srv.URL+"/api/messages/"+sha64+"/parts/0", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK || resp.ContentLength != 64<<20 {
			t.Fatalf("64 MiB part: status=%d content-length=%d", resp.StatusCode, resp.ContentLength)
		}
		copied, err = io.CopyBuffer(gotHash, resp.Body, copyBuf)
		if err != nil {
			t.Fatalf("read 64 MiB part: %v", err)
		}
	})
	if copied != 64<<20 || !bytes.Equal(gotHash.Sum(nil), wantSum) {
		t.Fatalf("64 MiB part: copied=%d hash match=%v", copied, bytes.Equal(gotHash.Sum(nil), wantSum))
	}
	if alloc >= 8<<20 {
		t.Errorf("64 MiB part allocated %.2f MiB, want < 8 MiB", float64(alloc)/(1<<20))
	}

	// 4. Second-pass failure (corrupt, truncated, shorter, empty, or grown on disk between passes) aborts the connection.
	midHdr := "Message-ID: <mid-fail@x>\r\nFrom: a@example.com\r\nSubject: mid\r\n" +
		"Content-Type: application/octet-stream\r\nContent-Disposition: attachment; filename=\"mid.bin\"\r\nContent-Transfer-Encoding: base64\r\n\r\n"
	validMid := midHdr + strings.Repeat(line57, 2000)
	f.addMessage("alice", "INBOX", "part-mid", validMid, 24)
	shaMid := f.ids["part-mid"]
	midKey := storetest.KeyOf(t, f.st, shaMid)
	midPath := filepath.Join(f.blobs.Root(), filepath.FromSlash(blobstore.RelPathIn(midKey.Store, shaMid)))

	for _, tc := range []struct {
		name   string
		mutate string
	}{
		{"corrupt in second pass", midHdr + strings.Repeat(line57, 1000) + "!!!corrupt-second-pass!!!\r\n"},
		{"truncated in second pass", validMid[:len(validMid)/2]},
		{"shorter in second pass", midHdr + strings.Repeat(line57, 1000)},
		{"empty in second pass", midHdr},
		{"grown in second pass", validMid + strings.Repeat(line57, 100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(midPath, []byte(validMid), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				f.server.beforePartStream = nil
				_ = os.WriteFile(midPath, []byte(validMid), 0o600)
			})
			f.server.beforePartStream = func() {
				_ = os.WriteFile(midPath, []byte(tc.mutate), 0o600)
			}
			req, _ := http.NewRequest("GET", f.srv.URL+"/api/messages/"+shaMid+"/parts/0", nil)
			resp, err := http.DefaultClient.Do(req)
			if err == nil {
				got, rerr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if rerr == nil {
					t.Fatalf("%s: download looked complete (%d bytes, status %d)", tc.name, len(got), resp.StatusCode)
				}
			}
		})
	}
}

// pastGate is a server with the routes of s, but without the answer gate, which
// lets in one large answer per user: so several requests of a user meet in
// the content queue.
func pastGate(t *testing.T, s *Server) (url string) {
	t.Helper()
	srv := httptest.NewServer(unbounded(s))
	t.Cleanup(srv.Close)
	return srv.URL
}

func waitQueueWaiting(t *testing.T, q *contentQueue, want int) {
	t.Helper()
	deadline := time.Now().Add(testwait.Limit(t))
	for {
		q.mu.Lock()
		n := 0
		for _, u := range q.ring {
			n += len(u.waiting)
		}
		q.mu.Unlock()
		if n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d queued requests (got %d)", want, n)
		}
		runtime.Gosched()
	}
}

func liveHeapBytes() uint64 {
	runtime.GC()
	runtime.GC()
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func peakLiveHeap(fn func()) (peakDelta, totalAlloc uint64) {
	prevGC := debug.SetGCPercent(10)
	defer debug.SetGCPercent(prevGC)
	base := liveHeapBytes()
	var peak atomic.Uint64
	peak.Store(base)
	ready := make(chan struct{})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		close(ready)
		for {
			select {
			case <-stop:
				return
			default:
			}
			metrics.Read(s)
			if v := s[0].Value.Uint64(); v > peak.Load() {
				peak.Store(v)
			}
			runtime.Gosched()
		}
	}()
	<-ready
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	fn()
	runtime.ReadMemStats(&m1)
	close(stop)
	<-done
	s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(s)
	if v := s[0].Value.Uint64(); v > peak.Load() {
		peak.Store(v)
	}
	var delta uint64
	if p := peak.Load(); p > base {
		delta = p - base
	}
	return delta, m1.TotalAlloc - m0.TotalAlloc
}

func procStatusLine(prefix string) string {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return "n/a"
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, prefix) {
			return strings.TrimSpace(line)
		}
	}
	return "n/a"
}

// seedExtraLocations adds extra copies of sha in accountKey/folder (on top
// of any existing location) in one SQL statement.
func seedExtraLocations(t *testing.T, dbURL string, accountID int64, folder, sha string, extra int) int64 {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var storeID, folderID int64
	if err := conn.QueryRow(ctx, `SELECT a.store_id, f.id FROM accounts a JOIN folders f ON f.account_id = a.id WHERE a.id = $1 AND f.name = $2`,
		accountID, folder).Scan(&storeID, &folderID); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"SET session_replication_role = replica"} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, `INSERT INTO message_locations (message_sha256, store_id, folder_id, uidvalidity, uid, flags, internal_date, attachment_text_ok)
		SELECT $1, $2, $3, 1, (SELECT coalesce(max(uid), 0) FROM message_locations) + i, ARRAY['\Seen'], timestamptz '2026-10-08 10:00:00Z', true
		FROM generate_series(1, $4::int) i`, sha, storeID, folderID, extra); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "RESET session_replication_role"); err != nil {
		t.Fatal(err)
	}
	return folderID
}

// TestLocationNeedAndMemory measures the memory of a message in 20,000 shared
// IMAP locations (loaded rows, JSON structures and encoded answer; the first
// 1,000 locations are loaded), checks that contentJSONNeed
// covers that JSON build and caps at contentJSONMax for larger counts while
// the HTML build loads no locations, queues 100 concurrent requests to check
// pre-queue memory and reservations, and then cancels 88 and completes 12 (6
// JSON and 6 HTML) within contentTotal.
func TestLocationNeedAndMemory(t *testing.T) {
	const locCount, listed = 20_000, 1000 // of them an answer lists the first
	w := newShareWorld(t)
	url := pastGate(t, w.server)
	ctx := context.Background()
	w.user("owner", false)
	readers := make([]string, 10)
	for i := range readers {
		name := fmt.Sprintf("reader%d", i)
		readers[i] = name
		w.user(name, false)
	}
	acc := w.account("owner", "info")
	for _, name := range readers {
		w.share("owner/info", name)
	}
	smallRaw := "Subject: tiny\r\nFrom: a@b.test\r\nDate: Thu, 8 Oct 2026 10:00:00 +0000\r\nContent-Type: text/html\r\n\r\n<p>hi</p>\r\n"
	w.put("owner/info", "INBOX", "tiny20k", smallRaw)
	sha := w.ids["tiny20k"]
	seedExtraLocations(t, w.dbURL, acc.ID, "INBOX", sha, locCount-1)

	sc, err := w.st.ViewerScope(ctx, w.users[readers[0]].ID)
	if err != nil {
		t.Fatal(err)
	}
	access, err := w.st.GetMessageAccess(ctx, sc, sha)
	if err != nil || access.Locations != locCount {
		t.Fatalf("GetMessageAccess: %+v %v", access, err)
	}

	// Measure stage by stage on 20,000 shared IMAP locations.
	var d *store.MessageDetail
	base0 := liveHeapBytes()
	detailPeak, detailAlloc := peakLiveHeap(func() {
		var derr error
		d, derr = w.st.GetMessageDetail(ctx, sc, sha)
		if derr != nil {
			t.Fatal(derr)
		}
	})
	afterDetail := liveHeapBytes()
	retainedDetail := afterDetail - min(afterDetail, base0)
	if len(d.Locations) != listed || d.LocationsTotal != locCount {
		t.Fatalf("loaded %d of %d locations, want %d of %d", len(d.Locations), d.LocationsTotal, listed, locCount)
	}

	parsed, err := w.server.parseStored(d.Store, sha)
	if err != nil {
		t.Fatal(err)
	}
	var out messageJSON
	jsonStructAlloc := allocatedBytes(func() {
		out = toMessageJSON(d, parsed, sc, false)
	})
	runtime.KeepAlive(d)
	d = nil
	parsed = nil
	afterStruct := liveHeapBytes()
	retainedStruct := afterStruct - min(afterStruct, base0)

	var encoded []byte
	encodeAlloc := allocatedBytes(func() {
		var eerr error
		encoded, eerr = encodeMessageJSON(&out)
		if eerr != nil {
			t.Fatal(eerr)
		}
	})
	runtime.KeepAlive(out)

	t.Logf("20,000 shared IMAP locations (raw=%d B): detail peak=%.2f MiB (%.0f B/loc) retained=%.2f MiB (%.0f B/loc) alloc=%.2f MiB (%.0f B/loc); "+
		"toMessageJSON alloc=%.2f MiB (%.0f B/loc) retained(structs+strings)=%.2f MiB (%.0f B/loc); "+
		"encoded len=%.2f MiB (%.0f B/loc) cap=%.2f MiB (%.0f B/loc) alloc=%.2f MiB",
		access.Size,
		float64(detailPeak)/(1<<20), float64(detailPeak)/listed,
		float64(retainedDetail)/(1<<20), float64(retainedDetail)/listed,
		float64(detailAlloc)/(1<<20), float64(detailAlloc)/listed,
		float64(jsonStructAlloc)/(1<<20), float64(jsonStructAlloc)/listed,
		float64(retainedStruct)/(1<<20), float64(retainedStruct)/listed,
		float64(len(encoded))/(1<<20), float64(len(encoded))/listed,
		float64(cap(encoded))/(1<<20), float64(cap(encoded))/listed,
		float64(encodeAlloc)/(1<<20))
	encoded = nil
	out = messageJSON{}

	// Measure one complete JSON build and one complete HTML build.
	var bodyCap int
	fullJSONPeak, fullJSONAlloc := peakLiveHeap(func() {
		d2, err := w.st.GetMessageDetail(ctx, sc, sha)
		if err != nil {
			t.Fatal(err)
		}
		m2, err := w.server.parseStored(d2.Store, sha)
		if err != nil {
			t.Fatal(err)
		}
		o2 := toMessageJSON(d2, m2, sc, false)
		d2 = nil
		b2, err := encodeMessageJSON(&o2)
		if err != nil {
			t.Fatal(err)
		}
		bodyCap = cap(b2)
		runtime.KeepAlive(b2)
	})

	var htmlLen int
	fullHTMLPeak, fullHTMLAlloc := peakLiveHeap(func() {
		a2, err := w.st.GetMessageAccess(ctx, sc, sha)
		if err != nil {
			t.Fatal(err)
		}
		e := store.SelfEntry(store.ActorSession, "message.html")
		viaAccountIDs(e, sc, a2.AccountIDs)
		stID := a2.Store
		a2.AccountIDs = nil
		m2, err := w.server.parseStored(stID, sha)
		if err != nil {
			t.Fatal(err)
		}
		b2, _, err := servedMailHTML(m2.HTML, m2.Parts, func() (io.ReadCloser, error) { return w.blobs.OpenMessageIn(stID, sha) }, testAppHosts)
		if err != nil {
			t.Fatal(err)
		}
		htmlLen = len(b2)
		runtime.KeepAlive(b2)
	})

	jsonNeed := contentJSONNeed(access.Size, locCount)
	htmlNeed := contentHTMLNeed(access.Size)
	t.Logf("20,000 shared IMAP build totals: JSON peak=%.2f MiB (%.0f B/loc) alloc=%.2f MiB (%.0f B/loc) cap=%.2f MiB need=%.2f MiB; "+
		"HTML peak=%.2f MiB alloc=%.1f KiB htmlLen=%d need=%.2f MiB",
		float64(fullJSONPeak)/(1<<20), float64(fullJSONPeak)/listed,
		float64(fullJSONAlloc)/(1<<20), float64(fullJSONAlloc)/listed,
		float64(bodyCap)/(1<<20), float64(jsonNeed)/(1<<20),
		float64(fullHTMLPeak)/(1<<20), float64(fullHTMLAlloc)/1024,
		htmlLen, float64(htmlNeed)/(1<<20))

	if jsonNeed > contentJSONMax || htmlNeed > contentHTMLMax {
		t.Fatalf("20k reservations exceed build caps (%d, %d): json=%d html=%d",
			contentJSONMax, contentHTMLMax, jsonNeed, htmlNeed)
	}
	if int64(fullJSONPeak) > jsonNeed || int64(bodyCap) > jsonNeed {
		t.Errorf("JSON 20k build exceeds reservation: peak=%d cap=%d need=%d", fullJSONPeak, bodyCap, jsonNeed)
	}
	if int64(fullHTMLPeak) > htmlNeed || fullHTMLAlloc > 512<<10 {
		t.Errorf("HTML 20k build: peak=%d alloc=%d need=%d, want peak<=need and alloc<=512 KiB",
			fullHTMLPeak, fullHTMLAlloc, htmlNeed)
	}
	// Reservations must never exceed contentJSONMax (72 MiB) / contentHTMLMax (24 MiB).
	if got := contentHTMLNeed(10 << 20); got != contentHTMLMax {
		t.Errorf("contentHTMLNeed(10 MiB) = %d, want contentHTMLMax (%d)", got, contentHTMLMax)
	}
	for _, bigLocs := range []int{50_000, 1 << 30} {
		for _, sz := range []int64{1 << 10, 10 << 20} {
			if got := contentJSONNeed(sz, bigLocs); got != contentJSONMax {
				t.Errorf("contentJSONNeed(%d, %d) = %d, want contentJSONMax (%d)", sz, bigLocs, got, contentJSONMax)
			}
		}
	}

	// 100 requests at once against the real HTTP server:
	// first hold both build places so all 100 complete their pre-queue check
	// and wait simultaneously, checking pre-queue memory and reservations;
	// then cancel 88 waiting requests, release the queue and check that the
	// remaining 12 (6 JSON and 6 HTML across 6 users) complete with peak live
	// heap within contentTotal on these 20,000 IMAP locations.
	q := w.server.contentQueue
	h1, err := q.enter(ctx, 9901, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := q.enter(ctx, 9902, 1<<20)
	if err != nil {
		h1.leave()
		t.Fatal(err)
	}

	const conc = 100
	type httpRes struct {
		status int
		len    int
		ok     bool
		err    error
	}
	results := make(chan httpRes, conc)
	cancelledCh := make(chan struct{}, conc)
	reqCancels := make([]context.CancelFunc, conc)
	preBase := liveHeapBytes()
	var mPre0, mPre1 runtime.MemStats
	runtime.ReadMemStats(&mPre0)
	tStart := time.Now()

	for i := range conc {
		rctx, cancel := context.WithCancel(ctx)
		reqCancels[i] = cancel
		idx := i
		isHTML := i%2 == 1
		cred := w.creds[readers[i%len(readers)]]
		go func() {
			path := "/api/messages/" + sha
			if isHTML {
				path += "/html"
			}
			req, _ := http.NewRequestWithContext(rctx, "GET", url+path, nil)
			req.AddCookie(&http.Cookie{Name: cookieName, Value: cred.cookie})
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				if idx >= 12 && rctx.Err() != nil {
					cancelledCh <- struct{}{}
					return
				}
				results <- httpRes{err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if idx >= 12 && rctx.Err() != nil {
				cancelledCh <- struct{}{}
				return
			}
			wantSub := `"locations":`
			if isHTML {
				wantSub = "<p>hi</p>"
			}
			results <- httpRes{status: resp.StatusCode, len: len(b), ok: strings.Contains(string(b), wantSub), err: rerr}
		}()
	}

	released := false
	defer func() {
		if !released {
			h1.leave()
			h2.leave()
		}
	}()

	waitQueueWaiting(t, q, conc)
	preWaitElapsed := time.Since(tStart)
	runtime.ReadMemStats(&mPre1)
	preLive := liveHeapBytes()
	preLiveDelta := preLive - min(preLive, preBase)
	preAlloc := mPre1.TotalAlloc - mPre0.TotalAlloc

	// Every queued turn must carry its expected reservation (jsonNeed or htmlNeed).
	q.mu.Lock()
	var gotJSONNeeds, gotHTMLNeeds, badNeeds int
	for _, u := range q.ring {
		for _, tr := range u.waiting {
			switch tr.need {
			case jsonNeed:
				gotJSONNeeds++
			case htmlNeed:
				gotHTMLNeeds++
			default:
				badNeeds++
			}
		}
	}
	q.mu.Unlock()
	if gotJSONNeeds != 50 || gotHTMLNeeds != 50 || badNeeds != 0 {
		t.Fatalf("queued reservations: json(%d)=%d html(%d)=%d other=%d, want 50/50/0",
			jsonNeed, gotJSONNeeds, htmlNeed, gotHTMLNeeds, badNeeds)
	}
	t.Logf("100 concurrent pre-queue checks on 20,000 locations: elapsed=%v liveDelta=%.2f MiB totalAlloc=%.2f MiB (%s, %s)",
		preWaitElapsed, float64(preLiveDelta)/(1<<20), float64(preAlloc)/(1<<20),
		procStatusLine("VmRSS:"), procStatusLine("VmHWM:"))
	if preLiveDelta > 24<<20 {
		t.Errorf("100 concurrent pre-queue checks on 20,000 locations held %.2f MiB live heap, want <= 24 MiB",
			float64(preLiveDelta)/(1<<20))
	}

	// Release the queue and measure peak live heap across concurrent 20k answers.
	// Keep 12 requests (6 JSON + 6 HTML across 6 users, saturating contentBuilds=2)
	// and cancel the other 88 clients so -race stays fast.
	const keepRun = 12
	for i := keepRun; i < conc; i++ {
		reqCancels[i]()
	}
	waitQueueWaiting(t, q, keepRun)
	for range conc - keepRun {
		<-cancelledCh
	}

	runPeak, runAlloc := peakLiveHeap(func() {
		released = true
		h1.leave()
		h2.leave()
		for range keepRun {
			r := <-results
			if r.err != nil || r.status != http.StatusOK || !r.ok {
				t.Errorf("request failed: status=%d len=%d ok=%v err=%v", r.status, r.len, r.ok, r.err)
			}
		}
	})
	totalElapsed := time.Since(tStart)
	var mEnd runtime.MemStats
	runtime.ReadMemStats(&mEnd)
	t.Logf("%d completed requests (after 100 concurrent pre-queue checks) on 20,000 locations: totalElapsed=%v runPeakLive=%.2f MiB runTotalAlloc=%.2f MiB heapInuse=%.2f MiB sys=%.2f MiB (%s, %s)",
		keepRun, totalElapsed, float64(runPeak)/(1<<20), float64(runAlloc)/(1<<20),
		float64(mEnd.HeapInuse)/(1<<20), float64(mEnd.Sys)/(1<<20),
		procStatusLine("VmRSS:"), procStatusLine("VmHWM:"))
	if runPeak > uint64(contentTotal) {
		t.Errorf("20,000-location concurrent builds peak live heap %.2f MiB > contentTotal (%.2f MiB)",
			float64(runPeak)/(1<<20), float64(contentTotal)/(1<<20))
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.building != 0 || q.held != 0 || len(q.users) != 0 {
		t.Fatalf("queue not empty: building=%d held=%d users=%d", q.building, q.held, len(q.users))
	}
}

// TestMessageOpenAuditInTurn pins the three audit rules of message.open:
//  1. written when the turn has come and before anything is sent, so every
//     shown message has its entry (with via_accounts for shared accounts);
//  2. a request whose client leaves while waiting writes none;
//  3. if the audit entry cannot be written, nothing is sent (503).
func TestMessageOpenAuditInTurn(t *testing.T) {
	w := newShareWorld(t)
	ctx := context.Background()
	w.user("a", false)
	w.user("b", false)
	w.account("a", "info")
	w.share("a/info", "b")
	w.put("a/info", "INBOX", "shared-mail", msgRich)
	sha := w.ids["shared-mail"]
	q := w.server.contentQueue

	holdQueue := func() (*contentTurn, *contentTurn) {
		t.Helper()
		h1, err := q.enter(ctx, 9801, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		h2, err := q.enter(ctx, 9802, 1<<20)
		if err != nil {
			h1.leave()
			t.Fatal(err)
		}
		return h1, h2
	}

	// 1. No entry while waiting; entry exists before the first byte is written.
	before := len(auditLog(t, w.st))
	h1, h2 := holdQueue()
	bw := newBlockingWriter()
	done := make(chan struct{})
	go func() {
		defer close(done)
		req := httptest.NewRequest("GET", "http://127.0.0.1/api/messages/"+sha, nil)
		req.AddCookie(&http.Cookie{Name: cookieName, Value: w.creds["b"].cookie})
		w.bare.ServeHTTP(bw, req)
	}()
	waitQueueWaiting(t, q, 1)
	if got := newEntries(t, w.st, before); len(got) != 0 {
		close(bw.free)
		h1.leave()
		h2.leave()
		<-done
		t.Fatalf("message.open written while waiting in queue: %+v", got)
	}
	h1.leave()
	h2.leave()
	<-bw.writing
	// Before Write unblocks: the entry must already be committed.
	got := newEntries(t, w.st, before)
	if len(got) != 1 || got[0].Action != "message.open" || got[0].TargetID != sha || !strings.Contains(string(got[0].Details), "a/info") {
		close(bw.free)
		<-done
		t.Fatalf("before first byte finished writing, entries = %+v", got)
	}
	close(bw.free)
	<-done
	if bw.status != http.StatusOK || !strings.Contains(bw.body.String(), "Vertrag.pdf") {
		t.Fatalf("shown message answer: status=%d body=%.120q", bw.status, bw.body.String())
	}

	// 2. A client that leaves while waiting writes no entry.
	before = len(auditLog(t, w.st))
	h1, h2 = holdQueue()
	reqCtx, cancelClient := context.WithCancel(ctx)
	clientErr := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(reqCtx, "GET", w.srv.URL+"/api/messages/"+sha, nil)
		req.AddCookie(&http.Cookie{Name: cookieName, Value: w.creds["b"].cookie})
		resp, err := http.DefaultClient.Do(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		clientErr <- err
	}()
	waitQueueWaiting(t, q, 1)
	cancelClient()
	<-clientErr
	waitQueueWaiting(t, q, 0)
	h1.leave()
	h2.leave()
	if got := newEntries(t, w.st, before); len(got) != 0 {
		t.Fatalf("client that left while waiting wrote entry: %+v", got)
	}

	// 3. If the audit entry cannot be written when the turn comes, nothing is sent (503).
	h1, h2 = holdQueue()
	type failRes struct {
		status int
		body   string
		err    error
	}
	resCh := make(chan failRes, 1)
	go func() {
		req, _ := http.NewRequest("GET", w.srv.URL+"/api/messages/"+sha, nil)
		req.AddCookie(&http.Cookie{Name: cookieName, Value: w.creds["b"].cookie})
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			resCh <- failRes{err: err}
			return
		}
		b, rerr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		resCh <- failRes{status: resp.StatusCode, body: string(b), err: rerr}
	}()
	waitQueueWaiting(t, q, 1)
	breakAudit(t, w.dbURL)
	h1.leave()
	h2.leave()
	r := <-resCh
	if r.err != nil || r.status != http.StatusServiceUnavailable || !strings.Contains(r.body, errAuditUnavailable) ||
		strings.Contains(r.body, "Vertrag.pdf") || strings.Contains(r.body, "Fotos und Vertrag") {
		t.Fatalf("broken audit after wait: status=%d err=%v body=%q", r.status, r.err, r.body)
	}
}

// TestContentAccessChangeWhileWaiting checks that when locations or access
// (share, access by address, auditor grant, deleted locations) change while
// a request waits in contentQueue, handleMessage and handleMessageHTML
// answer for the new state and never send what the scope no longer covers.
func TestContentAccessChangeWhileWaiting(t *testing.T) {
	ctx := context.Background()

	type res struct {
		status int
		body   string
	}
	startGet := func(srvURL, path, cookie string) <-chan res {
		ch := make(chan res, 1)
		go func() {
			req, _ := http.NewRequest("GET", srvURL+path, nil)
			if cookie != "" {
				req.AddCookie(&http.Cookie{Name: cookieName, Value: cookie})
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				ch <- res{body: err.Error()}
				return
			}
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ch <- res{status: resp.StatusCode, body: string(b)}
		}()
		return ch
	}

	t.Run("unshared to 404", func(t *testing.T) {
		w := newShareWorld(t)
		w.user("a", false)
		w.user("b", false)
		w.user("c", false)
		w.account("a", "info")
		w.share("a/info", "b")
		w.share("a/info", "c")
		w.put("a/info", "INBOX", "m", msgRich)
		sha := w.ids["m"]
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9701, 1<<20)
		h2, _ := q.enter(ctx, 9702, 1<<20)
		before := len(auditLog(t, w.st))
		jCh := startGet(w.srv.URL, "/api/messages/"+sha, w.creds["b"].cookie)
		hCh := startGet(w.srv.URL, "/api/messages/"+sha+"/html", w.creds["c"].cookie)
		waitQueueWaiting(t, q, 2)

		w.unshare("a/info", "b")
		w.unshare("a/info", "c")
		h1.leave()
		h2.leave()

		jr, hr := <-jCh, <-hCh
		if jr.status != http.StatusNotFound || strings.Contains(jr.body, "Vertrag.pdf") {
			t.Fatalf("JSON after unshare: %d %s", jr.status, jr.body)
		}
		if hr.status != http.StatusNotFound || strings.Contains(hr.body, "Hier das Logo") {
			t.Fatalf("HTML after unshare: %d %s", hr.status, hr.body)
		}
		// Only the two account.unshare entries may have been written, no message.open or message.html.
		for _, e := range newEntries(t, w.st, before) {
			if e.Action == "message.open" || e.Action == "message.html" {
				t.Fatalf("unexpected read audit entry after 404: %+v", e)
			}
		}
	})

	t.Run("unshared while own copy remains", func(t *testing.T) {
		w := newShareWorld(t)
		w.user("a", false)
		w.user("b", false)
		w.account("a", "shared-acc")
		w.account("b", "own-acc")
		w.share("a/shared-acc", "b")
		w.put("a/shared-acc", "INBOX", "m", msgRich)
		w.put("b/own-acc", "Archive", "m", msgRich)
		sha := w.ids["m"]
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9703, 1<<20)
		h2, _ := q.enter(ctx, 9704, 1<<20)
		before := len(auditLog(t, w.st))
		url := pastGate(t, w.server)
		jCh := startGet(url, "/api/messages/"+sha, w.creds["b"].cookie)
		hCh := startGet(url, "/api/messages/"+sha+"/html", w.creds["b"].cookie)
		waitQueueWaiting(t, q, 2)

		w.unshare("a/shared-acc", "b")
		h1.leave()
		h2.leave()

		jr, hr := <-jCh, <-hCh
		if jr.status != http.StatusOK || hr.status != http.StatusOK {
			t.Fatalf("after unshare with own copy: json=%d html=%d", jr.status, hr.status)
		}
		var detail messageJSON
		if err := json.Unmarshal([]byte(jr.body), &detail); err != nil {
			t.Fatal(err)
		}
		if len(detail.Locations) != 1 || detail.Locations[0].Account != "own-acc" || detail.Locations[0].Owner != nil {
			t.Fatalf("locations leaked unshared account: %+v", detail.Locations)
		}
		for _, e := range newEntries(t, w.st, before) {
			if (e.Action == "message.open" || e.Action == "message.html") && strings.Contains(string(e.Details), "shared-acc") {
				t.Fatalf("%s entry recorded unshared account in details: %s", e.Action, e.Details)
			}
		}
	})

	t.Run("shared while waiting", func(t *testing.T) {
		w := newShareWorld(t)
		w.user("a", false)
		w.user("b", false)
		w.account("a", "shared-acc")
		w.account("b", "own-acc")
		w.put("a/shared-acc", "INBOX", "m", msgRich)
		w.put("b/own-acc", "Archive", "m", msgRich)
		sha := w.ids["m"]
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9705, 1<<20)
		h2, _ := q.enter(ctx, 9706, 1<<20)
		hCh := startGet(w.srv.URL, "/api/messages/"+sha+"/html", w.creds["b"].cookie)
		waitQueueWaiting(t, q, 1)

		w.share("a/shared-acc", "b")
		before := len(auditLog(t, w.st))
		h1.leave()
		h2.leave()

		if hr := <-hCh; hr.status != http.StatusOK {
			t.Fatalf("HTML after share: %d %s", hr.status, hr.body)
		}
		// The entry names the shared accounts as they are when the turn comes.
		var named []string
		for _, e := range newEntries(t, w.st, before) {
			if e.Action == "message.html" {
				named = append(named, string(e.Details))
			}
		}
		if len(named) != 1 || !strings.Contains(named[0], "a/shared-acc") {
			t.Fatalf("message.html entry misses the account shared while waiting: %q", named)
		}
	})

	t.Run("address access removed", func(t *testing.T) {
		w := newAddressWorld(t)
		when := time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)
		htmlRaw := crlf("Message-ID: <mh@x>\nFrom: alice@ex.com\nTo: x@partner.test\nSubject: HTML addr\nDate: Mon, 02 Mar 2026 12:00:00 +0000\nContent-Type: text/html; charset=utf-8\n\n<p>Address HTML</p>\n")
		meta, err := archive.PutMeta(ctx, w.st, w.blobs, strings.NewReader(htmlRaw), w.journal.ID, true)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.st.ReceiveMessage(ctx, w.journal.ID, meta, store.Envelope{
			MailFrom: "alice@ex.com", RcptTo: []string{"x@partner.test"}, ReceivedAt: when, HELO: "mx.example.org",
		}, func() bool { return true }); err != nil {
			t.Fatal(err)
		}
		entry := w.grant("alice", "alice@ex.com", "2026-03-01", dayRef("2026-03-31"))
		sha := meta.SHA256
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9705, 1<<20)
		h2, _ := q.enter(ctx, 9706, 1<<20)
		before := len(auditLog(t, w.st))
		url := pastGate(t, w.server)
		jCh := startGet(url, "/api/messages/"+sha, w.creds["alice"].cookie)
		hCh := startGet(url, "/api/messages/"+sha+"/html", w.creds["alice"].cookie)
		waitQueueWaiting(t, q, 2)

		if st, raw := w.call(w.creds["o"], "DELETE", fmt.Sprintf("/api/address-access/%d", entry.ID), nil, nil); st != http.StatusNoContent {
			h1.leave()
			h2.leave()
			t.Fatalf("remove address access: %d %s", st, raw)
		}
		h1.leave()
		h2.leave()
		jr, hr := <-jCh, <-hCh
		if jr.status != http.StatusNotFound || hr.status != http.StatusNotFound {
			t.Fatalf("after address access removal: json=%d html=%d", jr.status, hr.status)
		}
		for _, e := range newEntries(t, w.st, before) {
			if e.Action == "message.open" || e.Action == "message.html" {
				t.Fatalf("address read logged after removal: %+v", e)
			}
		}
	})

	t.Run("auditor grant revoked", func(t *testing.T) {
		w := newAuditorWorld(t)
		sha := w.ids["M"]
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9707, 1<<20)
		h2, _ := q.enter(ctx, 9708, 1<<20)
		before := len(auditLog(t, w.st))
		url := pastGate(t, w.server)
		jCh := startGet(url, "/api/messages/"+sha, w.creds["auda"].cookie)
		hCh := startGet(url, "/api/messages/"+sha+"/html", w.creds["auda"].cookie)
		waitQueueWaiting(t, q, 2)

		ownerID := w.users["a"].ID
		if err := w.st.RevokeGrant(ctx, w.grant, &ownerID, &ownerID); err != nil {
			h1.leave()
			h2.leave()
			t.Fatal(err)
		}
		h1.leave()
		h2.leave()
		jr, hr := <-jCh, <-hCh
		if jr.status != http.StatusNotFound || hr.status != http.StatusNotFound {
			t.Fatalf("after grant revocation: json=%d html=%d", jr.status, hr.status)
		}
		for _, e := range newEntries(t, w.st, before) {
			if e.Action == "message.open" || e.Action == "message.html" {
				t.Fatalf("auditor read logged after revoked grant: %+v", e)
			}
		}
	})

	t.Run("locations deleted", func(t *testing.T) {
		w := newShareWorld(t)
		w.user("a", false)
		w.account("a", "info")
		w.put("a/info", "INBOX", "m", msgRich)
		sha := w.ids["m"]
		q := w.server.contentQueue

		h1, _ := q.enter(ctx, 9709, 1<<20)
		h2, _ := q.enter(ctx, 9710, 1<<20)
		url := pastGate(t, w.server)
		jCh := startGet(url, "/api/messages/"+sha, w.creds["a"].cookie)
		hCh := startGet(url, "/api/messages/"+sha+"/html", w.creds["a"].cookie)
		waitQueueWaiting(t, q, 2)

		w.sql("SET session_replication_role = replica; DELETE FROM message_locations WHERE message_sha256 = '" + sha + "'; RESET session_replication_role")
		h1.leave()
		h2.leave()
		jr, hr := <-jCh, <-hCh
		if jr.status != http.StatusNotFound || hr.status != http.StatusNotFound {
			t.Fatalf("after location deletion: json=%d html=%d", jr.status, hr.status)
		}
	})
}

// TestDownloadManyLocationsMemory checks that /html, /raw and /parts/{n} on a
// message with 20,000 locations in a shared account serve identical answers
// and via_accounts audit entries without loading the locations into memory.
func TestDownloadManyLocationsMemory(t *testing.T) {
	const locCount = 20_000
	w := newShareWorld(t)
	w.user("a", false)
	w.user("b", false)
	acc := w.account("a", "info")
	w.share("a/info", "b")
	w.put("a/info", "INBOX", "rich20k", msgRich)
	sha := w.ids["rich20k"]
	seedExtraLocations(t, w.dbURL, acc.ID, "INBOX", sha, locCount-1)
	w.put("a/info", "INBOX", "rich1", strings.Replace(msgRich, "<rich@x>", "<rich1@x>", 1))
	sha1 := w.ids["rich1"]

	checkRoute := func(targetSHA, path, wantAction, wantCT, wantDispSub, wantBodySub string) uint64 {
		t.Helper()
		before := len(auditLog(t, w.st))
		var status int
		var ct, disp string
		var body []byte
		alloc := allocatedBytes(func() {
			req, _ := http.NewRequest("GET", w.srv.URL+path, nil)
			req.AddCookie(&http.Cookie{Name: cookieName, Value: w.creds["b"].cookie})
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = resp.Body.Close() }()
			status = resp.StatusCode
			ct = resp.Header.Get("Content-Type")
			disp = resp.Header.Get("Content-Disposition")
			body, err = io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
		})
		if status != http.StatusOK || ct != wantCT || !strings.Contains(disp, wantDispSub) || !strings.Contains(string(body), wantBodySub) {
			t.Fatalf("%s: status=%d ct=%q disp=%q bodyLen=%d", path, status, ct, disp, len(body))
		}
		got := newEntries(t, w.st, before)
		if len(got) != 1 || got[0].Action != wantAction || got[0].TargetID != targetSHA ||
			!strings.Contains(string(got[0].Details), "a/info") || !strings.Contains(string(got[0].Details), "via_owners") {
			t.Fatalf("%s audit entry: %+v", path, got)
		}
		t.Logf("%s: allocated=%d bytes (%.1f KiB)", path, alloc, float64(alloc)/1024)
		if alloc > 512<<10 {
			t.Errorf("%s allocated %.2f MiB, want <= 512 KiB (loaded locations instead of GetMessageAccess)",
				path, float64(alloc)/(1<<20))
		}
		return alloc
	}

	// Warm up connection pool and measure 1-location HTML baseline vs 20,000-location HTML view.
	_ = checkRoute(sha1, "/api/messages/"+sha1+"/html", "message.html", "text/html; charset=utf-8", "", "data:image/png;base64,iVBORw0KGgo=")
	alloc1 := checkRoute(sha1, "/api/messages/"+sha1+"/html", "message.html", "text/html; charset=utf-8", "", "data:image/png;base64,iVBORw0KGgo=")
	alloc20k := checkRoute(sha, "/api/messages/"+sha+"/html", "message.html", "text/html; charset=utf-8", "", "data:image/png;base64,iVBORw0KGgo=")
	t.Logf("/html allocatedBytes: 1 location=%.1f KiB, 20,000 locations=%.1f KiB",
		float64(alloc1)/1024, float64(alloc20k)/1024)
	if alloc20k > alloc1+128<<10 {
		t.Errorf("/html 20,000 locations allocated %d bytes vs 1 location %d bytes (delta %.1f KiB > 128 KiB)",
			alloc20k, alloc1, float64(alloc20k-alloc1)/1024)
	}
	checkRoute(sha, "/api/messages/"+sha+"/raw", "message.raw", "message/rfc822", sha[:16]+".eml", "Fotos und Vertrag")
	checkRoute(sha, "/api/messages/"+sha+"/parts/3", "message.part", "application/octet-stream", "Vertrag.pdf", "%PDF-1.4")
}

// TestBuildCapFitsAfterTwoUsersAtLimit checks through the HTTP handlers that
// when two users hold their full 104 MiB of unread answers (2 x 104 MiB = 208 MiB
// of 376 MiB), a third user's message JSON and HTML builds of both a small mail
// in 50,000 locations and a large mail in 20,000 locations start at once
// without waiting.
func TestBuildCapFitsAfterTwoUsersAtLimit(t *testing.T) {
	w := newShareWorld(t)
	ctx := context.Background()
	w.user("owner", false)
	w.user("u1", false)
	w.user("u2", false)
	w.user("u3", false)
	acc := w.account("owner", "info")
	w.share("owner/info", "u3")

	smallRaw := "Subject: small50k\r\nFrom: a@b.test\r\nDate: Thu, 8 Oct 2026 10:00:00 +0000\r\nContent-Type: text/html\r\n\r\n<p>small50k</p>\r\n"
	w.put("owner/info", "INBOX", "small50k", smallRaw)
	shaSmall := w.ids["small50k"]
	seedExtraLocations(t, w.dbURL, acc.ID, "INBOX", shaSmall, 50_000-1)

	largeRaw := "Subject: large20k\r\nFrom: a@b.test\r\nDate: Thu, 8 Oct 2026 10:01:00 +0000\r\nContent-Type: text/html\r\n\r\n<p>" +
		strings.Repeat("L", 3<<20) + "</p>\r\n"
	w.put("owner/info", "INBOX", "large20k", largeRaw)
	shaLarge := w.ids["large20k"]
	seedExtraLocations(t, w.dbURL, acc.ID, "INBOX", shaLarge, 20_000-1)

	q := w.server.contentQueue
	h1, err := q.enter(ctx, w.users["u1"].ID, contentJSONMax)
	if err != nil {
		t.Fatal(err)
	}
	h1.done(contentPerUser)
	defer h1.leave()
	h2, err := q.enter(ctx, w.users["u2"].ID, contentJSONMax)
	if err != nil {
		t.Fatal(err)
	}
	h2.done(contentPerUser)
	defer h2.leave()

	u3ID := w.users["u3"].ID
	u3Cookie := w.creds["u3"].cookie
	for _, tc := range []struct {
		name, path, wantSub string
	}{
		{"small mail 50k JSON", "/api/messages/" + shaSmall, `"locations":`},
		{"large mail 20k JSON", "/api/messages/" + shaLarge, `"locations":`},
		{"small mail 50k HTML", "/api/messages/" + shaSmall + "/html", "<p>small50k</p>"},
		{"large mail 20k HTML", "/api/messages/" + shaLarge + "/html", "LLLLLLLL"},
	} {
		reqCtx, cancel := context.WithCancel(ctx)
		type res struct {
			status int
			ok     bool
			err    error
		}
		done := make(chan res, 1)
		go func() {
			req, _ := http.NewRequestWithContext(reqCtx, "GET", w.srv.URL+tc.path, nil)
			req.AddCookie(&http.Cookie{Name: cookieName, Value: u3Cookie})
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				done <- res{err: err}
				return
			}
			b, rerr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			done <- res{status: resp.StatusCode, ok: strings.Contains(string(b), tc.wantSub), err: rerr}
		}()

		deadline := time.Now().Add(testwait.Limit(t))
		var r res
		for {
			select {
			case r = <-done:
				cancel()
				goto finished
			default:
			}
			q.mu.Lock()
			var waitNeed int64
			var waited bool
			if u := q.users[u3ID]; u != nil && len(u.waiting) > 0 {
				waited = true
				waitNeed = u.waiting[0].need
			}
			q.mu.Unlock()
			if waited {
				cancel()
				<-done
				t.Fatalf("%s waited in contentQueue (need=%d, held=%d) while two users held 104 MiB each",
					tc.name, waitNeed, 2*contentPerUser)
			}
			if time.Now().After(deadline) {
				cancel()
				<-done
				t.Fatalf("%s timed out", tc.name)
			}
			runtime.Gosched()
		}
	finished:
		if r.err != nil || r.status != http.StatusOK || !r.ok {
			t.Fatalf("%s: status=%d ok=%v err=%v", tc.name, r.status, r.ok, r.err)
		}
	}
}

// TestMessageHTMLAccessAndAudit checks /html on a mail present in many
// accounts (including accounts, folders, address envelopes and customer groups
// the caller may not see) across own, shared, access-by-address, combined and
// auditor scopes: same answer and headers, same 404 access checks without
// audit entries, and the same audit entry (via_accounts, via_owners,
// auditor_grant and the address marker) as message.open; it also checks the
// address marker on /raw and /parts/{n}.
func TestMessageHTMLAccessAndAudit(t *testing.T) {
	w := newShareWorld(t)
	ctx := context.Background()

	for _, name := range []string{"a", "own", "sb", "jo", "shonly", "addronly", "mixed", "outsider"} {
		w.user(name, false)
	}
	k := w.user("k", false)
	def, err := w.st.GetGroupByName(ctx, "Default")
	if err != nil {
		t.Fatal(err)
	}
	grpB, err := w.st.CreateGroup(ctx, "B")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.st.SetUserGroup(ctx, k.ID, grpB.ID); err != nil {
		t.Fatal(err)
	}
	auda, err := w.st.CreateUserInGroup(ctx, store.NewUser{Name: "auda", PasswordHash: "unused", GroupID: def.ID, Auditor: true})
	if err != nil {
		t.Fatal(err)
	}
	w.sql("UPDATE users SET two_factor_enabled = true, two_factor_secret = '\\x01' WHERE id = $1", auda.ID)
	w.users["auda"] = auda

	w.account("a", "info")
	w.account("a", "second")
	w.account("a", "unshared")
	w.account("own", "box1")
	w.account("own", "box2")
	sbTeam := w.account("sb", "team")
	w.account("mixed", "own")
	w.account("outsider", "box")
	w.account("k", "kb")
	jo := w.users["jo"]
	joJournal := &store.Account{Name: "journal", Enabled: true, OwnerID: &jo.ID}
	if err := w.st.CreateSMTPAccount(ctx, joJournal, []string{"journal@archive.test"}); err != nil {
		t.Fatal(err)
	}
	w.accounts["jo/journal"] = joJournal
	joOther := &store.Account{Name: "otherjournal", Enabled: true, OwnerID: &jo.ID}
	if err := w.st.CreateSMTPAccount(ctx, joOther, []string{"other@archive.test"}); err != nil {
		t.Fatal(err)
	}
	w.accounts["jo/otherjournal"] = joOther

	w.share("a/info", "shonly")
	w.share("sb/team", "shonly")
	w.share("a/info", "mixed")
	w.share("sb/team", "mixed")

	sendJSON := func(c credential, method, path string, body any) (int, []byte) {
		t.Helper()
		raw, _ := json.Marshal(body)
		req, _ := http.NewRequest(method, w.srv.URL+path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", w.srv.URL)
		if c.cookie != "" {
			req.AddCookie(&http.Cookie{Name: cookieName, Value: c.cookie})
		}
		if c.key != "" {
			req.Header.Set("Authorization", "Bearer "+c.key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, out
	}
	grantAddress := func(accName, userName, address string) {
		t.Helper()
		st, raw := sendJSON(w.creds["jo"], "POST", "/api/accounts/"+accName+"/address-access", map[string]any{
			"user": userName, "address": address, "from": "2026-10-01", "until": "2026-10-31",
		})
		if st != http.StatusCreated {
			t.Fatalf("grant %s on %s to %s: %d %s", address, accName, userName, st, raw)
		}
	}
	grantAddress("journal", "addronly", "addr@ex.com")
	grantAddress("otherjournal", "addronly", "addr@ex.com")
	grantAddress("journal", "mixed", "mixed@ex.com")
	grantAddress("otherjournal", "mixed", "mixed@ex.com")

	deliverJournal := func(acc *store.Account, raw, from string, rcpt []string, at string) string {
		t.Helper()
		when, err := time.Parse(time.RFC3339, at)
		if err != nil {
			t.Fatal(err)
		}
		meta, err := archive.PutMeta(ctx, w.st, w.blobs, strings.NewReader(raw), acc.ID, true)
		if err != nil {
			t.Fatal(err)
		}
		env := store.Envelope{MailFrom: from, RcptTo: rcpt, ReceivedAt: when, HELO: "mx.example.org"}
		if _, err := w.st.ReceiveMessage(ctx, acc.ID, meta, env, func() bool { return true }); err != nil {
			t.Fatal(err)
		}
		return meta.SHA256
	}

	// Store msgRich in own, shared, unshared, ungranted-folder, address-matched,
	// address-unmatched and other-group accounts.
	for _, dst := range [][2]string{
		{"own/box1", "INBOX"},
		{"own/box2", "Archive"},
		{"a/info", "INBOX"},
		{"a/info", "Private"},
		{"a/unshared", "INBOX"},
		{"a/second", "Secret"},
		{"sb/team", "INBOX"},
		{"sb/team", "Archive"},
		{"mixed/own", "INBOX"},
		{"k/kb", "INBOX"},
	} {
		w.put(dst[0], dst[1], "rich", msgRich)
	}
	rich := w.ids["rich"]
	deliverJournal(joJournal, msgRich, "bob@example.com", []string{"addr@ex.com", "mixed@ex.com", "hidden@ex.com"}, "2026-10-08T10:00:00Z")
	deliverJournal(joOther, msgRich, "bob@example.com", []string{"nobody@ex.com"}, "2026-10-08T10:00:00Z")

	// Seed a plain-text mail in a/second INBOX so the folder exists for the grant and for the no-HTML check.
	w.put("a/second", "INBOX", "plainS", mail("s", "Second", "Mon, 5 Oct 2026 12:00:00 +0000", "second mail"))
	plainSHA := w.ids["plainS"]

	// Auditor grant covering a/info INBOX and a/second INBOX (not Private or Secret) for 2026.
	folderID := func(accKey, folder string) int64 {
		t.Helper()
		states, err := w.st.ListFolderStates(ctx, w.accounts[accKey].ID)
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range states {
			if f.Name == folder {
				return f.ID
			}
		}
		t.Fatalf("missing folder %s in %s", folder, accKey)
		return 0
	}
	from, until := period2026From, period2026Until
	audGrant, err := w.st.CreateGrant(ctx, storetest.CredentialVersion(t, w.st, w.users["a"].ID), store.NewGrant{
		OwnerID: w.users["a"].ID, AuditorID: auda.ID, Label: "Multi-account check",
		Accounts: []store.GrantAccount{
			{AccountID: w.accounts["a/info"].ID, Folders: []int64{folderID("a/info", "INBOX")}},
			{AccountID: w.accounts["a/second"].ID, Folders: []int64{folderID("a/second", "INBOX")}},
		},
		PeriodFrom: &from, PeriodUntil: &until, EndsAt: time.Now().AddDate(0, 0, 28),
	})
	if err != nil {
		t.Fatal(err)
	}
	makeAudSession := func(grant int64) credential {
		token, hash, serr := auth.NewSessionToken()
		if serr != nil {
			t.Fatal(serr)
		}
		if serr := w.st.CreateSession(ctx, hash, auda.ID, time.Now().Add(time.Hour), ""); serr != nil {
			t.Fatal(serr)
		}
		if grant != 0 {
			if serr := w.st.SetSessionGrant(ctx, hash, auda.ID, grant); serr != nil {
				t.Fatal(serr)
			}
		}
		return credential{name: "auda", cookie: token}
	}
	audCred := makeAudSession(audGrant)
	unboundAudCred := makeAudSession(0)

	htmlMail := func(id, date, body string) string {
		return crlf(fmt.Sprintf("Message-ID: <%s@x>\nFrom: s@example.com\nTo: r@example.com\nSubject: %s\nDate: %s\nContent-Type: text/html; charset=utf-8\n\n%s\n",
			id, id, date, body))
	}
	unsharedRaw := htmlMail("unshared-html", "Thu, 08 Oct 2026 11:00:00 +0000", "<p>secret unshared</p>")
	w.put("a/unshared", "INBOX", "unsharedHTML", unsharedRaw)
	w.put("a/second", "Secret", "unsharedHTML", unsharedRaw)
	w.put("k/kb", "INBOX", "unsharedHTML", unsharedRaw)
	deliverJournal(joJournal, unsharedRaw, "other@ex.com", []string{"nobody@ex.com"}, "2026-10-08T11:00:00Z")
	unsharedSHA := w.ids["unsharedHTML"]

	w.put("a/info", "Private", "privFolderHTML", htmlMail("priv-folder", "Thu, 08 Oct 2026 12:00:00 +0000", "<p>private folder</p>"))
	privFolderSHA := w.ids["privFolderHTML"]
	w.put("a/info", "INBOX", "oldHTML", htmlMail("old-html", "Tue, 01 Jun 2021 10:00:00 +0000", "<p>old 2021</p>"))
	oldSHA := w.ids["oldHTML"]
	novSHA := deliverJournal(joJournal, htmlMail("nov-html", "Sun, 15 Nov 2026 10:00:00 +0000", "<p>november</p>"),
		"addr@ex.com", []string{"x@partner.test"}, "2026-11-15T10:00:00Z")
	w.put("a/info", "INBOX", "svgHTML", htmlMail("svg-html", "Thu, 08 Oct 2026 13:00:00 +0000", "<p>svg</p><svg><rect/></svg>"))
	svgSHA := w.ids["svgHTML"]

	doGet := func(c credential, path string) (int, http.Header, string) {
		t.Helper()
		req, _ := http.NewRequest("GET", w.srv.URL+path, nil)
		if c.cookie != "" {
			req.AddCookie(&http.Cookie{Name: cookieName, Value: c.cookie})
		}
		if c.key != "" {
			req.Header.Set("Authorization", "Bearer "+c.key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, resp.Header, string(b)
	}

	decodeVia := func(r store.AuditRecord) ([]int64, []store.ViaAccount) {
		t.Helper()
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(r.Details, &raw); err != nil {
			t.Fatal(err)
		}
		var owners []int64
		if b, ok := raw[store.DetailViaOwners]; ok {
			if err := json.Unmarshal(b, &owners); err != nil {
				t.Fatal(err)
			}
		}
		var via []store.ViaAccount
		if b, ok := raw[store.DetailViaAccounts]; ok {
			if err := json.Unmarshal(b, &via); err != nil {
				t.Fatal(err)
			}
		}
		return owners, via
	}
	equalVia := func(x, y []store.ViaAccount) bool {
		return slices.EqualFunc(x, y, func(a, b store.ViaAccount) bool {
			return a.ID == b.ID && a.Owner == b.Owner && a.Key == b.Key && a.N == nil && b.N == nil && a.Address == b.Address
		})
	}

	aID, sbID, joID := w.users["a"].ID, w.users["sb"].ID, jo.ID
	aInfo := w.accounts["a/info"]
	viaAInfo := store.ViaAccount{ID: aInfo.ID, Owner: aID, Key: "a/info", Address: false}
	viaSBTeam := store.ViaAccount{ID: sbTeam.ID, Owner: sbID, Key: "sb/team", Address: false}
	viaJOJournal := store.ViaAccount{ID: joJournal.ID, Owner: joID, Key: "jo/journal", Address: true}

	sortedIDs := func(ids ...int64) []int64 {
		slices.Sort(ids)
		return ids
	}

	var refHTML string
	for _, tc := range []struct {
		name       string
		cred       credential
		wantOwners []int64
		wantVia    []store.ViaAccount
		wantGrant  int64
	}{
		{"own session", w.creds["own"], nil, nil, 0},
		{"own key", w.creds["own-key"], nil, nil, 0},
		{"shared session", w.creds["shonly"], sortedIDs(aID, sbID), []store.ViaAccount{viaAInfo, viaSBTeam}, 0},
		{"shared key", w.creds["shonly-key"], sortedIDs(aID, sbID), []store.ViaAccount{viaAInfo, viaSBTeam}, 0},
		{"address session", w.creds["addronly"], []int64{joID}, []store.ViaAccount{viaJOJournal}, 0},
		{"address key", w.creds["addronly-key"], []int64{joID}, []store.ViaAccount{viaJOJournal}, 0},
		{"own+shared+address", w.creds["mixed"], sortedIDs(aID, sbID, joID), []store.ViaAccount{viaAInfo, viaJOJournal, viaSBTeam}, 0},
		{"auditor", audCred, []int64{aID}, []store.ViaAccount{viaAInfo}, audGrant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Reference message.open entry (GetMessageDetail + viaLocations).
			nOpen := len(auditLog(t, w.st))
			openSt, _, _ := doGet(tc.cred, "/api/messages/"+rich)
			if openSt != http.StatusOK {
				t.Fatalf("GET message: %d", openSt)
			}
			openRec := w.lastEntry(nOpen, "message.open")
			openOwners, openVia := decodeVia(openRec)

			// Default /html (remote images blocked).
			nHTML := len(auditLog(t, w.st))
			st, hdr, body := doGet(tc.cred, "/api/messages/"+rich+"/html")
			if st != http.StatusOK {
				t.Fatalf("GET /html: %d %s", st, body)
			}
			if refHTML == "" {
				refHTML = body
				if !strings.Contains(body, "data:image/png;base64,iVBORw0KGgo=") || !strings.Contains(body, "https://tracker.example/p.gif") {
					t.Fatalf("unexpected /html body: %s", body)
				}
			} else if body != refHTML {
				t.Fatalf("/html body differs from reference")
			}
			if ct := hdr.Get("Content-Type"); ct != "text/html; charset=utf-8" {
				t.Fatalf("Content-Type = %q", ct)
			}
			if csp := hdr.Get("Content-Security-Policy"); !strings.Contains(csp, "img-src data:;") || !strings.Contains(csp, "sandbox "+frameSandbox) {
				t.Fatalf("CSP = %q", csp)
			}
			if hdr.Get("Cache-Control") != "no-store" || hdr.Get("Cross-Origin-Resource-Policy") != "same-origin" || hdr.Get("X-Frame-Options") != "SAMEORIGIN" {
				t.Fatalf("headers = %v", hdr)
			}

			rec := w.lastEntry(nHTML, "message.html")
			if rec.Action != "message.html" || rec.TargetID != rich {
				t.Fatalf("entry = %+v", rec)
			}
			gotOwners, gotVia := decodeVia(rec)
			if !slices.Equal(gotOwners, tc.wantOwners) || !equalVia(gotVia, tc.wantVia) {
				t.Fatalf("message.html via: owners=%v via=%+v, want owners=%v via=%+v (raw=%s)",
					gotOwners, gotVia, tc.wantOwners, tc.wantVia, rec.Details)
			}
			if !slices.Equal(gotOwners, openOwners) || !equalVia(gotVia, openVia) {
				t.Fatalf("message.html via (%v, %+v) != message.open via (%v, %+v)",
					gotOwners, gotVia, openOwners, openVia)
			}
			d := details(t, rec)
			if d["inline_images"] != float64(1) {
				t.Fatalf("inline_images = %v, want 1", d["inline_images"])
			}
			if tc.wantGrant != 0 {
				if g, _ := d[store.DetailAuditorGrant].(float64); int64(g) != tc.wantGrant {
					t.Fatalf("auditor_grant = %v, want %d", d[store.DetailAuditorGrant], tc.wantGrant)
				}
			}

			// ?images=1 allows remote images and records images: true.
			nImg := len(auditLog(t, w.st))
			stImg, hdrImg, bodyImg := doGet(tc.cred, "/api/messages/"+rich+"/html?images=1")
			if stImg != http.StatusOK || bodyImg != refHTML || !strings.Contains(hdrImg.Get("Content-Security-Policy"), "img-src data: https: http:;") {
				t.Fatalf("GET /html?images=1: status=%d csp=%q", stImg, hdrImg.Get("Content-Security-Policy"))
			}
			imgRec := w.lastEntry(nImg, "message.html?images=1")
			imgOwners, imgVia := decodeVia(imgRec)
			if details(t, imgRec)["images"] != true || !slices.Equal(imgOwners, tc.wantOwners) || !equalVia(imgVia, tc.wantVia) {
				t.Fatalf("message.html?images=1 details: %s", imgRec.Details)
			}
		})
	}

	// Pin the address marker on /raw and /parts/{n} for access by address
	// (removing Address: a.ByAddress() in viaAccountIDs must fail here too).
	t.Run("raw and parts address marker", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			cred       credential
			wantOwners []int64
			wantVia    []store.ViaAccount
		}{
			{"address session", w.creds["addronly"], []int64{joID}, []store.ViaAccount{viaJOJournal}},
			{"address key", w.creds["addronly-key"], []int64{joID}, []store.ViaAccount{viaJOJournal}},
			{"mixed own+shared+address", w.creds["mixed"], sortedIDs(aID, sbID, joID), []store.ViaAccount{viaAInfo, viaJOJournal, viaSBTeam}},
		} {
			for _, rt := range []struct {
				path, action, sub string
			}{
				{"/api/messages/" + rich + "/raw", "message.raw", "Fotos und Vertrag"},
				{"/api/messages/" + rich + "/parts/3", "message.part", "%PDF-1.4"},
			} {
				n := len(auditLog(t, w.st))
				st, _, body := doGet(tc.cred, rt.path)
				if st != http.StatusOK || !strings.Contains(body, rt.sub) {
					t.Fatalf("%s %s: status=%d", tc.name, rt.path, st)
				}
				rec := w.lastEntry(n, tc.name+" "+rt.action)
				gotOwners, gotVia := decodeVia(rec)
				if rec.Action != rt.action || !slices.Equal(gotOwners, tc.wantOwners) || !equalVia(gotVia, tc.wantVia) {
					t.Fatalf("%s %s via: owners=%v via=%+v, want owners=%v via=%+v (raw=%s)",
						tc.name, rt.action, gotOwners, gotVia, tc.wantOwners, tc.wantVia, rec.Details)
				}
			}
		}
	})

	// SVG refusal with ?images=1 still records via_accounts and images_refused.
	nSVG := len(auditLog(t, w.st))
	stSVG, hdrSVG, _ := doGet(w.creds["shonly"], "/api/messages/"+svgSHA+"/html?images=1")
	if stSVG != http.StatusOK || !strings.Contains(hdrSVG.Get("Content-Security-Policy"), "img-src data:;") {
		t.Fatalf("svg /html?images=1: status=%d csp=%q", stSVG, hdrSVG.Get("Content-Security-Policy"))
	}
	svgRec := w.lastEntry(nSVG, "svg message.html")
	svgD := details(t, svgRec)
	svgOwners, svgVia := decodeVia(svgRec)
	if svgD["images"] != true || svgD["images_refused"] != "svg" || !slices.Equal(svgOwners, []int64{aID}) || !equalVia(svgVia, []store.ViaAccount{viaAInfo}) {
		t.Fatalf("svg message.html details: %s", svgRec.Details)
	}

	// Refused / missing-HTML requests write no audit entry and return the expected error status.
	for _, neg := range []struct {
		name       string
		cred       credential
		sha        string
		wantStatus int
		sub        string
	}{
		{"outsider on rich", w.creds["outsider"], rich, http.StatusNotFound, ""},
		{"own on unshared", w.creds["own"], unsharedSHA, http.StatusNotFound, ""},
		{"shared on unshared", w.creds["shonly"], unsharedSHA, http.StatusNotFound, ""},
		{"address on unshared", w.creds["addronly"], unsharedSHA, http.StatusNotFound, ""},
		{"mixed on unshared", w.creds["mixed"], unsharedSHA, http.StatusNotFound, ""},
		{"auditor on unshared", audCred, unsharedSHA, http.StatusNotFound, ""},
		{"auditor on ungranted folder", audCred, privFolderSHA, http.StatusNotFound, ""},
		{"auditor on out-of-period mail", audCred, oldSHA, http.StatusNotFound, ""},
		{"unbound auditor on rich", unboundAudCred, rich, http.StatusForbidden, "choose an audit case first"},
		{"address on out-of-period mail", w.creds["addronly"], novSHA, http.StatusNotFound, ""},
		{"auditor on plain-only mail", audCred, plainSHA, http.StatusNotFound, "message has no HTML body"},
	} {
		before := len(auditLog(t, w.st))
		st, _, body := doGet(neg.cred, "/api/messages/"+neg.sha+"/html")
		if st != neg.wantStatus || (neg.sub != "" && !strings.Contains(body, neg.sub)) {
			t.Fatalf("%s: status=%d (want %d) body=%q", neg.name, st, neg.wantStatus, body)
		}
		if entries := newEntries(t, w.st, before); neg.wantStatus == http.StatusForbidden {
			if len(entries) != 1 || entries[0].Action != "auditor.denied" {
				t.Fatalf("%s entries = %+v, want one auditor.denied", neg.name, entries)
			}
		} else if len(entries) != 0 {
			t.Fatalf("%s wrote audit entries on %d: %+v", neg.name, st, entries)
		}
	}

	// Revoking the auditor grant invalidates the bound session (401) without logging a read.
	if err := w.st.RevokeGrant(ctx, audGrant, &aID, &aID); err != nil {
		t.Fatal(err)
	}
	beforeRevoked := len(auditLog(t, w.st))
	if st, _, body := doGet(audCred, "/api/messages/"+rich+"/html"); st != http.StatusUnauthorized {
		t.Fatalf("revoked auditor on rich: status=%d body=%q", st, body)
	}
	if entries := newEntries(t, w.st, beforeRevoked); len(entries) != 0 {
		t.Fatalf("revoked auditor wrote audit entries: %+v", entries)
	}
}
