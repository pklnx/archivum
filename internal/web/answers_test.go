package web

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pklnx/archivum/internal/mime"
	"github.com/pklnx/archivum/internal/store"
)

// The turns for large answers (answers.go), on the clock of testing/synctest.

const mib = 1 << 20

// checkGate checks what the gate counts, and that it keeps nobody who
// neither holds nor waits.
func checkGate(t *testing.T, g *answerGate, used int64, users ...int64) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	if got := slices.Sorted(maps.Keys(g.users)); g.used != used || !slices.Equal(got, slices.Sorted(slices.Values(users))) {
		t.Fatalf("the gate counts %d bytes and the users %v, want %d and %v", g.used, got, used, users)
	}
}

// asUser is h for the user in X-User.
func asUser(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, _ := strconv.ParseInt(r.Header.Get("X-User"), 10, 64)
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), sessionKey{}, &store.Session{UserID: user})))
	})
}

// answerServer has the gates of a server and nothing else.
func answerServer(log io.Writer) *Server {
	return &Server{log: slog.New(slog.NewTextHandler(log, nil)),
		answers: newAnswerGate("answers", answersTotal, answersPerUser), streams: newAnswerGate("streams", streamsTotal, streamsPerUser),
		partWalks: newAnswerGate("part walks", partWalksTotal, partWalksPerUser)}
}

// serve runs a request of the user and returns its answer once it is done.
func serve(ctx context.Context, h http.Handler, method string, user int64) <-chan *httptest.ResponseRecorder {
	out := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		defer close(out)
		defer func() {
			if v := recover(); v != nil && v != http.ErrAbortHandler { //nolint:errorlint // the value itself
				panic(v)
			}
		}()
		r := httptest.NewRequestWithContext(ctx, method, "/api/x", http.NoBody)
		r.Header.Set("X-User", strconv.FormatInt(user, 10))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		out <- w
	}()
	return out
}

// TestGateBudget: what is granted never passes the total or a user's part,
// everything that fits is granted, and all of it comes back.
func TestGateBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := newAnswerGate("answers", answersTotal, answersPerUser)
		r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // test data
		byUser, total, most, mostUser := map[int64]int64{}, int64(0), int64(0), int64(0)
		for range 400 {
			user, n := r.Int64N(6), []int64{normalAnswer, normalAnswer, largeAnswer}[r.IntN(3)]
			comes, holds := time.Duration(r.IntN(60_000))*time.Millisecond, time.Duration(1+r.IntN(3000))*time.Millisecond
			go func() {
				time.Sleep(comes)
				turn, err := g.enter(t.Context(), user, n, answerWait)
				if err != nil {
					return
				}
				g.mu.Lock()
				byUser[user], total = byUser[user]+n, total+n
				most, mostUser = max(most, total), max(mostUser, byUser[user])
				g.mu.Unlock()
				time.Sleep(holds)
				g.mu.Lock()
				byUser[user], total = byUser[user]-n, total-n
				g.mu.Unlock()
				g.leave(turn)
			}()
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		// Full to the last byte: the numbers are multiples of 24 MiB.
		if most != answersTotal || mostUser != answersPerUser {
			t.Errorf("at most %d MiB in all and %d of one user, want %d and %d", most/mib, mostUser/mib, answersTotal/mib, answersPerUser/mib)
		}
		checkGate(t, g, 0)
	})
}

// TestTurnComesBack: a turn comes back when the handler returns, when it
// panics, and when the client leaves, while it is answered or waits.
func TestTurnComesBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := answerServer(io.Discard)
		end := make(chan func(), 1)
		h := asUser(s.bounded(route{pattern: "GET /api/x", answer: answerLarge, handler: http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case f := <-end:
				f()
			case <-r.Context().Done():
			}
		})}))
		for name, f := range map[string]func(){"return": func() {}, "panic": func() { panic(http.ErrAbortHandler) }} {
			c := serve(t.Context(), h, "GET", 1)
			synctest.Wait()
			checkGate(t, s.answers, largeAnswer, 1)
			end <- f
			<-c
			if s.answers.used != 0 {
				t.Errorf("%s: %d bytes stay counted", name, s.answers.used)
			}
			checkGate(t, s.answers, 0)
		}
		one, leaveOne := context.WithCancel(t.Context())
		two, leaveTwo := context.WithCancel(t.Context())
		first := serve(one, h, "GET", 1)
		synctest.Wait()
		second := serve(two, h, "GET", 1)
		synctest.Wait()
		if n := s.answers.users[1].waiting; n != 1 {
			t.Fatalf("%d wait, want 1", n)
		}
		leaveTwo()
		if w := <-second; w != nil {
			t.Errorf("a request that left while it waited was answered: %d", w.Code)
		}
		if n := s.answers.users[1].waiting + len(s.answers.waiting); n != 0 {
			t.Errorf("%d still wait", n)
		}
		leaveOne()
		<-first
		checkGate(t, s.answers, 0)
	})
}

// TestGateOrder: first come, first served. A request over its user's limit
// lets the others pass, but not a later one of the same user; one that does
// not fit into the total lets nobody pass.
func TestGateOrder(t *testing.T) {
	// enter asks for a turn and notes when it is granted.
	type asked struct {
		turn *answerTurn
		err  error
	}
	newGate := func(t *testing.T) (*answerGate, *[]string, func(name string, user, n int64) *asked) {
		g, order := newAnswerGate("answers", answersTotal, answersPerUser), &[]string{}
		return g, order, func(name string, user, n int64) *asked {
			a := &asked{}
			go func() {
				a.turn, a.err = g.enter(t.Context(), user, n, answerWait)
				if a.err == nil {
					g.mu.Lock()
					*order = append(*order, name)
					g.mu.Unlock()
				}
			}()
			synctest.Wait()
			return a
		}
	}
	check := func(t *testing.T, order *[]string, want ...string) {
		t.Helper()
		synctest.Wait()
		// Those granted at the same moment note it in any order.
		if !slices.Equal(slices.Sorted(slices.Values(*order)), slices.Sorted(slices.Values(want))) {
			t.Fatalf("granted %q, want %q", *order, want)
		}
	}

	t.Run("first come, first served", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, order, enter := newGate(t)
			a, b, c := enter("a", 1, largeAnswer), enter("b", 2, largeAnswer), enter("c", 3, largeAnswer)
			enter("d", 4, largeAnswer)
			enter("e", 5, largeAnswer)
			enter("f", 6, largeAnswer)
			check(t, order, "a", "b", "c")
			for i, x := range []*asked{b, a, c} {
				g.leave(x.turn)
				check(t, order, []string{"a", "b", "c", "d", "e", "f"}[:4+i]...)
			}
		})
	})
	t.Run("a user at the limit", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, order, enter := newGate(t)
			own := enter("own", 1, largeAnswer)
			enter("own large", 1, largeAnswer)
			enter("other", 2, largeAnswer)
			check(t, order, "own", "other")
			enter("own list", 1, normalAnswer) // would fit
			check(t, order, "own", "other")
			g.leave(own.turn)
			check(t, order, "own", "other", "own large", "own list")
		})
	})
	t.Run("the total", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g, order, enter := newGate(t)
			a, _, _ := enter("a", 1, largeAnswer), enter("b", 2, largeAnswer), enter("c", 3, largeAnswer)
			enter("large", 4, largeAnswer)
			enter("list", 5, normalAnswer) // would fit
			check(t, order, "a", "b", "c")
			g.leave(a.turn)
			check(t, order, "a", "b", "c", "large", "list")
		})
	})
	// Lists of one user, one after the other in each of three workers, do
	// not keep that user's own large answer waiting.
	t.Run("own lists", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			g := newAnswerGate("answers", answersTotal, answersPerUser)
			ctx, stop := context.WithCancel(t.Context())
			var lists atomic.Int64
			for i := range 3 {
				go func() {
					time.Sleep(time.Duration(i) * time.Second / 3)
					for ctx.Err() == nil {
						turn, err := g.enter(ctx, 1, normalAnswer, answerWait)
						if err != nil {
							return
						}
						lists.Add(1)
						time.Sleep(time.Second)
						g.leave(turn)
					}
				}()
			}
			time.Sleep(5500 * time.Millisecond)
			begin, before := time.Now(), lists.Load()
			turn, err := g.enter(ctx, 1, largeAnswer, answerWait)
			if err != nil || time.Since(begin) > time.Second || lists.Load() != before {
				t.Fatalf("the large answer after %v and %d later lists: %v", time.Since(begin), lists.Load()-before, err)
			}
			g.leave(turn)
			stop()
			time.Sleep(2 * time.Second)
			synctest.Wait()
			checkGate(t, g, 0)
		})
	})
}

// TestGateShrinks: from its first write on, an answer counts with the size
// it has, so the next one can start while it is sent. One written in pieces
// and one in the streams keep what they took.
func TestGateShrinks(t *testing.T) {
	for _, c := range []struct {
		name  string
		size  answerSize
		begin int64
		sent  int64
	}{
		{"list", answerDefault, normalAnswer, 1000},
		{"large", answerLarge, largeAnswer, 1000},
		{"pieces", answerPieces, normalAnswer, normalAnswer},
		{"stream", answerStream, 1, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, step := answerServer(io.Discard), make(chan struct{})
				g := s.answers
				if c.size == answerStream {
					g = s.streams
				}
				done := serve(t.Context(), asUser(s.bounded(route{pattern: "GET /api/x", access: accessRead, answer: c.size, handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					<-step
					_, _ = w.Write(make([]byte, 1000))
					<-step
					_, _ = w.Write(make([]byte, 5000))
					<-step
				})})), "GET", 1)
				for _, want := range []int64{c.begin, c.sent, c.sent} {
					synctest.Wait()
					checkGate(t, g, want, 1)
					step <- struct{}{}
				}
				<-done
				checkGate(t, g, 0)
			})
		})
	}
}

// TestGateWait: a request without a turn gets 429 after exactly 40 seconds,
// and at once when too many wait already.
func TestGateWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs syncWriter
		s := answerServer(&logs)
		h := asUser(s.bounded(route{pattern: "GET /api/x", access: accessRead, handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "answer")
		})}))
		refused := func(what string, w *httptest.ResponseRecorder) {
			t.Helper()
			want := `{"error":"too many requests are being answered; try again later","code":"answers_busy","retryAfter":5}`
			if w.Code != 429 || w.Header().Get("Retry-After") != "5" || strings.TrimSpace(w.Body.String()) != want {
				t.Fatalf("%s: %d, Retry-After %q, %s", what, w.Code, w.Header().Get("Retry-After"), w.Body)
			}
		}
		held := hold(t, s.answers, 1, answersPerUser)
		begin := time.Now()
		w := <-serve(t.Context(), h, "GET", 1)
		if refused("without a turn", w); time.Since(begin) != 40*time.Second {
			t.Errorf("429 after %v, want 40 s", time.Since(begin))
		}
		// A turn at the last moment counts.
		c := serve(t.Context(), h, "GET", 1)
		time.Sleep(40*time.Second - 1)
		s.answers.leave(held)
		if w := <-c; w.Code != 200 || w.Body.String() != "answer" {
			t.Errorf("a turn after just under 40 s: %d %s", w.Code, w.Body)
		}

		// 128 of a user wait, 512 of all.
		for u := range int64(2) {
			hold(t, s.answers, 1+u, answersPerUser)
		}
		last := hold(t, s.answers, 3, answersTotal-2*answersPerUser)
		var waiting []<-chan *httptest.ResponseRecorder
		ask := func(user int64) {
			waiting = append(waiting, serve(t.Context(), h, "GET", user))
			synctest.Wait()
		}
		for range 128 {
			ask(1)
		}
		begin = time.Now()
		refused("the 129th of a user", <-serve(t.Context(), h, "GET", 1))
		for i := range 3 * 128 {
			ask(int64(10 + i/100))
		}
		refused("the 513th of all", <-serve(t.Context(), h, "GET", 50))
		if time.Since(begin) != 0 {
			t.Errorf("refused after %v, want at once", time.Since(begin))
		}
		if len(s.answers.waiting) != 512 {
			t.Errorf("%d wait, want 512", len(s.answers.waiting))
		}
		s.answers.leave(last)
		answered := 0
		for _, c := range waiting {
			if w := <-c; w.Code == 200 {
				answered++
			} else {
				refused("one that waited", w)
			}
		}
		if answered != 3*128 {
			t.Errorf("%d of those that waited were answered, want those of the users below their limit", answered)
		}
		// One line a minute, with the number of refusals since the last.
		lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
		want := `level=WARN msg="answers refused: too many in progress" user_id=1 kind=answers used=125829120 used_by_user=125829120 waiting=0 refused=1`
		if len(lines) != 2 || !strings.HasSuffix(lines[0], want) || !strings.HasSuffix(lines[1], "refused=3") {
			t.Errorf("logged %d lines, the first ones %q", len(lines), lines[:min(4, len(lines))])
		}
	})
}

// slowMail is a mail that takes a millisecond for each piece read of it, and
// walks tells which requests read through theirs: from the first piece to
// the first byte of the answer.
type slowMail struct {
	*strings.Reader
	walks *partWalks
	user  int64
	on    bool
}

type partWalks struct {
	mu         sync.Mutex
	now, begun int
	byUser     map[int64]int
}

func (p *partWalks) add(user int64, n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.now, p.byUser[user] = p.now+n, p.byUser[user]+n
	if n < 0 {
		p.begun++
	}
}

func (m *slowMail) Read(p []byte) (int, error) {
	if !m.on {
		m.on = true
		m.walks.add(m.user, 1)
	}
	time.Sleep(time.Millisecond)
	return m.Reader.Read(p)
}

// partMail is a mail of three attachments, each with a long header.
var partMail = func() string {
	part := "--b\r\nContent-Type: application/x-part\r\n" + strings.Repeat("X-Field: value\r\n", 1000) + "\r\nbody\r\n"
	return "Subject: s\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n" + strings.Repeat(part, 3) + "--b--\r\n"
}()

// TestPartWalks: only a few requests read through a mail for an attachment
// at the same time, in both passes. One that sends its attachment is none of
// them, so clients that do not read keep nobody waiting.
func TestPartWalks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, walks, read := answerServer(io.Discard), &partWalks{byUser: map[int64]int{}}, make(chan struct{})
		h := asUser(s.bounded(route{pattern: "GET /api/x", answer: answerStream, handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			m := &slowMail{Reader: strings.NewReader(partMail), walks: walks, user: userID(r)}
			w = &answerWriter{ResponseWriter: w, first: func(int) {
				walks.add(m.user, -1)
				<-read
			}}
			s.sendPart(w, r, m, 2, func(mime.Part) bool { return true })
		})}))
		var answers []<-chan *httptest.ResponseRecorder
		for i := range streamsTotal {
			answers = append(answers, serve(t.Context(), h, "GET", int64(1+i%3)))
		}
		// The mails are read at full milliseconds; in between, everybody
		// who can go on has.
		most, mostUser := 0, 0
		time.Sleep(time.Millisecond / 2)
		for range 10_000 {
			walks.mu.Lock()
			most = max(most, walks.now)
			for _, n := range walks.byUser {
				mostUser = max(mostUser, n)
			}
			walks.mu.Unlock()
			time.Sleep(time.Millisecond)
		}
		if most != partWalksTotal || mostUser != partWalksPerUser || walks.begun != streamsTotal {
			t.Errorf("%d walks at a time, %d of one user, and %d answers begun, want %d, %d and %d",
				most, mostUser, walks.begun, partWalksTotal, partWalksPerUser, streamsTotal)
		}
		checkGate(t, s.partWalks, 0)
		checkGate(t, s.streams, streamsTotal, 1, 2, 3)
		close(read)
		for _, a := range answers {
			if w := <-a; w.Code != 200 || w.Body.String() != "body" {
				t.Fatalf("%d %q", w.Code, w.Body)
			}
		}
		checkGate(t, s.streams, 0)
	})
}

// TestPartWalkWait: a request for an attachment waits for its turn to read
// through the mail as long as an answer may take, and its turn comes back
// however it ends.
func TestPartWalkWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := answerServer(io.Discard)
		ask := func(ctx context.Context, method string, n int, audit func(mime.Part) bool) <-chan *httptest.ResponseRecorder {
			return serve(ctx, asUser(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				s.sendPart(w, r, strings.NewReader(partMail), n, audit)
			})), method, 1)
		}
		yes := func(mime.Part) bool { return true }
		held := hold(t, s.partWalks, 1, partWalksPerUser)
		begin := time.Now()
		if w := <-ask(t.Context(), "GET", 2, yes); w.Code != 429 || w.Header().Get("Retry-After") != "5" || time.Since(begin) != answerTime {
			t.Errorf("without a turn: %d after %v", w.Code, time.Since(begin))
		}
		ctx, leave := context.WithCancel(t.Context())
		gone := ask(ctx, "GET", 2, yes)
		synctest.Wait()
		leave()
		if w := <-gone; w != nil {
			t.Errorf("a request that left while it waited was answered: %d", w.Code)
		}
		checkGate(t, s.partWalks, partWalksPerUser, 1)
		s.partWalks.leave(held)
		// The second pass, too, ends with the request.
		ctx, leave = context.WithCancel(t.Context())
		if w := <-ask(ctx, "GET", 2, func(mime.Part) bool { leave(); return true }); w != nil {
			t.Errorf("a request that left between the passes was answered: %d %q", w.Code, w.Body)
		}
		checkGate(t, s.partWalks, 0)
		held = hold(t, s.partWalks, 1, partWalksPerUser)
		// With two users at their limit a third gets a turn at once.
		other := hold(t, s.partWalks, 2, partWalksPerUser)
		begin = time.Now()
		w := httptest.NewRecorder()
		s.sendPart(w, httptest.NewRequestWithContext(context.WithValue(t.Context(), sessionKey{}, &store.Session{UserID: 3}), "GET", "/api/x", http.NoBody), strings.NewReader(partMail), 2, yes)
		if w.Code != 200 || time.Since(begin) != 0 {
			t.Errorf("a third user: %d after %v", w.Code, time.Since(begin))
		}
		s.partWalks.leave(other)
		late := ask(t.Context(), "GET", 2, yes)
		time.Sleep(answerTime - 1)
		s.partWalks.leave(held)
		if w := <-late; w.Code != 200 || w.Body.String() != "body" {
			t.Errorf("a turn just in time: %d %q", w.Code, w.Body)
		}
		checkGate(t, s.partWalks, 0)
		for _, c := range []struct {
			what, method string
			n            int
			audit        func(mime.Part) bool
		}{
			{"HEAD", "HEAD", 2, yes},
			{"no such part", "GET", 3, yes},
			{"no entry", "GET", 2, func(mime.Part) bool { return false }},
			{"panic", "GET", 2, func(mime.Part) bool { panic(http.ErrAbortHandler) }},
		} {
			<-ask(t.Context(), c.method, c.n, c.audit)
			if s.partWalks.used != 0 {
				t.Errorf("%s: the turn is not back", c.what)
			}
			checkGate(t, s.partWalks, 0)
		}
	})
}

// hold takes a turn that is free.
func hold(t *testing.T, g *answerGate, user, n int64) *answerTurn {
	t.Helper()
	turn, err := g.enter(t.Context(), user, n, answerWait)
	if err != nil {
		t.Fatal(err)
	}
	return turn
}

// needsMore is a handler whose first try, which takes a while, loads too
// much, and whose second one answers. tries gets the time of each.
func needsMore(s *Server, takes time.Duration, tries *[]time.Time) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*tries = append(*tries, time.Now())
		if time.Sleep(takes); len(*tries) == 1 {
			s.fail(w, r, 500, "cannot list", fmt.Errorf("list: %w", store.ErrTooMuchData))
			return
		}
		_, _ = io.WriteString(w, "answer")
	})
}

// TestSecondTryWait: the waits for both turns together end after 40
// seconds. The time the first try takes does not count.
func TestSecondTryWait(t *testing.T) {
	for _, c := range []struct {
		name   string
		frees  time.Duration // when the second turn is free, after the first try
		status int
		after  time.Duration
	}{
		{"never", time.Hour, 429, 50 * time.Second},
		{"just too late", 25*time.Second + 1, 429, 50 * time.Second},
		{"in time", 25*time.Second - 1, 200, 60*time.Second - 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := answerServer(io.Discard)
				var tries []time.Time
				h := asUser(s.bounded(route{pattern: "GET /api/x", access: accessRead, handler: needsMore(s, 10*time.Second, &tries)}))
				first := hold(t, s.answers, 1, answersPerUser)
				begin := time.Now()
				answer := serve(t.Context(), h, "GET", 1)
				time.Sleep(15 * time.Second)
				// Room for the first turn, but not for the second.
				s.answers.resize(first, answersPerUser-normalAnswer)
				go func() {
					time.Sleep(10*time.Second + c.frees)
					s.answers.leave(first)
				}()
				w := <-answer
				if w.Code != c.status || time.Since(begin) != c.after {
					t.Errorf("%d after %v, want %d after %v", w.Code, time.Since(begin), c.status, c.after)
				}
				if want := 1 + (c.status / 100 % 4 / 2); len(tries) != want {
					t.Errorf("%d tries, want %d", len(tries), want)
				}
				time.Sleep(2 * time.Hour)
			})
		})
	}
}

// TestGateTwoUsers: with two users at their limit a third still gets the
// large turn of a second try at once.
func TestGateTwoUsers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := answerServer(io.Discard)
		for u := range int64(2) {
			hold(t, s.answers, 1+u, answersPerUser)
		}
		var tries []time.Time
		begin := time.Now()
		w := <-serve(t.Context(), asUser(s.bounded(route{pattern: "GET /api/x", access: accessRead, handler: needsMore(s, 0, &tries)})), "GET", 3)
		if w.Code != 200 || len(tries) != 2 || time.Since(begin) != 0 {
			t.Errorf("%d in %d tries after %v", w.Code, len(tries), time.Since(begin))
		}
	})
}

// TestOneTryOnly: a POST and a stream never run twice, and an answer that is
// too large in its last try says so.
func TestOneTryOnly(t *testing.T) {
	for _, c := range []struct {
		pattern string
		size    answerSize
		tries   int
	}{
		{"GET /api/x", answerDefault, 2}, {"GET /api/x", answerLarge, 2}, {"GET /api/x", answerPieces, 2},
		{"GET /api/x", answerStream, 1}, {"POST /api/x", answerLarge, 1},
	} {
		var logs syncWriter
		s, tries := answerServer(&logs), 0
		w := <-serve(t.Context(), asUser(s.bounded(route{pattern: c.pattern, access: accessRead, answer: c.size, handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tries++
			s.failStore(w, r, store.ErrTooMuchData)
		})})), "GET", 1)
		if tries != c.tries || w.Code != 500 || strings.TrimSpace(w.Body.String()) != `{"error":"the answer is too large","code":"answer_too_large"}` {
			t.Errorf("%s, size %d: %d tries, %d %s", c.pattern, c.size, tries, w.Code, w.Body)
		}
		if n := strings.Count(logs.String(), "\n"); n != 1 || !strings.Contains(logs.String(), `level=ERROR msg="answer too large"`) || !strings.Contains(logs.String(), "user_id=1") {
			t.Errorf("logged %q", logs.String())
		}
	}
}

// TestAnswerDeadline: a client has 5 minutes to read an answer, from its
// first byte, however long the answer took to begin.
func TestAnswerDeadline(t *testing.T) {
	for _, before := range []time.Duration{0, 4 * time.Minute, 6 * time.Minute} {
		t.Run(before.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := answerServer(io.Discard)
				var first, cut time.Time
				client := pipeClient(t, asUser(s.bounded(route{pattern: "GET /api/x", answer: answerLarge, handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					time.Sleep(before)
					first = time.Now()
					for {
						if _, err := w.Write(make([]byte, 64<<10)); err != nil {
							cut = time.Now()
							return
						}
						time.Sleep(time.Minute) // more than one write before the end
					}
				})})))
				req, _ := http.NewRequestWithContext(t.Context(), "GET", "http://archive/", http.NoBody)
				req.Header.Set("X-User", "1")
				resp, err := client.Do(req)
				if err != nil {
					t.Fatalf("no answer after %v: %v", before, err)
				}
				// Reads for three minutes, then no more.
				if _, err := io.CopyN(io.Discard, resp.Body, 3*64<<10); err != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Hour)
				synctest.Wait()
				if got := cut.Sub(first); got != 5*time.Minute {
					t.Errorf("cut %v after the first byte, want 5 minutes", got)
				}
				_ = resp.Body.Close()
				synctest.Wait()
				checkGate(t, s.answers, 0)
			})
		})
	}
}

// TestEveryRouteBounded: every route under /api/ that reads for a user takes
// a turn, a new one too. Those that do not are listed here, and so are those
// that take another turn than a list.
func TestEveryRouteBounded(t *testing.T) {
	exempt := []string{
		// No login, or before it.
		"GET /api/openapi.json", "GET /api/version", "GET /api/session",
		"GET /api/metrics", // for monitoring; a few numbers
	}
	sizes := map[string]answerSize{
		"GET /api/messages/{sha}": answerLarge, "GET /api/messages/{sha}/html": answerLarge,
		"GET /api/accounts/{name}/server-folders": answerLarge, "POST /api/accounts/{name}/fills/folders": answerLarge,
		"GET /api/messages/{sha}/raw": answerStream, "GET /api/messages/{sha}/parts/{n}": answerStream,
		"GET /api/offline/accounts": answerPieces,
	}
	var without []string
	for _, rt := range (&Server{}).routes() {
		_, other := sizes[rt.pattern]
		if rt.answer != sizes[rt.pattern] {
			t.Errorf("%s takes %d, want %d", rt.pattern, rt.answer, sizes[rt.pattern])
		}
		delete(sizes, rt.pattern)
		switch get := strings.HasPrefix(rt.pattern, "GET /api/"); {
		case get && !rt.takesTurn():
			without = append(without, rt.pattern)
		case !get && !other && rt.takesTurn():
			t.Errorf("%s takes a turn", rt.pattern)
		}
	}
	slices.Sort(without)
	if slices.Sort(exempt); !slices.Equal(without, exempt) {
		t.Errorf("without a turn: %q\nwant %q", without, exempt)
	}
	for pattern := range sizes {
		t.Errorf("no route %s", pattern)
	}
}

// TestHandlerBounded: the server's handler asks the gates: with no place to
// wait, every route that takes a turn answers 429 and no other does.
func TestHandlerBounded(t *testing.T) {
	f := newAuthFixture(t)
	admin := f.addUser("admin", keyPassword, true)
	f.loginOK("admin", keyPassword)
	for _, g := range []*answerGate{f.server.answers, f.server.streams} {
		g.users[admin.ID] = &answerUser{waiting: waitingPerUser}
	}
	n := 0
	for _, rt := range f.server.routes() {
		method, path, _ := strings.Cut(rt.pattern, " ")
		if method != "GET" || !strings.HasPrefix(path, "/api/") || rt.access == accessOffline || rt.access == accessAnnotate {
			continue // no session; TestAnnotationBounded has the latter
		}
		path = pathParam.ReplaceAllString(path, "1")
		resp, out := f.do("GET", path, nil)
		if busy := resp.StatusCode == 429 && out["code"] == "answers_busy"; busy != rt.takesTurn() {
			t.Errorf("GET %s: %d %v", path, resp.StatusCode, out)
		}
		n++
	}
	if n < 35 {
		t.Errorf("only %d routes checked", n)
	}
	for _, g := range []*answerGate{f.server.answers, f.server.streams} {
		delete(g.users, admin.ID)
	}
}

// stringRecorder notes the calls of Write and WriteString.
type stringRecorder struct {
	*httptest.ResponseRecorder
	writes, strings int
	deadline        time.Time
}

func (r *stringRecorder) Write(p []byte) (int, error) {
	r.writes++
	return r.ResponseRecorder.Write(p)
}

func (r *stringRecorder) WriteString(p string) (int, error) {
	r.strings++
	return r.ResponseRecorder.WriteString(p)
}

func (r *stringRecorder) SetWriteDeadline(d time.Time) error { r.deadline = d; return nil }

// TestWriterPasses: a handler behind a gate still reaches what its writer
// can do: Flush, the deadline, ranges, HEAD, and strings without a copy.
func TestWriterPasses(t *testing.T) {
	run := func(method, ranges string, h http.HandlerFunc) *stringRecorder {
		s := answerServer(io.Discard)
		w := &stringRecorder{ResponseRecorder: httptest.NewRecorder()}
		r := httptest.NewRequestWithContext(t.Context(), method, "/api/x", http.NoBody)
		if ranges != "" {
			r.Header.Set("Range", ranges)
		}
		s.bounded(route{pattern: "GET /api/x", access: accessRead, answer: answerStream, handler: h}).ServeHTTP(w, r)
		return w
	}
	w := run("GET", "", func(w http.ResponseWriter, _ *http.Request) {
		if _, err := io.WriteString(w, "text"); err != nil {
			t.Error(err)
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	})
	if w.strings != 1 || w.writes != 0 || !w.Flushed || w.deadline.IsZero() || w.Body.String() != "text" {
		t.Errorf("a string: %d writes, %d of strings, flushed %v, deadline %v, %q", w.writes, w.strings, w.Flushed, w.deadline, w.Body)
	}
	content := func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader("0123456789"))
	}
	if w := run("GET", "bytes=2-4", content); w.Code != 206 || w.Body.String() != "234" {
		t.Errorf("a range: %d %q", w.Code, w.Body)
	}
	if w := run("HEAD", "", content); w.Code != 200 || w.Body.Len() != 0 || w.Header().Get("Content-Length") != "10" {
		t.Errorf("HEAD: %d %q %v", w.Code, w.Body, w.Header())
	}
}

// TestEncodeExact: the body of an answer is what encodeJSON makes of it, in
// memory of its size.
func TestEncodeExact(t *testing.T) {
	v := map[string]any{"text": strings.Repeat("<a&\u2028", 10_000), "at": time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("", 3600)), "none": nil}
	want, err := encodeJSON(v)
	if err != nil {
		t.Fatal(err)
	}
	got, err := encodeExact(v)
	if err != nil || strings.TrimSpace(string(got)) != strings.TrimSpace(string(want)) || cap(got) > len(got)+1 {
		t.Errorf("%d bytes in memory of %d, want the %d of encodeJSON; %v", len(got), cap(got), len(want), err)
	}
	if _, err := encodeExact(func() {}); err == nil {
		t.Error("a function was encoded")
	}
}

// TestContentTurnBehindGate: with buffers a quarter larger than the answers,
// a request that the gate let in gets its turn in the content queue without
// waiting, whatever answers others and the user themselves leave unread.
// Buffers can be larger (about twice the answer for mostly plain text), and
// then it can wait there for clients. Counter-proof: a contentPerUser or
// contentTotal of 8 MiB less.
func TestContentTurnBehindGate(t *testing.T) {
	const roomUser, roomTotal = answersPerUser - largeAnswer, answersTotal - largeAnswer
	for _, c := range []struct {
		name   string
		unread map[int64][]int64
		user   int64
	}{
		{"own answers", map[int64][]int64{1: {roomUser}}, 1},
		{"many own answers", map[int64][]int64{1: {roomUser / 4, roomUser / 4, roomUser / 4, roomUser / 4}}, 1},
		{"two users at their limit", map[int64][]int64{1: {answersPerUser}, 2: {answersPerUser}}, 3},
		{"others and own", map[int64][]int64{1: {roomTotal - answersPerUser - roomUser}, 2: {answersPerUser}, 3: {roomUser}}, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g, q := newAnswerGate("answers", answersTotal, answersPerUser), newContentQueue()
				for user, sizes := range c.unread {
					for _, n := range sizes {
						turn := hold(t, g, user, n)
						defer g.leave(turn)
						in, err := q.enter(t.Context(), user, min(n, contentJSONMax))
						if err != nil {
							t.Fatal(err)
						}
						in.done(n * 5 / 4) // the buffer of the answer
						defer in.leave()
					}
				}
				turn := hold(t, g, c.user, largeAnswer) // fails if it would wait
				defer g.leave(turn)
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				in, err := q.enter(ctx, c.user, contentJSONMax)
				if err != nil {
					t.Fatalf("let in by the gate, but it waits in the content queue: %v", err)
				}
				in.leave()
			})
		})
	}
}

// TestContentTurnsAndGate: message views of several users, more than fit the
// gate, all get their answer: who holds a turn of the gate waits for a build
// place only, and who builds waits for nobody. Two are built at a time.
// Counter-proof: a build that takes a second turn of the gate.
func TestContentTurnsAndGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := answerServer(io.Discard)
		s.contentQueue = newContentQueue()
		var mu sync.Mutex
		now, most := 0, 0
		body := make([]byte, 1<<20)
		h := asUser(s.bounded(route{pattern: "GET /api/x", answer: answerLarge, handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.contentTurn(w, r, contentJSONMax, func() (int64, func()) {
				mu.Lock()
				now++
				most = max(most, now)
				mu.Unlock()
				time.Sleep(time.Second)
				mu.Lock()
				now--
				mu.Unlock()
				return int64(len(body)), func() { s.writeRawJSON(w, http.StatusOK, body) }
			})
		})}))
		var answers []<-chan *httptest.ResponseRecorder
		for i := range 30 {
			answers = append(answers, serve(t.Context(), h, "GET", int64(1+i%3)))
		}
		for i, a := range answers {
			if w := <-a; w.Code != http.StatusOK || w.Body.Len() != len(body) {
				t.Errorf("request %d: %d with %d bytes", i, w.Code, w.Body.Len())
			}
		}
		if most != contentBuilds {
			t.Errorf("%d builds at a time, want %d", most, contentBuilds)
		}
		checkGate(t, s.answers, 0)
		if q := s.contentQueue; q.held != 0 || q.building != 0 || len(q.users) != 0 {
			t.Errorf("left in the content queue: %d bytes, %d builds, %d users", q.held, q.building, len(q.users))
		}
	})
}
