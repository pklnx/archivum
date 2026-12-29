package web

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pklnx/archivum/internal/store"
)

// Large answers. An answer is in memory as a whole while it is made and
// sent, so every request that can get a large one takes a turn first:
// answerGate sets memory aside for it, up to a limit for each user and for
// the server. What the request then loads from the database is counted
// (store.WithReadLimit). A request that needs more than the first limit
// gives everything back and runs once more with a larger one (bounded).
//
// The numbers belong together, to the soft memory limit of serve and to the
// web server's share of the memory in docs/guide/operations.md; they are no
// settings.
const (
	answersTotal   = 336 << 20 // two users at their limit and one large answer
	answersPerUser = 120 << 20 // a large answer and a normal one

	normalAnswer = 24 << 20 // the longest lists
	largeAnswer  = 96 << 20 // the largest messages and folder lists, and every second try

	normalRead = 8 << 20  // what the queries of a request may load
	largeRead  = 64 << 20 // the same in its second try

	// Attachments and original files pass in pieces: they are counted, not
	// measured.
	streamsTotal   = 96
	streamsPerUser = 32
	// Finding a part means reading the mail up to it, with the header of one
	// part after the other in memory. Only a few streams do that at a time.
	// None of them waits for a client, so the next one always gets its turn,
	// and with two users at their limit a third gets one at once.
	partWalksTotal   = 6
	partWalksPerUser = 2

	// answerWait is how long a request waits for its turns, both together:
	// less than the 60 seconds after which nginx gives up.
	answerWait  = 40 * time.Second
	answerRetry = 5 * time.Second // the Retry-After of a 429
	// The most requests that wait. More get their 429 at once.
	waitingPerUser = 128
	waitingTotal   = 512

	// answerTime is the time to read an answer, from its first byte.
	answerTime = 5 * time.Minute
)

// errAnswersBusy: no turn within answerWait, or too many already wait.
var errAnswersBusy = errors.New("too many requests are being answered; try again later")

// The codes of apiError and retryJSON for large answers.
const (
	errCodeAnswersBusy    = "answers_busy"
	errCodeAnswerTooLarge = "answer_too_large"
)

// answerSize is what a route takes from a gate.
type answerSize int

const (
	// answerDefault, the zero value: normalAnswer for a GET under /api/
	// that needs a login, nothing for any other route. POST /api/annotations
	// takes its turn itself.
	answerDefault answerSize = iota
	answerLarge              // largeAnswer at once
	// answerPieces: normalAnswer to the end. The handler sends its answer
	// while it reads it, so the first write does not tell the size.
	answerPieces
	answerStream // a place among the streams
)

// takesTurn reports whether requests to the route go through a gate. A
// metrics request reads a few numbers for monitoring, which must work on a
// busy server too.
func (rt route) takesTurn() bool {
	if rt.answer != answerDefault {
		return true
	}
	return strings.HasPrefix(rt.pattern, "GET /api/") && rt.access != accessPublic && rt.access != accessLogin && rt.access != accessMetrics
}

// answerGate hands out turns, first come, first served. A turn takes part of
// what the gate has: bytes for answers, places for streams.
type answerGate struct {
	kind           string // for the log
	total, perUser int64

	mu      sync.Mutex
	used    int64
	users   map[int64]*answerUser // those that hold or wait
	waiting []*answerTurn

	// refused counts the refusals since the last line in the log.
	refused int
	logged  time.Time
}

type answerUser struct {
	used    int64
	waiting int
}

type answerTurn struct {
	user, n int64
	ready   chan struct{} // closed when the turn is granted
}

func newAnswerGate(kind string, total, perUser int64) *answerGate {
	return &answerGate{kind: kind, total: total, perUser: perUser, users: map[int64]*answerUser{}}
}

// enter waits up to wait for a turn of n. The caller gives it back with
// leave. An error is errAnswersBusy or that of ctx.
func (g *answerGate) enter(ctx context.Context, user, n int64, wait time.Duration) (*answerTurn, error) {
	t := &answerTurn{user: user, n: n, ready: make(chan struct{})}
	if !g.queue(t) {
		return nil, errAnswersBusy
	}
	timeout := time.NewTimer(wait)
	defer timeout.Stop()
	var err error
	select {
	case <-t.ready:
		return t, nil
	case <-ctx.Done():
		err = ctx.Err()
	case <-timeout.C:
		err = errAnswersBusy
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	select {
	case <-t.ready: // at the same moment
		return t, nil
	default:
	}
	g.waiting = slices.DeleteFunc(g.waiting, func(o *answerTurn) bool { return o == t })
	g.users[user].waiting--
	g.forget(user)
	g.grant()
	return nil, err
}

// queue puts t at the end, or reports that too many wait already.
func (g *answerGate) queue(t *answerTurn) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	u := g.users[t.user]
	if u == nil {
		u = &answerUser{}
		g.users[t.user] = u
	}
	if u.waiting >= waitingPerUser || len(g.waiting) >= waitingTotal {
		g.forget(t.user)
		return false
	}
	u.waiting++
	g.waiting = append(g.waiting, t)
	g.grant()
	return true
}

// grant hands out turns in the order of the queue. A request over the limit
// of its user is passed over, and with it the later ones of the same user,
// which would otherwise keep a large one waiting for ever. One that does not
// fit into the total stops the queue for the same reason. Called with mu
// held.
func (g *answerGate) grant() {
	full, fullUsers := false, map[int64]bool{}
	g.waiting = slices.DeleteFunc(g.waiting, func(t *answerTurn) bool {
		u := g.users[t.user]
		switch {
		case full || fullUsers[t.user]:
			return false
		case u.used+t.n > g.perUser:
			fullUsers[t.user] = true
			return false
		case g.used+t.n > g.total:
			full = true
			return false
		}
		u.waiting--
		u.used += t.n
		g.used += t.n
		close(t.ready)
		return true
	})
}

// resize sets what a granted turn takes to the n that its answer really has.
func (g *answerGate) resize(t *answerTurn, n int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.take(t, n)
	g.grant()
}

// leave gives a granted turn back.
func (g *answerGate) leave(t *answerTurn) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.take(t, 0)
	g.forget(t.user)
	g.grant()
}

// take changes what t holds to n. Called with mu held.
func (g *answerGate) take(t *answerTurn, n int64) {
	g.used += n - t.n
	g.users[t.user].used += n - t.n
	t.n = n
}

// forget drops a user who neither holds nor waits. Called with mu held.
func (g *answerGate) forget(user int64) {
	if u := g.users[user]; u.used == 0 && u.waiting == 0 {
		delete(g.users, user)
	}
}

// logRefusal logs a refused request, at most one line a minute.
func (g *answerGate) logRefusal(log *slog.Logger, user int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refused++
	now := time.Now()
	if !g.logged.IsZero() && now.Sub(g.logged) < time.Minute {
		return
	}
	var own int64
	if u := g.users[user]; u != nil {
		own = u.used
	}
	log.Warn("answers refused: too many in progress", "user_id", user, "kind", g.kind,
		"used", g.used, "used_by_user", own, "waiting", len(g.waiting), "refused", g.refused)
	g.logged, g.refused = now, 0
}

// answerWriter is the ResponseWriter of a request with a turn.
type answerWriter struct {
	http.ResponseWriter
	// first runs before the first write, with its size.
	first func(size int)
	// retry: there is a second try. again: the request needs it, and
	// nothing was written.
	retry, again bool
}

// Unwrap lets http.ResponseController reach the connection.
func (a *answerWriter) Unwrap() http.ResponseWriter { return a.ResponseWriter }

func (a *answerWriter) Write(p []byte) (int, error) {
	a.begin(len(p))
	return a.ResponseWriter.Write(p)
}

// WriteString keeps io.WriteString from copying a long string.
func (a *answerWriter) WriteString(p string) (int, error) {
	a.begin(len(p))
	return io.WriteString(a.ResponseWriter, p)
}

func (a *answerWriter) begin(size int) {
	if a.first != nil {
		a.first(size)
		a.first = nil
	}
}

// bounded is the route's handler behind a gate, or the handler itself for a
// route that takes no turn.
//
// A GET that loads more than normalRead runs a second time. So its handler
// must write nothing, no audit entry either, before its last read; fail then
// writes nothing too. Between the tries the request holds nothing: neither
// its turn nor a database connection. A POST never runs twice.
func (s *Server) bounded(rt route) http.Handler {
	if !rt.takesTurn() {
		return rt.handler
	}
	gate, size, read := s.answers, int64(normalAnswer), normalRead
	switch rt.answer {
	case answerLarge:
		size = largeAnswer
	case answerStream:
		gate, size = s.streams, 1
	case answerDefault, answerPieces:
	}
	twice := gate == s.answers && strings.HasPrefix(rt.pattern, "GET ")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wait := answerWait
		again := s.answer(rt, gate, w, r, size, read, !twice, &wait)
		if again {
			s.answer(rt, gate, w, r, largeAnswer, largeRead, true, &wait)
		}
	})
}

// answer runs the route's handler with a turn of size, and reports whether
// the request needs its second try. wait is the time left to wait.
func (s *Server) answer(rt route, gate *answerGate, w http.ResponseWriter, r *http.Request, size int64, read int, last bool, wait *time.Duration) (again bool) {
	start := time.Now()
	turn, ok := s.takeTurn(gate, w, r, size, *wait)
	*wait = max(0, *wait-time.Since(start))
	if !ok {
		return false
	}
	defer gate.leave(turn)
	aw := &answerWriter{ResponseWriter: w, retry: !last, first: func(n int) {
		// Not supported only by the recorders of tests.
		_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(answerTime))
		if gate == s.answers && rt.answer != answerPieces {
			gate.resize(turn, int64(max(1, n)))
		}
	}}
	rt.handler.ServeHTTP(aw, r.WithContext(store.WithReadLimit(r.Context(), read, last)))
	return aw.again
}

// takeTurn waits for a turn, or answers 429 and returns false.
func (s *Server) takeTurn(gate *answerGate, w http.ResponseWriter, r *http.Request, size int64, wait time.Duration) (*answerTurn, bool) {
	turn, err := gate.enter(r.Context(), userID(r), size, wait)
	if errors.Is(err, errAnswersBusy) {
		gate.logRefusal(s.log, userID(r))
		secs := int(answerRetry / time.Second)
		w.Header().Set("Retry-After", strconv.Itoa(secs))
		s.writeJSON(w, http.StatusTooManyRequests, retryJSON{Error: err.Error(), Code: errCodeAnswersBusy, RetryAfter: secs})
		return nil, false
	}
	if err != nil {
		panic(http.ErrAbortHandler) // the client is gone
	}
	return turn, true
}

// failTooLarge answers a request that loaded more than its limit: with
// nothing if it runs again.
func (s *Server) failTooLarge(w http.ResponseWriter, r *http.Request) {
	if a, ok := w.(*answerWriter); ok && a.retry {
		a.again = true
		return
	}
	s.log.Error("answer too large", "route", r.Pattern, "user_id", userID(r))
	s.writeJSON(w, http.StatusInternalServerError, apiError{Error: "the answer is too large", Code: errCodeAnswerTooLarge})
}

// logOmitted logs that folder names were left out of an answer.
func (s *Server) logOmitted(r *http.Request, omitted bool) {
	if omitted {
		s.log.Warn("folders left out: the answer would be too large", "route", r.Pattern, "user_id", userID(r))
	}
}

// encodeExact is encodeJSON into memory of just the size it takes, with room
// for a line end: a buffer that grows would hold up to three times as much
// for a moment.
func encodeExact(v any) (json.RawMessage, error) {
	var size countWriter
	if err := jsonv2.MarshalWrite(&size, v, json.DefaultOptionsV1(), apiTimes); err != nil {
		return nil, err
	}
	body := make(sliceWriter, 0, int(size)+1)
	err := jsonv2.MarshalWrite(&body, v, json.DefaultOptionsV1(), apiTimes)
	return json.RawMessage(body), err
}

// countWriter counts what is written to it.
type countWriter int

func (w *countWriter) Write(p []byte) (int, error) {
	*w += countWriter(len(p))
	return len(p), nil
}

// sliceWriter appends what is written to it.
type sliceWriter []byte

func (w *sliceWriter) Write(p []byte) (int, error) {
	*w = append(*w, p...)
	return len(p), nil
}
