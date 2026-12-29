package web

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"
)

const (
	contentBuilds  = 2        // answers built at once, one per user
	contentHTMLMax = 24 << 20 // the largest HTML view is 20 MiB
	// Without locations, the largest message JSON is 55 MiB, in a buffer a
	// quarter larger (the buffer of a mostly plain answer can be about twice
	// its length); also the cap of what one build reserves.
	contentJSONMax = 72 << 20
	// The answer gate (answers.go) has set memory aside for a request before
	// it waits here. These two are one contentJSONMax and what the gate leaves
	// for other answers beside a largeAnswer, a quarter larger for their
	// buffers. The gate counts the length of an answer, this queue its buffer,
	// which can be about twice as long (mostly plain text): the two limits
	// together bound the memory. So a request that the gate let in can still
	// wait here for clients that leave large answers unread and have up to
	// answerTime to read them.
	contentPerUser = 104 << 20
	contentTotal   = 376 << 20
	// Loaded rows, locationJSON and sized buffer per visible location, an
	// estimate.
	contentJSONLocBytes = 2048
)

// contentHTMLNeed estimates the memory to reserve for building the HTML view
// of a stored mail of size bytes, capped at contentHTMLMax. A byte becomes at
// most 3: a character of a legacy charset, or an invalid byte (U+FFFD). The
// rewrites make at most 2.5 of an ASCII byte ("url("). The images do not
// follow the size: a mail can use one image many times.
func contentHTMLNeed(size int64) int64 {
	size = max(size, 0)
	return min(3*min(size, contentHTMLMax)+maxInlineBytes+64<<10, contentHTMLMax)
}

// contentJSONNeed estimates the memory to reserve for building the message
// JSON of a stored mail of size bytes with locations visible locations,
// capped at contentJSONMax so a request never waits for ever. A byte becomes
// at most 6 ("<" is \u003c), and the buffer is a quarter larger than such an
// answer, or about twice a mostly plain one. HTMLToText can hold 25 times the
// body while it reads a tag full of attributes. The parts add some 120 bytes
// each however small they are. Each location adds contentJSONLocBytes, an
// estimate too.
func contentJSONNeed(size int64, locations int) int64 {
	size, locations = max(size, 0), max(locations, 0)
	mail := min(28*min(size, contentJSONMax), contentJSONMax-512<<10)
	locs := int64(min(locations, contentJSONMax/contentJSONLocBytes)) * contentJSONLocBytes
	return min(mail+max(512<<10, locs), contentJSONMax)
}

type turnState uint8

const (
	turnWaiting turnState = iota
	turnBuilding
	turnHolding
	turnDone
)

type contentQueue struct {
	mu       sync.Mutex
	building int
	held     int64
	users    map[int64]*contentUser
	ring     []*contentUser // users with waiting requests, the longest unserved first
}

type contentUser struct {
	id       int64
	building bool
	held     int64
	waiting  []*contentTurn
}

type contentTurn struct {
	q     *contentQueue
	u     *contentUser
	ready chan struct{}
	state turnState
	need  int64 // what the build reserves
	held  int64
}

func newContentQueue() *contentQueue { return &contentQueue{users: map[int64]*contentUser{}} }

func (q *contentQueue) enter(ctx context.Context, user, need int64) (*contentTurn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	need = max(need, 0)
	q.mu.Lock()
	u := q.users[user]
	if u == nil {
		u = &contentUser{id: user}
		q.users[user] = u
	}
	t := &contentTurn{q: q, u: u, need: need, ready: make(chan struct{})}
	if len(u.waiting) == 0 {
		q.ring = append(q.ring, u)
	}
	u.waiting = append(u.waiting, t)
	q.grant()
	q.mu.Unlock()
	select {
	case <-t.ready:
		return t, nil
	case <-ctx.Done():
		t.leave()
		return nil, ctx.Err()
	}
}

func (q *contentQueue) grant() {
	for i := 0; i < len(q.ring) && q.building < contentBuilds; {
		u := q.ring[i]
		t := u.waiting[0]
		if u.building || u.held+t.need > contentPerUser {
			i++ // waits for its own build or answers
			continue
		}
		if q.held+t.need > contentTotal {
			return // nobody passes it, so a large one is not starved
		}
		u.waiting = slices.Delete(u.waiting, 0, 1)
		q.ring = slices.Delete(q.ring, i, i+1)
		if len(u.waiting) > 0 {
			q.ring = append(q.ring, u)
		}
		u.building = true
		q.building++
		t.state = turnBuilding
		t.held = t.need
		u.held += t.held
		q.held += t.held
		close(t.ready)
		i = 0
	}
}

// done ends the build: from here on the turn holds n bytes.
func (t *contentTurn) done(n int64) {
	n = max(n, 0)
	q := t.q
	q.mu.Lock()
	defer q.mu.Unlock()
	if t.state != turnBuilding {
		return
	}
	t.state = turnHolding
	t.u.building = false
	q.building--
	t.u.held += n - t.held
	q.held += n - t.held
	t.held = n
	q.grant()
}

func (t *contentTurn) leave() {
	q := t.q
	q.mu.Lock()
	defer q.mu.Unlock()
	switch t.state {
	case turnDone:
		return
	case turnWaiting:
		if i := slices.Index(t.u.waiting, t); i >= 0 {
			t.u.waiting = slices.Delete(t.u.waiting, i, i+1)
		}
		if len(t.u.waiting) == 0 {
			q.ring = slices.DeleteFunc(q.ring, func(u *contentUser) bool { return u == t.u })
		}
	case turnBuilding:
		t.u.building = false
		q.building--
		t.u.held -= t.held
		q.held -= t.held
		t.held = 0
	case turnHolding:
		t.u.held -= t.held
		q.held -= t.held
		t.held = 0
	}
	t.state = turnDone
	if t.u.held == 0 && !t.u.building && len(t.u.waiting) == 0 {
		delete(q.users, t.u.id)
	}
	q.grant()
}

// contentTurn waits for a turn of need bytes, resets the write deadline, runs
// build, frees the build place while keeping the answer's real size, resets
// the write deadline once more for a built answer and runs send.
func (s *Server) contentTurn(w http.ResponseWriter, r *http.Request, need int64, build func() (size int64, send func())) {
	t, err := s.contentQueue.enter(r.Context(), userID(r), need)
	if err != nil {
		panic(http.ErrAbortHandler) // the client is gone
	}
	defer t.leave()
	if !s.setContentDeadline(w, r) {
		return
	}
	if s.beforeContentBuild != nil {
		s.beforeContentBuild()
	}
	size, send := build()
	t.done(size)
	if size > 0 && !s.setContentDeadline(w, r) {
		return
	}
	send()
}

func (s *Server) setContentDeadline(w http.ResponseWriter, r *http.Request) bool {
	err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(writeTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.fail(w, r, http.StatusInternalServerError, "internal error", err)
		return false
	}
	return true
}
