package web

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emersion/go-imap/v2/imapserver/imapmemserver"

	"github.com/pklnx/archivum/internal/archive"
	"github.com/pklnx/archivum/internal/imaptest"
	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/testwait"
)

// waitFillID waits until the fill has the status and its account is idle.
func (f *manageFixture) waitFillID(name string, id int64, status string) *fillJSON {
	f.t.Helper()
	var a accountJSON
	var found *fillJSON
	f.until(fmt.Sprintf("fill %d of %q to reach %s", id, name, status), func() bool {
		a = f.account(name)
		for _, fj := range a.Fills {
			if fj.ID == id && fj.Status == status && a.Sync.State == "idle" {
				found = fj
				return true
			}
		}
		return false
	}, func() any { return a.Fills })
	return found
}

// enqueueOrder forces a duplicate fill queue entry on HTTP fill actions
// (#315): either while the runner holds the first claim (afterClaim false)
// or after the first run and its claim have both ended (afterClaim true).
type enqueueOrder struct {
	t           *testing.T
	afterClaim  bool
	f           atomic.Pointer[manageFixture]
	sig         testwait.Signal
	enqueuedSig testwait.Signal

	mu    sync.Mutex
	armed bool
}

func newEnqueueOrder(t *testing.T, afterClaim bool) *enqueueOrder {
	return &enqueueOrder{t: t, afterClaim: afterClaim}
}

func (o *enqueueOrder) attach(f *manageFixture) {
	o.f.Store(f)
}

// beforeRequest marks the start of an HTTP action in the while_claimed
// order before the request is sent, so a runner tick between the commit and
// aroundFillEnqueue already waits for enqueue.
func (o *enqueueOrder) beforeRequest() {
	if o.afterClaim {
		return
	}
	o.mu.Lock()
	o.armed = true
	o.mu.Unlock()
}

func (o *enqueueOrder) wrap(opts manageOptions) manageOptions {
	prevBefore := opts.beforeRun
	opts.beforeRun = func(hctx context.Context, id int64) {
		// Notify before blocking or calling prevBefore so a blocking hook
		// cannot starve aroundFillEnqueue.
		o.sig.Notify()
		if !o.afterClaim {
			for {
				woken := o.enqueuedSig.C()
				o.mu.Lock()
				wait := o.armed
				o.mu.Unlock()
				if !wait {
					break
				}
				select {
				case <-woken:
				case <-hctx.Done():
					return
				}
			}
		}
		if prevBefore != nil {
			prevBefore(hctx, id)
		}
	}
	prevAfter := opts.afterRun
	opts.afterRun = func() {
		if prevAfter != nil {
			prevAfter()
		}
		o.sig.Notify()
	}
	opts.aroundFillEnqueue = o.aroundEnqueue
	return opts
}

func (o *enqueueOrder) aroundEnqueue(ctx context.Context, fillID int64, enqueue func()) {
	if !o.afterClaim {
		defer func() {
			o.mu.Lock()
			o.armed = false
			o.mu.Unlock()
			o.enqueuedSig.Notify()
		}()
	}
	what := "fill to be claimed before enqueue"
	if o.afterClaim {
		what = "first fill run and claim to end before enqueue"
	}
	timer := time.NewTimer(testwait.Limit(o.t))
	defer timer.Stop()
	for {
		woken := o.sig.C()
		if o.readyToEnqueue(ctx, fillID) {
			enqueue()
			return
		}
		select {
		case <-woken:
		case <-ctx.Done():
			return
		case <-timer.C:
			o.t.Errorf("timed out waiting for %s (fill %d)", what, fillID)
			return
		}
	}
}

func (o *enqueueOrder) readyToEnqueue(ctx context.Context, fillID int64) bool {
	f := o.f.Load()
	if f == nil {
		return false
	}
	pending := f.server.fills.PendingFills()
	if !o.afterClaim {
		at, ok := pending[fillID]
		return ok && !at.IsZero()
	}
	if _, ok := pending[fillID]; ok {
		return false
	}
	st, err := f.st.FillStatus(ctx, fillID)
	if err != nil {
		if ctx.Err() == nil {
			o.t.Errorf("FillStatus(%d): %v", fillID, err)
		}
		return false
	}
	return st != store.FillRunning
}

func fillTestMessage(id string) []byte {
	return fmt.Appendf(nil, "Message-ID: <%s@example.com>\r\nFrom: a@example.com\r\nSubject: %s\r\n"+
		"Date: Fri, 5 Mar 2010 10:00:00 +0000\r\n\r\nBody of %s\r\n", id, id, id)
}

func checkInboxCounts(t *testing.T, step string, folders []fillFolderJSON, want store.FillCounts) {
	t.Helper()
	if len(folders) != 1 {
		t.Errorf("%s: folders = %+v, want 1 INBOX folder", step, folders)
		return
	}
	ff := folders[0]
	got := store.FillCounts{
		Scanned: ff.Scanned, Imported: ff.Imported, New: ff.New, AfterCutoff: ff.AfterCutoff,
		Journaled: ff.Journaled, Present: ff.Present, Deleted: ff.Deleted, Waiting: ff.Waiting,
	}
	if ff.Source != "INBOX" || ff.Folder != store.SMTPFolder || !ff.Done || ff.Error != "" || got != want {
		t.Errorf("%s: INBOX = %+v (counts %+v), want counts %+v", step, ff, got, want)
	}
}

// TestFillDuplicateEnqueueRunsOnce (#315): when a runner tick claims a
// newly started, switched-on or resumed fill before the HTTP handler calls
// Enqueue — whether Enqueue lands while the first run is still claimed or
// after the first run and its claim have ended — Filler.Run runs once per
// action and recurring fills keep their imported counts.
func TestFillDuplicateEnqueueRunsOnce(t *testing.T) {
	for _, tc := range []struct {
		name       string
		afterClaim bool
	}{
		{"while_claimed", false},
		{"after_claim", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			u := imapmemserver.NewUser("alice@example.com", "secret")
			imaptest.CreateMailboxes(t, u, "INBOX")
			imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m1"), now.Add(-48*time.Hour))
			imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m2"), now.Add(-3*time.Hour))

			var runsMu sync.Mutex
			runs := map[int64]int{}
			recordRun := func(id int64) {
				runsMu.Lock()
				runs[id]++
				runsMu.Unlock()
			}
			runsOf := func(id int64) int {
				runsMu.Lock()
				defer runsMu.Unlock()
				return runs[id]
			}

			ord := newEnqueueOrder(t, tc.afterClaim)
			f := newManageFixtureWith(t, ord.wrap(manageOptions{
				sched:           archive.Schedule{Sync: 6 * time.Hour, SyncMin: time.Hour},
				fillerBeforeRun: recordRun,
			}), u)
			ord.attach(f)

			ctx := context.Background()
			tester, err := f.st.GetUserByName(ctx, "tester")
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"once", "recurring"} {
				acc := &store.Account{Name: name, Enabled: true, OwnerID: &tester.ID}
				if err := f.st.CreateSMTPAccount(ctx, acc, []string{name + "@archive.test"}); err != nil {
					t.Fatal(err)
				}
			}

			// 1. One-time fill on "once" with cut-off at now - 24h.
			auditBefore := len(auditLog(t, f.st))
			onceBody := f.fillBody("secret")
			onceBody["before"] = now.Add(-24 * time.Hour).UTC().Format(time.RFC3339)
			ord.beforeRequest()
			var onceStarted struct {
				ID int64 `json:"id"`
			}
			if err := json.Unmarshal(f.do("POST", "/api/accounts/once/fills", onceBody, http.StatusAccepted), &onceStarted); err != nil {
				t.Fatal(err)
			}
			a := f.waitFill("once", store.FillOK)
			if got := runsOf(onceStarted.ID); got != 1 {
				t.Errorf("one-time fill runs = %d, want 1", got)
			}
			checkInboxCounts(t, "one-time fill", a.Fill.Folders, store.FillCounts{
				Scanned: 2, Imported: 1, New: 1, AfterCutoff: 1,
			})
			fillDone := 0
			for _, e := range newEntries(t, f.st, auditBefore) {
				if e.Action == "data.fill_done" {
					fillDone++
				}
			}
			if fillDone != 1 {
				t.Errorf("data.fill_done entries = %d, want 1", fillDone)
			}

			// 2. Switched-on recurring fill on "once": rewinds last_uid and imports m2.
			beforeSwitch := runsOf(onceStarted.ID)
			oncePath := fmt.Sprintf("/api/accounts/once/fills/%d", onceStarted.ID)
			ord.beforeRequest()
			f.do("PATCH", oncePath, map[string]any{"keepRunning": true, "password": "secret"}, http.StatusAccepted)
			fill := f.waitFillID("once", onceStarted.ID, store.FillOK)
			if got := runsOf(onceStarted.ID) - beforeSwitch; got != 1 {
				t.Errorf("switched-on fill runs = +%d, want +1", got)
			}
			checkInboxCounts(t, "switched-on recurring fill", fill.Folders, store.FillCounts{
				Scanned: 2, Imported: 1, New: 1, Present: 1,
			})

			// 3. New recurring fill on "recurring": imports m1 and m2.
			recBody := f.fillBody("secret")
			recBody["keepRunning"] = true
			ord.beforeRequest()
			var recStarted struct {
				ID int64 `json:"id"`
			}
			if err := json.Unmarshal(f.do("POST", "/api/accounts/recurring/fills", recBody, http.StatusAccepted), &recStarted); err != nil {
				t.Fatal(err)
			}
			fill = f.waitFillID("recurring", recStarted.ID, store.FillOK)
			if got := runsOf(recStarted.ID); got != 1 {
				t.Errorf("new recurring fill runs = %d, want 1", got)
			}
			checkInboxCounts(t, "new recurring fill", fill.Folders, store.FillCounts{
				Scanned: 2, Imported: 2, New: 2,
			})

			// 4. Stopped and resumed recurring fill on "recurring": imports m3.
			beforeResume := runsOf(recStarted.ID)
			recPath := fmt.Sprintf("/api/accounts/recurring/fills/%d", recStarted.ID)
			f.do("PATCH", recPath, map[string]any{"keepRunning": false}, http.StatusNoContent)
			imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m3"), now.Add(-3*time.Hour))
			ord.beforeRequest()
			f.do("POST", recPath+"/resume", map[string]any{"password": "secret"}, http.StatusAccepted)
			fill = f.waitFillID("recurring", recStarted.ID, store.FillOK)
			if got := runsOf(recStarted.ID) - beforeResume; got != 1 {
				t.Errorf("resumed recurring fill runs = +%d, want +1", got)
			}
			checkInboxCounts(t, "resumed recurring fill", fill.Folders, store.FillCounts{
				Scanned: 1, Imported: 1, New: 1,
			})
		})
	}
}

// TestFillRestartDuringRunAPI (#315): stopping and resuming a recurring fill,
// or cancelling and switching on a one-time fill, over HTTP while the first
// run is still inside a batch runs the newly queued fill at once and imports
// the new mail.
func TestFillRestartDuringRunAPI(t *testing.T) {
	for _, tc := range []struct {
		name      string
		recurring bool
	}{
		{"resumed", true},
		{"switched_on", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			u := imapmemserver.NewUser("alice@example.com", "secret")
			imaptest.CreateMailboxes(t, u, "INBOX")
			imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m1"), now.Add(-48*time.Hour))

			var runs atomic.Int32
			var atBatch atomic.Bool
			var inBatch testwait.Signal
			goOn := make(chan struct{})
			stopHold := make(chan struct{})
			var releaseHold sync.Once
			unblock := func() { releaseHold.Do(func() { close(goOn) }) }
			t.Cleanup(func() { close(stopHold) })

			var once sync.Once
			f := newManageFixtureWith(t, manageOptions{
				sched:           archive.Schedule{Sync: 6 * time.Hour, SyncMin: time.Hour},
				fillerBeforeRun: func(int64) { runs.Add(1) },
				fillerProgress: func(store.FillFolder) {
					once.Do(func() {
						atBatch.Store(true)
						inBatch.Notify()
						select {
						case <-goOn:
						case <-stopHold:
						}
					})
				},
			}, u)

			ctx := context.Background()
			tester, err := f.st.GetUserByName(ctx, "tester")
			if err != nil {
				t.Fatal(err)
			}
			if err := f.st.CreateSMTPAccount(ctx, &store.Account{Name: "acc", Enabled: true, OwnerID: &tester.ID}, []string{"acc@archive.test"}); err != nil {
				t.Fatal(err)
			}

			auditBefore := len(auditLog(t, f.st))
			body := f.fillBody("secret")
			if tc.recurring {
				body["keepRunning"] = true
			} else {
				body["before"] = now.Add(-24 * time.Hour).UTC().Format(time.RFC3339)
			}
			var started struct {
				ID int64 `json:"id"`
			}
			if err := json.Unmarshal(f.do("POST", "/api/accounts/acc/fills", body, http.StatusAccepted), &started); err != nil {
				t.Fatal(err)
			}

			testwait.Until(t, &inBatch, "the first run to reach Progress", atBatch.Load)
			path := fmt.Sprintf("/api/accounts/acc/fills/%d", started.ID)
			func() {
				defer unblock()
				if tc.recurring {
					f.do("PATCH", path, map[string]any{"keepRunning": false}, http.StatusNoContent)
					imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m2"), now.Add(-3*time.Hour))
					f.do("POST", path+"/resume", map[string]any{"password": "secret"}, http.StatusAccepted)
				} else {
					f.do("POST", path+"/cancel", nil, http.StatusNoContent)
					imaptest.AppendAt(t, u, "INBOX", fillTestMessage("m2"), now.Add(-3*time.Hour))
					f.do("PATCH", path, map[string]any{"keepRunning": true, "password": "secret"}, http.StatusAccepted)
				}
			}()

			fill := f.waitFillID("acc", started.ID, store.FillOK)
			if got := runs.Load(); got != 2 {
				t.Errorf("Filler.Run calls = %d, want 2", got)
			}
			if !fill.KeepRunning {
				t.Errorf("KeepRunning = false, want true")
			}
			wantInbox := store.FillCounts{Scanned: 2, Imported: 1, New: 1, Present: 1}
			if tc.recurring {
				// ResumeFill keeps last_uid=1 from batch 1 and scans m2.
				wantInbox = store.FillCounts{Scanned: 1, Imported: 1, New: 1}
			}
			checkInboxCounts(t, tc.name, fill.Folders, wantInbox)
			for _, e := range newEntries(t, f.st, auditBefore) {
				if e.Action == "data.fill_done" {
					t.Errorf("unexpected data.fill_done entry: %s", e.Details)
				}
			}
		})
	}
}

func TestRecurringFillAPI(t *testing.T) {
	run := func(t *testing.T, afterClaim bool) {
		// tried holds the IDs of the fills whose run the fill runner has
		// finished (from its BeforeRun to its AfterRun; one at a time). The
		// AfterRun hook runs before the fixture's signal.
		var running atomic.Int64
		var tried sync.Map
		opts := manageOptions{
			sched:     archive.Schedule{Sync: 6 * time.Hour, SyncMin: time.Hour},
			beforeRun: func(_ context.Context, id int64) { running.Store(id) },
			afterRun:  func() { tried.Store(running.Load(), true) },
		}
		var ord *enqueueOrder
		if afterClaim {
			ord = newEnqueueOrder(t, true)
			opts = ord.wrap(opts)
		}
		f, acc := fillFixtureWith(t, opts)
		if ord != nil {
			ord.attach(f)
		}
		ctx := context.Background()

		// A recurring fill has no cut-off; its interval is checked.
		for _, c := range []struct {
			set  map[string]any
			want string
		}{
			{map[string]any{"keepRunning": true, "before": "2026-06-01T00:00:00Z"}, "exclude each other"},
			{map[string]any{"interval": "12h"}, "interval needs keepRunning"},
			{map[string]any{"keepRunning": true, "interval": "manual"}, "invalid interval"},
			{map[string]any{"keepRunning": true, "interval": "30m"}, "below the server's minimum"},
		} {
			body := f.fillBody("secret")
			for k, v := range c.set {
				body[k] = v
			}
			if raw := f.do("POST", "/api/accounts/journal/fills", body, http.StatusBadRequest); !strings.Contains(string(raw), c.want) {
				t.Errorf("%v: %s", c.set, raw)
			}
		}

		n := len(auditLog(t, f.st))
		body := f.fillBody("secret")
		body["keepRunning"], body["interval"], body["confirmFolders"] = true, "12h", true
		var started struct {
			ID int64 `json:"id"`
		}
		if err := json.Unmarshal(f.do("POST", "/api/accounts/journal/fills", body, http.StatusAccepted), &started); err != nil {
			t.Fatal(err)
		}
		fill := f.waitFillID("journal", started.ID, store.FillOK)
		if !fill.KeepRunning || fill.Before != nil || fill.RecurringSince == nil || fill.RunStartedAt == nil ||
			fill.Interval == nil || *fill.Interval != "12h0m0s" || fill.Every == nil || *fill.Every != "12h0m0s" ||
			fill.NextAt == nil || !fill.NextAt.Equal(fill.RunStartedAt.Add(12*time.Hour)) ||
			fill.Health == nil || fill.Health.State != store.HealthOK || fill.Health.LastSuccessAt == nil {
			t.Fatalf("recurring fill %+v", fill)
		}
		// The user confirmed Spam: copied now and in later runs.
		if len(fill.Folders) != 2 || fill.Folders[1].Source != "Spam" || fill.Folders[1].Imported != 1 {
			t.Errorf("folders %+v", fill.Folders)
		}
		if got, _ := f.st.GetFill(ctx, started.ID); got.PasswordEnc == nil {
			t.Error("a recurring fill lost its password")
		}
		a := f.account("journal")
		if len(a.Fills) != 1 || a.Fill == nil || a.Fill.ID != started.ID {
			t.Errorf("account fills %+v", a.Fills)
		}

		id := fmt.Sprint(started.ID)
		path := "/api/accounts/journal/fills/" + id
		for _, c := range []struct {
			body   map[string]any
			status int
		}{
			{map[string]any{}, http.StatusBadRequest},
			{map[string]any{"password": "secret"}, http.StatusBadRequest},
			{map[string]any{"interval": "manual"}, http.StatusBadRequest},
			{map[string]any{"interval": "30m"}, http.StatusBadRequest},
			{map[string]any{"keepRunning": false, "interval": "24h"}, http.StatusBadRequest},
			{map[string]any{"keepRunning": true, "password": "secret"}, http.StatusConflict},
		} {
			f.do("PATCH", path, c.body, c.status)
		}
		f.do("POST", path+"/resume", map[string]any{"password": "secret"}, http.StatusConflict)
		f.do("PATCH", path, map[string]any{"interval": "24h"}, http.StatusNoContent)
		f.do("PATCH", path, map[string]any{"interval": "24h"}, http.StatusNoContent)
		if got := f.account("journal").Fill; got.Interval == nil || *got.Interval != "24h0m0s" || *got.Every != "24h0m0s" {
			t.Errorf("interval %+v", got)
		}

		// Stop, and resume with the password.
		f.do("PATCH", path, map[string]any{"keepRunning": false}, http.StatusNoContent)
		f.do("PATCH", path, map[string]any{"keepRunning": false}, http.StatusConflict)
		f.do("PATCH", path, map[string]any{"interval": "12h"}, http.StatusConflict)
		if got := f.account("journal").Fill; got.KeepRunning || got.Status != store.FillCancelled || got.Health != nil || got.Every != nil {
			t.Errorf("stopped %+v", got)
		}
		if got, _ := f.st.GetFill(ctx, started.ID); got.PasswordEnc != nil {
			t.Error("a stopped fill kept its password")
		}
		f.do("POST", path+"/resume", map[string]any{"password": "secret"}, http.StatusAccepted)
		if fill := f.waitFillID("journal", started.ID, store.FillOK); !fill.KeepRunning {
			t.Errorf("resumed %+v", fill)
		}

		// An ended one-time fill is switched on with its password; trash and
		// spam folders it did not copy need a yes. CreateFill inserts it as
		// running, so the fill runner picks it up. Without the account's lock,
		// that run could end it: a CancelFill during the run left a
		// data.fill_done entry, one after it failed with ErrFillNotRunning
		// (#213). It is created and cancelled under the lock (as by the
		// command line), where a run of it is skipped as busy and not audited;
		// waiting until the runner has tried it makes that a regression test.
		unlock, ok, err := f.st.TryLockSyncForWrite(ctx, acc.ID)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		defer func() { unlock() }()
		cutoff := time.Now()
		once := &store.Fill{AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone, Username: "alice@example.com", Cutoff: &cutoff}
		if err := f.st.CreateFill(ctx, once, func(int64) ([]byte, error) { return []byte("x"), nil }); err != nil {
			t.Fatal(err)
		}
		testwait.Until(t, f.changed, "the fill runner to try the one-time fill", func() bool {
			_, ok := tried.Load(once.ID)
			return ok
		})
		if err := f.st.CancelFill(ctx, once.ID); err != nil {
			t.Fatal(err)
		}
		unlock()
		unlock = func() {}
		if a := f.account("journal"); len(a.Fills) != 2 || a.Fill.ID != once.ID || a.Fills[1].ID != started.ID || a.Fill.Interval != nil {
			t.Fatalf("fills %+v", a.Fills)
		}
		oncePath := "/api/accounts/journal/fills/" + fmt.Sprint(once.ID)
		f.do("PATCH", oncePath, map[string]any{"keepRunning": true}, http.StatusBadRequest)
		f.do("PATCH", oncePath, map[string]any{"keepRunning": true, "password": "wrong"}, http.StatusUnprocessableEntity)
		f.do("PATCH", oncePath, map[string]any{"interval": "12h"}, http.StatusConflict)
		var c folderConfirmation
		if err := json.Unmarshal(f.do("PATCH", oncePath, map[string]any{"keepRunning": true, "password": "secret"}, http.StatusConflict), &c); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(c.SuggestedExclusions, []string{"Spam"}) {
			t.Errorf("confirmation %+v", c)
		}
		f.do("PATCH", oncePath, map[string]any{"keepRunning": true, "password": "secret", "confirmFolders": true}, http.StatusAccepted)
		if fill := f.waitFillID("journal", once.ID, store.FillOK); !fill.KeepRunning || fill.Before == nil || *fill.Interval != "default" ||
			*fill.Every != "6h0m0s" {
			t.Errorf("switched on %+v", fill)
		}

		var actions []string
		for _, e := range newEntries(t, f.st, n) {
			actions = append(actions, e.Action)
			if strings.Contains(string(e.Details), "secret") {
				t.Errorf("%s names the password: %s", e.Action, e.Details)
			}
			d := auditDetails(t, e)
			switch {
			case e.Action == "data.fill":
				if d["keep_running"] != true || d["interval"] != "12h0m0s" || d["before"] != nil {
					t.Errorf("data.fill %s", e.Details)
				}
			case e.Action == "data.fill_change" && d["fill"] == float64(started.ID):
				if fmt.Sprint(d["interval"]) != "map[from:12h0m0s to:24h0m0s]" || d["keep_running"] != nil {
					t.Errorf("interval change %s", e.Details)
				}
			case e.Action == "data.fill_change":
				if fmt.Sprint(d["keep_running"]) != "map[from:false to:true]" || fmt.Sprint(d["interval"]) != "map[from:<nil> to:default]" {
					t.Errorf("switch on %s", e.Details)
				}
			}
		}
		// Runs of a recurring fill are not audited.
		want := []string{"data.fill", "data.fill_change", "data.fill_cancel", "data.fill_resume", "data.fill_change"}
		if !slices.Equal(actions, want) {
			t.Errorf("audit %v, want %v", actions, want)
		}
	}
	t.Run("immediate", func(t *testing.T) { run(t, false) })
	t.Run("claimed_before_enqueue", func(t *testing.T) { run(t, true) })
}

func TestSyncHealthRecurringFills(t *testing.T) {
	f := newHealthFixture(t)
	owner := f.addUser("kim", "correct horse battery", false)
	ctx := context.Background()
	journal := &store.Account{Name: "journal", Enabled: true, OwnerID: &owner.ID}
	if err := f.st.CreateSMTPAccount(ctx, journal, []string{"archive@archive.test"}); err != nil {
		t.Fatal(err)
	}
	fill := &store.Fill{AccountID: journal.ID, Host: "h", Port: 993, TLSMode: store.TLSModeTLS, Username: "secret-mailbox", KeepRunning: true}
	if err := f.st.CreateFill(ctx, fill, func(int64) ([]byte, error) { return []byte("x"), nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.st.FinishFill(ctx, fill.ID, store.FillOK, ""); err != nil {
		t.Fatal(err)
	}
	if status, body := f.syncHealth(""); status != 200 {
		t.Fatalf("healthy fill: %d %s", status, body)
	}
	for range 3 {
		if err := f.st.StartFillRun(ctx, fill.ID, time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := f.st.FinishFill(ctx, fill.ID, store.FillFailed, "LOGIN failed"); err != nil {
			t.Fatal(err)
		}
	}
	f.clock.Advance(syncHealthTTL)
	status, body := f.syncHealth("")
	var out syncHealthJSON
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	// The smtp account's ID, in the list for accounts.
	if status != 503 || !slices.Equal(out.Failing, []int64{journal.ID}) || len(out.Stale) != 0 {
		t.Fatalf("failing fill: %d %s", status, body)
	}
	for _, leak := range []string{"secret-mailbox", "kim", "LOGIN", "fill"} {
		if strings.Contains(body, leak) {
			t.Fatalf("body names %q: %s", leak, body)
		}
	}
	// A successful run ends the streak; 13 hours without one make it stale.
	if err := f.st.StartFillRun(ctx, fill.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := f.st.FinishFill(ctx, fill.ID, store.FillOK, ""); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(syncHealthTTL)
	if status, body := f.syncHealth(""); status != 200 {
		t.Fatalf("after a success: %d %s", status, body)
	}
	f.clock.Advance(13 * time.Hour)
	status, body = f.syncHealth("")
	out = syncHealthJSON{}
	if err := json.Unmarshal([]byte(body), &out); err != nil {
		t.Fatal(err)
	}
	if status != 503 || !slices.Equal(out.Stale, []int64{journal.ID}) || len(out.Failing) != 0 {
		t.Fatalf("stale fill: %d %s", status, body)
	}
	// A stopped fill counts no more.
	if err := f.st.CancelFill(ctx, fill.ID); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(syncHealthTTL)
	if status, body := f.syncHealth(""); status != 200 {
		t.Fatalf("stopped fill: %d %s", status, body)
	}
}

// TestSyncHealthRecurringFillsBusy: a recurring fill is not stale while it
// waits for the hold after the server's start, nor while another run holds
// its account's lock.
func TestSyncHealthRecurringFillsBusy(t *testing.T) {
	// The hold ends 70 minutes after the server's start, which on the
	// server's clock comes an hour from now.
	fills := &archive.FillRunner{HoldUntil: time.Now().Add(time.Hour + archive.RecurringStartHold)}
	f := newAuthFixtureOpts(t, Options{
		Runner: &archive.Runner{Schedule: archive.Schedule{Sync: 15 * time.Minute, SyncMin: 5 * time.Minute}}, Fills: fills,
	})
	ctx := context.Background()
	journal := &store.Account{Name: "journal", Enabled: true}
	if err := f.st.CreateSMTPAccount(ctx, journal, []string{"archive@archive.test"}); err != nil {
		t.Fatal(err)
	}
	fill := &store.Fill{AccountID: journal.ID, Host: "h", Port: 993, TLSMode: store.TLSModeTLS, Username: "u", KeepRunning: true}
	if err := f.st.CreateFill(ctx, fill, func(int64) ([]byte, error) { return []byte("x"), nil }); err != nil {
		t.Fatal(err)
	}
	if err := f.st.FinishFill(ctx, fill.ID, store.FillOK, ""); err != nil {
		t.Fatal(err)
	}
	stale := func() bool {
		t.Helper()
		f.clock.Advance(syncHealthTTL)
		status, body := f.syncHealth("")
		var out syncHealthJSON
		if err := json.Unmarshal([]byte(body), &out); err != nil {
			t.Fatal(err)
		}
		return status == 503 && slices.Equal(out.Stale, []int64{journal.ID})
	}
	// 15 minutes: stale after 75 minutes without a success, but not
	// before 75 minutes after the server's start. Two hours on, the hold
	// is not over yet.
	f.clock.Advance(2 * time.Hour)
	if stale() {
		t.Error("stale during the hold after the start")
	}
	// Long after the start, it counts.
	f.clock.Advance(3 * time.Hour)
	if !stale() {
		t.Error("not stale long after the start")
	}
	// Another run holds the account's lock: the fill waits behind it.
	unlock, ok, err := f.st.TryLockSyncForWrite(ctx, journal.ID)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	defer unlock()
	if stale() {
		t.Error("stale while waiting behind the account's lock")
	}
}
