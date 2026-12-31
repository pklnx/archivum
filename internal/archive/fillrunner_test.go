package archive_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emersion/go-imap/v2/imapserver/imapmemserver"

	"github.com/pklnx/archivum/internal/archive"
	"github.com/pklnx/archivum/internal/imapsync"
	"github.com/pklnx/archivum/internal/imaptest"
	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/testwait"
)

// waitFill waits until the fill has the status. ran is the runner's
// AfterRun: a run's status is stored before it.
func waitFill(t *testing.T, f *fixture, ran *testwait.Signal, id int64, want string) *store.Fill {
	t.Helper()
	var got *store.Fill
	testwait.Until(t, ran, fmt.Sprintf("fill %d to reach %s", id, want), func() bool {
		var err error
		if got, err = f.store.GetFill(f.ctx, id); err != nil {
			t.Fatal(err)
		}
		return got.Status == want
	})
	return got
}

func TestFillRunnerContinuesRunningFills(t *testing.T) {
	f := newFixture(t, fillUser(t))
	acc := f.smtpAccount()
	// A fill left running, as by a process that stopped: nobody enqueued it.
	fill := f.createFill(acc, "secret", "Spam")
	// While another process holds the account's lock, the runner leaves it.
	unlock, ok, err := f.store.TryLockSyncForWrite(f.ctx, acc.ID)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	var runs atomic.Int32
	var ran testwait.Signal
	r := &archive.FillRunner{Filler: f.filler(), CheckEvery: 20 * time.Millisecond,
		AfterRun: func() { runs.Add(1); ran.Notify() }}
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan struct{})
	go func() { r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	// A run skipped as busy also ends with AfterRun.
	testwait.Until(t, &ran, "a run while locked", func() bool { return runs.Load() >= 1 })
	if st, _ := f.store.FillStatus(f.ctx, fill.ID); st != store.FillRunning {
		t.Fatalf("ran while locked: %s", st)
	}
	unlock()

	got := waitFill(t, f, &ran, fill.ID, store.FillOK)
	if got.PasswordEnc != nil || len(got.Folders) != 2 {
		t.Errorf("fill %+v", got)
	}
	// The end is in the audit log, by the web server; it is written before
	// AfterRun.
	var found []byte
	testwait.Until(t, &ran, "the data.fill_done entry", func() bool {
		_ = f.store.ExportAudit(f.ctx, store.AuditFilter{Since: time.Now().Add(-time.Hour), Until: time.Now().Add(time.Hour)},
			func(r store.AuditRecord) error {
				if r.Action == "data.fill_done" && r.TargetName == acc.Name {
					found = r.Details
				}
				return nil
			})
		return found != nil
	})
	var d map[string]any
	if err := json.Unmarshal(found, &d); err != nil {
		t.Fatal(err)
	}
	if d["by"] != "web server" || d["status"] != store.FillOK || d["imported"] != float64(archive.FillTotals(got).Imported) {
		t.Errorf("data.fill_done %s", found)
	}
}

func TestFillRunnerQueue(t *testing.T) {
	r := &archive.FillRunner{}
	r.Enqueue(7, 3)
	r.Enqueue(7, 3)
	r.Enqueue(8, 4)
	if q := ids(r.Pending()); len(q) != 2 || !q[3] || !q[4] {
		t.Errorf("queued %v", q)
	}
}

// TestFillRunnerSkipsDuplicateClaim (#315): a duplicate queue entry added
// while a fill is claimed is skipped without calling Filler.Run again, so a
// one-time fill runs once and a recurring fill keeps its first run's counts.
func TestFillRunnerSkipsDuplicateClaim(t *testing.T) {
	t.Run("one_time", func(t *testing.T) {
		f := newFixture(t, fillUser(t))
		acc := f.smtpAccount()
		f.journal(acc, "m2")
		f.journal(acc, "m5")
		fill := f.createFill(acc, "secret", "Spam")

		var fillerRuns, afterRuns atomic.Int32
		var ran testwait.Signal
		var dup sync.Once
		filler := f.filler()
		filler.BeforeRun = func(int64) { fillerRuns.Add(1) }
		var r *archive.FillRunner
		r = &archive.FillRunner{
			Filler:     filler,
			CheckEvery: time.Hour,
			BeforeRun: func(_ context.Context, id int64) {
				dup.Do(func() { r.Enqueue(id, acc.ID) })
			},
			AfterRun: func() { afterRuns.Add(1); ran.Notify() },
		}
		runRunner(t, f.ctx, r.Run)
		testwait.Until(t, &ran, "both claims to finish", func() bool { return afterRuns.Load() == 2 })
		if p := r.PendingFills(); len(p) != 0 {
			t.Fatalf("pending fills %v", p)
		}
		if got := fillerRuns.Load(); got != 1 {
			t.Errorf("Filler.Run calls = %d, want 1", got)
		}
		got, err := f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.FillOK {
			t.Fatalf("status = %s, want %s", got.Status, store.FillOK)
		}
		wantInbox := store.FillCounts{Scanned: 6, Imported: 3, New: 3, AfterCutoff: 1, Journaled: 2}
		if inbox := folderOf(got, "INBOX"); inbox.Counts != wantInbox || archive.FillTotals(got).Imported != 4 {
			t.Errorf("INBOX %+v, totals %+v; want INBOX %+v and 4 imported in total", inbox.Counts, archive.FillTotals(got), wantInbox)
		}
	})

	t.Run("recurring", func(t *testing.T) {
		c := &clock{now: time.Now()}
		f := newFixture(t, recurringUser(t, c.Now()))
		acc := f.smtpAccount()
		f.journal(acc, "journaled")
		fill := f.createRecurringFill(acc, "secret")

		var fillerRuns, afterRuns atomic.Int32
		var ran testwait.Signal
		var dup sync.Once
		filler := f.recurringFiller(c)
		filler.BeforeRun = func(int64) { fillerRuns.Add(1) }
		var r *archive.FillRunner
		r = &archive.FillRunner{
			Filler:     filler,
			Schedule:   archive.Schedule{Sync: 6 * time.Hour, SyncMin: 5 * time.Minute},
			Now:        c.Now,
			CheckEvery: time.Hour,
			BeforeRun: func(_ context.Context, id int64) {
				dup.Do(func() { r.Enqueue(id, acc.ID) })
			},
			AfterRun: func() { afterRuns.Add(1); ran.Notify() },
		}
		runRunner(t, f.ctx, r.Run)
		testwait.Until(t, &ran, "both claims to finish", func() bool { return afterRuns.Load() == 2 })
		if p := r.PendingFills(); len(p) != 0 {
			t.Fatalf("pending fills %v", p)
		}
		if got := fillerRuns.Load(); got != 1 {
			t.Errorf("Filler.Run calls = %d, want 1", got)
		}
		got, err := f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != store.FillOK {
			t.Fatalf("status = %s, want %s", got.Status, store.FillOK)
		}
		wantInbox := store.FillCounts{Scanned: 4, Imported: 2, New: 2, Journaled: 1, Waiting: 1}
		if inbox := folderOf(got, "INBOX"); inbox.Counts != wantInbox {
			t.Errorf("INBOX %+v, want %+v", inbox.Counts, wantInbox)
		}
	})
}

// TestFillRunnerStartsAtOnce (#315): new, switched-on, resumed and due
// recurring fills start immediately on Enqueue without waiting for a tick,
// including a fill switched on between FinishFill and release, while an
// active recurring fill that is not due yet is skipped.
func TestFillRunnerStartsAtOnce(t *testing.T) {
	sched := archive.Schedule{Sync: 6 * time.Hour, SyncMin: 5 * time.Minute}
	newMailbox := func(t *testing.T, now time.Time) *imapmemserver.User {
		u := imapmemserver.NewUser("alice@example.com", "secret")
		imaptest.CreateMailboxes(t, u, "INBOX")
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m1"), now.Add(-48*time.Hour))
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m2"), now.Add(-3*time.Hour))
		return u
	}

	t.Run("sequence", func(t *testing.T) {
		now := time.Now()
		c := &clock{now: now}
		u := newMailbox(t, now)
		f := newFixture(t, u)
		acc := f.smtpAccount()

		var fillerRuns, reads atomic.Int64
		var ran, read testwait.Signal
		filler := f.recurringFiller(c)
		filler.BeforeRun = func(int64) { fillerRuns.Add(1) }
		r := &archive.FillRunner{
			Filler:     filler,
			Schedule:   sched,
			CheckEvery: time.Hour,
			Now: func() time.Time {
				reads.Add(1)
				read.Notify()
				return c.Now()
			},
			AfterRun: ran.Notify,
		}
		runRunner(t, f.ctx, r.Run)
		// Wait for the startup pass (enqueueRunning + enqueueDue) so Run is
		// parked in select with no tick for an hour.
		testwait.Until(t, &read, "the runner's startup check", func() bool { return reads.Load() >= 3 })

		seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
		var fill *store.Fill
		waitOK := func(what string) *store.Fill {
			t.Helper()
			var got *store.Fill
			testwait.Until(t, &ran, what, func() bool {
				if len(r.PendingFills()) != 0 {
					return false
				}
				var err error
				if got, err = f.store.GetFill(f.ctx, fill.ID); err != nil {
					t.Fatal(err)
				}
				return got.Status == store.FillOK
			})
			return got
		}

		// (a) Newly created one-time fill starts at once.
		cutoff := now.Add(-24 * time.Hour)
		fill = &store.Fill{
			AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone,
			Username: "alice@example.com", Cutoff: &cutoff,
		}
		if err := f.store.CreateFill(f.ctx, fill, seal); err != nil {
			t.Fatal(err)
		}
		r.Enqueue(fill.ID, acc.ID)
		got := waitOK("new one-time fill to finish")
		if fillerRuns.Load() != 1 || folderOf(got, "INBOX").Counts != (store.FillCounts{Scanned: 2, Imported: 1, New: 1, AfterCutoff: 1}) {
			t.Fatalf("new one-time fill: runs=%d INBOX=%+v", fillerRuns.Load(), folderOf(got, "INBOX").Counts)
		}

		// (b) Switched-on recurring fill starts at once.
		if err := f.store.SetFillRecurring(f.ctx, fill.ID, nil, nil, seal); err != nil {
			t.Fatal(err)
		}
		r.Enqueue(fill.ID, acc.ID)
		got = waitOK("switched-on recurring fill to finish")
		if fillerRuns.Load() != 2 || !got.KeepRunning ||
			folderOf(got, "INBOX").Counts != (store.FillCounts{Scanned: 2, Imported: 1, New: 1, Present: 1}) {
			t.Fatalf("switched-on fill: runs=%d fill=%+v INBOX=%+v", fillerRuns.Load(), got, folderOf(got, "INBOX").Counts)
		}

		// (c) Stopped and resumed recurring fill starts at once.
		if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
			t.Fatal(err)
		}
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m3"), now.Add(-3*time.Hour))
		if err := f.store.ResumeFill(f.ctx, fill.ID, seal); err != nil {
			t.Fatal(err)
		}
		r.Enqueue(fill.ID, acc.ID)
		got = waitOK("resumed recurring fill to finish")
		wantResumed := store.FillCounts{Scanned: 1, Imported: 1, New: 1}
		if fillerRuns.Load() != 3 || !got.KeepRunning || got.RunStartedAt == nil || folderOf(got, "INBOX").Counts != wantResumed {
			t.Fatalf("resumed fill: runs=%d fill=%+v INBOX=%+v", fillerRuns.Load(), got, folderOf(got, "INBOX").Counts)
		}

		// (d) Not yet due: Enqueue skips Filler.Run and keeps counts and RunStartedAt.
		startedAt := *got.RunStartedAt
		c.Add(startedAt.Add(time.Hour).Sub(c.Now()))
		r.Enqueue(fill.ID, acc.ID)
		testwait.Until(t, &ran, "the not-due claim to finish", func() bool { return len(r.PendingFills()) == 0 })
		got, err := f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if fillerRuns.Load() != 3 || !got.RunStartedAt.Equal(startedAt) || folderOf(got, "INBOX").Counts != wantResumed {
			t.Fatalf("not-due fill: runs=%d started=%v (want %v) INBOX=%+v", fillerRuns.Load(), got.RunStartedAt, startedAt, folderOf(got, "INBOX").Counts)
		}

		// (e) Due past the 6h interval: Enqueue runs at once.
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m4"), startedAt.Add(3*time.Hour))
		dueAt := startedAt.Add(6*time.Hour + time.Minute)
		c.Add(dueAt.Sub(c.Now()))
		r.Enqueue(fill.ID, acc.ID)
		testwait.Until(t, &ran, "the due recurring run to finish", func() bool { return len(r.PendingFills()) == 0 })
		got, err = f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if fillerRuns.Load() != 4 || got.Status != store.FillOK || !got.RunStartedAt.Equal(dueAt) ||
			folderOf(got, "INBOX").Counts != (store.FillCounts{Scanned: 1, Imported: 1, New: 1}) {
			t.Fatalf("due fill: runs=%d status=%s started=%v (want %v) INBOX=%+v",
				fillerRuns.Load(), got.Status, got.RunStartedAt, dueAt, folderOf(got, "INBOX").Counts)
		}
	})

	t.Run("between_finish_and_release", func(t *testing.T) {
		now := time.Now()
		c := &clock{now: now}
		u := newMailbox(t, now)
		f := newFixture(t, u)
		acc := f.smtpAccount()

		var fillerRuns, reads atomic.Int64
		var ran, read testwait.Signal
		filler := f.recurringFiller(c)
		filler.BeforeRun = func(int64) { fillerRuns.Add(1) }
		r := &archive.FillRunner{
			Filler:     filler,
			Schedule:   sched,
			CheckEvery: time.Hour,
			Now: func() time.Time {
				reads.Add(1)
				read.Notify()
				return c.Now()
			},
			AfterRun: ran.Notify,
		}
		seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
		var switchOnce sync.Once
		archive.SetBeforeRelease(r, func(id int64) {
			switchOnce.Do(func() {
				st, err := f.store.FillStatus(f.ctx, id)
				if err != nil || st != store.FillOK {
					t.Errorf("status before release = %s, %v; want %s", st, err, store.FillOK)
					return
				}
				if at, ok := r.PendingFills()[id]; !ok || at.IsZero() {
					t.Errorf("fill %d not claimed before release: %v %v", id, at, ok)
					return
				}
				if err := f.store.SetFillRecurring(f.ctx, id, nil, nil, seal); err != nil {
					t.Errorf("SetFillRecurring before release: %v", err)
					return
				}
				r.Enqueue(id, acc.ID)
			})
		})
		runRunner(t, f.ctx, r.Run)
		testwait.Until(t, &read, "the runner's startup check", func() bool { return reads.Load() >= 3 })

		cutoff := now.Add(-24 * time.Hour)
		fill := &store.Fill{
			AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone,
			Username: "alice@example.com", Cutoff: &cutoff,
		}
		if err := f.store.CreateFill(f.ctx, fill, seal); err != nil {
			t.Fatal(err)
		}
		r.Enqueue(fill.ID, acc.ID)
		var got *store.Fill
		testwait.Until(t, &ran, "the switched-on recurring fill to reach ok", func() bool {
			if len(r.PendingFills()) != 0 {
				return false
			}
			var err error
			if got, err = f.store.GetFill(f.ctx, fill.ID); err != nil {
				t.Fatal(err)
			}
			return got.KeepRunning && got.Status == store.FillOK
		})
		if fillerRuns.Load() != 2 || folderOf(got, "INBOX").Counts != (store.FillCounts{Scanned: 2, Imported: 1, New: 1, Present: 1}) {
			t.Fatalf("switched-on before release: runs=%d INBOX=%+v", fillerRuns.Load(), folderOf(got, "INBOX").Counts)
		}
	})
}

// TestFillRunnerRestartDuringRun (#315): a fill that is stopped and resumed
// (or cancelled and switched on) while its run is still in progress aborts
// the superseded run without finishing or failing the new one, and runs the
// queued replacement at once.
func TestFillRunnerRestartDuringRun(t *testing.T) {
	sched := archive.Schedule{Sync: 6 * time.Hour, SyncMin: 5 * time.Minute}
	for _, tc := range []struct {
		name      string
		recurring bool
	}{
		{"resumed", true},
		{"switched_on", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			c := &clock{now: now}
			u := imapmemserver.NewUser("alice@example.com", "secret")
			imaptest.CreateMailboxes(t, u, "INBOX")
			// BatchSize is 2: batch 1 processes m1 and m2, leaving m3 for batch 2.
			imaptest.AppendAt(t, u, "INBOX", fillMessage("m1"), now.Add(-48*time.Hour))
			imaptest.AppendAt(t, u, "INBOX", fillMessage("m2"), now.Add(-36*time.Hour))
			imaptest.AppendAt(t, u, "INBOX", fillMessage("m3"), now.Add(-3*time.Hour))
			f := newFixture(t, u)
			acc := f.smtpAccount()
			seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
			cutoff := now.Add(-24 * time.Hour)
			fill := &store.Fill{
				AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone,
				Username: "alice@example.com", KeepRunning: tc.recurring,
			}
			if !tc.recurring {
				fill.Cutoff = &cutoff
			}
			if err := f.store.CreateFill(f.ctx, fill, seal); err != nil {
				t.Fatal(err)
			}

			var runs, after atomic.Int32
			var ran testwait.Signal
			var once sync.Once
			var r *archive.FillRunner
			filler := f.recurringFiller(c)
			filler.BeforeRun = func(int64) { runs.Add(1) }
			// Progress runs after batch 1 committed, before CheckFillRun and batch 2.
			filler.Progress = func(store.FillFolder) {
				once.Do(func() {
					imaptest.AppendAt(t, u, "INBOX", fillMessage("m4"), now.Add(-3*time.Hour))
					if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
						t.Errorf("CancelFill: %v", err)
						return
					}
					var err error
					if tc.recurring {
						err = f.store.ResumeFill(f.ctx, fill.ID, seal)
					} else {
						err = f.store.SetFillRecurring(f.ctx, fill.ID, nil, nil, seal)
					}
					if err != nil {
						t.Errorf("restart fill: %v", err)
						return
					}
					r.Enqueue(fill.ID, acc.ID)
				})
			}
			r = &archive.FillRunner{
				Filler:     filler,
				Now:        c.Now,
				CheckEvery: time.Hour,
				Schedule:   sched,
				AfterRun:   func() { after.Add(1); ran.Notify() },
			}
			runRunner(t, f.ctx, r.Run)
			testwait.Until(t, &ran, "both claims to end", func() bool {
				return after.Load() >= 2 && len(r.PendingFills()) == 0
			})
			got, err := f.store.GetFill(f.ctx, fill.ID)
			if err != nil {
				t.Fatal(err)
			}
			wantInbox := store.FillCounts{Scanned: 4, Imported: 2, New: 2, Present: 2}
			if tc.recurring {
				// ResumeFill keeps last_uid=2 from batch 1 and scans m3 and m4.
				wantInbox = store.FillCounts{Scanned: 2, Imported: 2, New: 2}
			}
			inbox := folderOf(got, "INBOX")
			if runs.Load() != 2 || got.Status != store.FillOK || !got.KeepRunning || !inbox.Done || inbox.Counts != wantInbox {
				t.Errorf("runs=%d status=%s keep=%v INBOX=%+v, want 2 runs, ok, keepRunning and %+v",
					runs.Load(), got.Status, got.KeepRunning, inbox, wantInbox)
			}
			var fillDone int
			_ = f.store.ExportAudit(f.ctx, store.AuditFilter{Since: now.Add(-time.Hour), Until: now.Add(time.Hour)},
				func(rec store.AuditRecord) error {
					if rec.Action == "data.fill_done" {
						fillDone++
					}
					return nil
				})
			if fillDone != 0 {
				t.Errorf("data.fill_done entries = %d, want 0", fillDone)
			}
		})
	}

	t.Run("failed_old_run", func(t *testing.T) {
		now := time.Now()
		c := &clock{now: now}
		u := imapmemserver.NewUser("alice@example.com", "secret")
		imaptest.CreateMailboxes(t, u, "INBOX")
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m1"), now.Add(-48*time.Hour))
		f := newFixture(t, u)
		acc := f.smtpAccount()
		seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
		fill := f.createRecurringFill(acc, "secret")

		var runs, after, dials atomic.Int32
		var ran testwait.Signal
		var r *archive.FillRunner
		filler := f.recurringFiller(c)
		filler.BeforeRun = func(int64) { runs.Add(1) }
		filler.Dial = func(dctx context.Context, cfg imapsync.Config) (*imapsync.Conn, error) {
			if dials.Add(1) == 1 {
				imaptest.AppendAt(t, u, "INBOX", fillMessage("m2"), now.Add(-3*time.Hour))
				if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
					t.Errorf("CancelFill: %v", err)
				} else if err := f.store.ResumeFill(f.ctx, fill.ID, seal); err != nil {
					t.Errorf("ResumeFill: %v", err)
				} else {
					r.Enqueue(fill.ID, acc.ID)
				}
				return nil, errors.New("connection reset")
			}
			return imapsync.Dial(dctx, cfg)
		}
		r = &archive.FillRunner{
			Filler:     filler,
			Now:        c.Now,
			CheckEvery: time.Hour,
			Schedule:   sched,
			AfterRun:   func() { after.Add(1); ran.Notify() },
		}
		runRunner(t, f.ctx, r.Run)
		testwait.Until(t, &ran, "both claims to end", func() bool {
			return after.Load() >= 2 && len(r.PendingFills()) == 0
		})
		got, err := f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		wantInbox := store.FillCounts{Scanned: 2, Imported: 2, New: 2}
		if runs.Load() != 2 || got.Status != store.FillOK || folderOf(got, "INBOX").Counts != wantInbox {
			t.Errorf("runs=%d status=%s INBOX=%+v, want 2 runs, ok and %+v",
				runs.Load(), got.Status, folderOf(got, "INBOX").Counts, wantInbox)
		}
		if h, err := f.store.FillHealth(f.ctx, nil); err != nil || h[fill.ID] == nil ||
			h[fill.ID].FailureStreak != 0 || h[fill.ID].LastSuccessAt == nil {
			t.Errorf("health = %+v, err = %v; want streak 0 with last success", h[fill.ID], err)
		}
	})

	t.Run("one_time_failed_old_run", func(t *testing.T) {
		now := time.Now()
		u := imapmemserver.NewUser("alice@example.com", "secret")
		imaptest.CreateMailboxes(t, u, "INBOX")
		imaptest.AppendAt(t, u, "INBOX", fillMessage("m1"), now.Add(-48*time.Hour))
		f := newFixture(t, u)
		acc := f.smtpAccount()
		seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
		cutoff := now.Add(-time.Hour)
		fill := &store.Fill{
			AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone,
			Username: "alice@example.com", Cutoff: &cutoff,
		}
		if err := f.store.CreateFill(f.ctx, fill, seal); err != nil {
			t.Fatal(err)
		}

		var runs, after, dials atomic.Int32
		var ran testwait.Signal
		var r *archive.FillRunner
		filler := f.filler()
		filler.BeforeRun = func(int64) { runs.Add(1) }
		filler.Dial = func(dctx context.Context, cfg imapsync.Config) (*imapsync.Conn, error) {
			if dials.Add(1) == 1 {
				if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
					t.Errorf("CancelFill: %v", err)
				} else if err := f.store.ResumeFill(f.ctx, fill.ID, seal); err != nil {
					t.Errorf("ResumeFill: %v", err)
				} else {
					r.Enqueue(fill.ID, acc.ID)
				}
				return nil, errors.New("connection reset")
			}
			return imapsync.Dial(dctx, cfg)
		}
		r = &archive.FillRunner{
			Filler:     filler,
			CheckEvery: time.Hour,
			AfterRun:   func() { after.Add(1); ran.Notify() },
		}
		runRunner(t, f.ctx, r.Run)
		testwait.Until(t, &ran, "both claims to end", func() bool {
			return after.Load() >= 2 && len(r.PendingFills()) == 0
		})
		got, err := f.store.GetFill(f.ctx, fill.ID)
		if err != nil {
			t.Fatal(err)
		}
		if runs.Load() != 2 || got.Status != store.FillOK || got.Error != "" || archive.FillTotals(got).Imported != 1 {
			t.Errorf("runs=%d status=%s error=%q totals=%+v, want 2 runs, ok and 1 imported",
				runs.Load(), got.Status, got.Error, archive.FillTotals(got))
		}
		var statuses []any
		_ = f.store.ExportAudit(f.ctx, store.AuditFilter{Since: now.Add(-time.Hour), Until: now.Add(time.Hour)},
			func(rec store.AuditRecord) error {
				if rec.Action == "data.fill_done" {
					var d map[string]any
					if err := json.Unmarshal(rec.Details, &d); err == nil {
						statuses = append(statuses, d["status"])
					}
				}
				return nil
			})
		if len(statuses) != 1 || statuses[0] != store.FillOK {
			t.Errorf("data.fill_done statuses = %v, want [%s]", statuses, store.FillOK)
		}
	})
}

// TestFillRunnerBatchInFlight (#315): when a fill is cancelled and switched
// on (or resumed) after its headers were listed and before the batch
// commits, the superseded batch rolls back so the new run imports mail past
// the old cut-off; when the fill is only cancelled, the batch in flight
// still commits and the fill ends cancelled.
func TestFillRunnerBatchInFlight(t *testing.T) {
	sched := archive.Schedule{Sync: 6 * time.Hour, SyncMin: 5 * time.Minute}
	for _, tc := range []struct {
		name      string
		recurring bool
	}{
		{"switched_on", false},
		{"resumed", true},
		{"switched_on_then_stopped", false},
		{"cancel_only", false},
		{"cancel_only_recurring", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			c := &clock{now: now}
			u := imapmemserver.NewUser("alice@example.com", "secret")
			imaptest.CreateMailboxes(t, u, "INBOX")
			imaptest.AppendAt(t, u, "INBOX", fillMessage("m1"), now.Add(-48*time.Hour))
			if tc.name == "cancel_only" || tc.name == "cancel_only_recurring" {
				// BatchSize is 2: m1 and m2 are in the first batch, m3 in the second.
				imaptest.AppendAt(t, u, "INBOX", fillMessage("m2"), now.Add(-36*time.Hour))
				imaptest.AppendAt(t, u, "INBOX", fillMessage("m3"), now.Add(-3*time.Hour))
			} else {
				imaptest.AppendAt(t, u, "INBOX", fillMessage("m2"), now.Add(-3*time.Hour))
			}
			f := newFixture(t, u)
			acc := f.smtpAccount()
			seal := func(id int64) ([]byte, error) { return archive.SealFillPassword(f.sealer, id, "secret") }
			cutoff := now.Add(-24 * time.Hour)
			fill := &store.Fill{
				AccountID: acc.ID, Host: f.host, Port: f.port, TLSMode: store.TLSModeNone,
				Username: "alice@example.com", KeepRunning: tc.recurring,
			}
			if !tc.recurring {
				fill.Cutoff = &cutoff
			}
			if err := f.store.CreateFill(f.ctx, fill, seal); err != nil {
				t.Fatal(err)
			}

			var runs, after atomic.Int32
			var ran testwait.Signal
			var once sync.Once
			var r *archive.FillRunner
			filler := f.recurringFiller(c)
			filler.BeforeRun = func(int64) { runs.Add(1) }
			archive.SetAfterList(filler, func(int, int) {
				once.Do(func() {
					if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
						t.Errorf("CancelFill: %v", err)
						return
					}
					switch tc.name {
					case "switched_on":
						if err := f.store.SetFillRecurring(f.ctx, fill.ID, nil, nil, seal); err != nil {
							t.Errorf("SetFillRecurring: %v", err)
							return
						}
						r.Enqueue(fill.ID, acc.ID)
					case "resumed":
						if err := f.store.ResumeFill(f.ctx, fill.ID, seal); err != nil {
							t.Errorf("ResumeFill: %v", err)
							return
						}
						r.Enqueue(fill.ID, acc.ID)
					case "switched_on_then_stopped":
						if err := f.store.SetFillRecurring(f.ctx, fill.ID, nil, nil, seal); err != nil {
							t.Errorf("SetFillRecurring: %v", err)
							return
						}
						if err := f.store.CancelFill(f.ctx, fill.ID); err != nil {
							t.Errorf("second CancelFill: %v", err)
							return
						}
					}
				})
			})
			r = &archive.FillRunner{
				Filler:     filler,
				Now:        c.Now,
				CheckEvery: time.Hour,
				Schedule:   sched,
				AfterRun:   func() { after.Add(1); ran.Notify() },
			}
			runRunner(t, f.ctx, r.Run)

			switch tc.name {
			case "switched_on", "resumed":
				testwait.Until(t, &ran, "both claims to end", func() bool {
					return after.Load() >= 2 && len(r.PendingFills()) == 0
				})
				got, err := f.store.GetFill(f.ctx, fill.ID)
				if err != nil {
					t.Fatal(err)
				}
				in := folderOf(got, "INBOX")
				want := store.FillCounts{Scanned: 2, Imported: 2, New: 2}
				if runs.Load() != 2 || got.Status != store.FillOK || !got.KeepRunning || !in.Done || in.Counts != want {
					t.Errorf("runs=%d status=%s keep=%v INBOX=%+v, want 2 runs, ok, keepRunning and %+v",
						runs.Load(), got.Status, got.KeepRunning, in, want)
				}
			case "switched_on_then_stopped":
				testwait.Until(t, &ran, "the superseded run to end", func() bool {
					return after.Load() >= 1 && len(r.PendingFills()) == 0
				})
				got, err := f.store.GetFill(f.ctx, fill.ID)
				if err != nil {
					t.Fatal(err)
				}
				if in := folderOf(got, "INBOX"); got.Status != store.FillCancelled || in.LastUID != 0 || in.Done {
					t.Fatalf("after stop: status=%s INBOX=%+v, want cancelled with LastUID 0", got.Status, in)
				}
				if err := f.store.ResumeFill(f.ctx, fill.ID, seal); err != nil {
					t.Fatal(err)
				}
				r.Enqueue(fill.ID, acc.ID)
				testwait.Until(t, &ran, "the resumed run to end", func() bool {
					return after.Load() >= 2 && len(r.PendingFills()) == 0
				})
				got, err = f.store.GetFill(f.ctx, fill.ID)
				if err != nil {
					t.Fatal(err)
				}
				in := folderOf(got, "INBOX")
				want := store.FillCounts{Scanned: 2, Imported: 2, New: 2}
				if runs.Load() != 2 || got.Status != store.FillOK || !in.Done || in.Counts != want {
					t.Errorf("after resume: runs=%d status=%s INBOX=%+v, want 2 runs, ok and %+v",
						runs.Load(), got.Status, in, want)
				}
			case "cancel_only", "cancel_only_recurring":
				testwait.Until(t, &ran, "the cancelled run to end", func() bool {
					return after.Load() >= 1 && len(r.PendingFills()) == 0
				})
				got, err := f.store.GetFill(f.ctx, fill.ID)
				if err != nil {
					t.Fatal(err)
				}
				in := folderOf(got, "INBOX")
				want := store.FillCounts{Scanned: 2, Imported: 2, New: 2}
				if runs.Load() != 1 || got.Status != store.FillCancelled || in.Done || in.LastUID != 2 || in.Counts != want {
					t.Errorf("runs=%d status=%s INBOX=%+v, want 1 run, cancelled, LastUID 2, not done and %+v",
						runs.Load(), got.Status, in, want)
				}
			}
		})
	}
}
