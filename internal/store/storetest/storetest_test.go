package storetest

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestMain(m *testing.M) {
	os.Exit(Main(m))
}

func requireBaseURL(t *testing.T) string {
	t.Helper()
	base := os.Getenv(EnvURL)
	if base == "" {
		t.Skip(EnvURL + " not set; skipping database test")
	}
	return base
}

func connectBase(t *testing.T, dbURL string) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), dbURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func dbExists(t *testing.T, conn *pgx.Conn, name string) bool {
	t.Helper()
	var exists bool
	if err := conn.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, name).Scan(&exists); err != nil {
		t.Fatalf("check database %s: %v", name, err)
	}
	return exists
}

func readOfflineFeed(t *testing.T, dbURL string) (epoch, identity, expectedIdentity string) {
	t.Helper()
	conn := connectBase(t, dbURL)
	if err := conn.QueryRow(context.Background(), `SELECT epoch::text, identity, offline_feed_identity() FROM offline_feed`).
		Scan(&epoch, &identity, &expectedIdentity); err != nil {
		t.Fatalf("read offline_feed: %v", err)
	}
	return epoch, identity, expectedIdentity
}

// TestTemplateCopyResetsOfflineFeed verifies that every database copied from
// the process template gets a fresh random offline_feed.epoch and an
// offline_feed.identity matching its own database OID, so CheckOfflineIdentity
// reports no change on a fresh copy.
//
// Counter-proof: omit the UPDATE offline_feed in resetCopiedDB: both copies
// keep the template's epoch and identity, identity differs from
// offline_feed_identity(), and CheckOfflineIdentity returns changed == true.
func TestTemplateCopyResetsOfflineFeed(t *testing.T) {
	st1, url1 := NewWithURL(t)
	st2, url2 := NewWithURL(t)

	epoch1, id1, want1 := readOfflineFeed(t, url1)
	epoch2, id2, want2 := readOfflineFeed(t, url2)

	if epoch1 == "" || epoch2 == "" {
		t.Fatalf("empty offline_feed.epoch: %q, %q", epoch1, epoch2)
	}
	if epoch1 == epoch2 {
		t.Fatalf("copies share offline_feed.epoch %q", epoch1)
	}
	if id1 != want1 {
		t.Fatalf("copy 1 identity = %q, want %q", id1, want1)
	}
	if id2 != want2 {
		t.Fatalf("copy 2 identity = %q, want %q", id2, want2)
	}
	if id1 == id2 {
		t.Fatalf("copies share offline_feed.identity %q", id1)
	}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()
	for i, st := range []interface {
		CheckOfflineIdentity(context.Context, *slog.Logger) (bool, error)
	}{st1, st2} {
		changed, err := st.CheckOfflineIdentity(ctx, log)
		if err != nil {
			t.Fatalf("copy %d CheckOfflineIdentity: %v", i+1, err)
		}
		if changed {
			t.Fatalf("copy %d CheckOfflineIdentity reported changed == true", i+1)
		}
	}
}

type fakeExecFunc func(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)

func (f fakeExecFunc) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return f(ctx, sql, args...)
}

type fakeTB struct {
	testing.TB
	errors []string
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Errorf(format string, args ...any) {
	f.errors = append(f.errors, fmt.Sprintf(format, args...))
}

// TestTemplateCleanupAndOrphanReaper verifies:
//   - normal cleanup drops the template from pg_database, and runMain writes
//     cleanup errors to stderr and returns a non-zero exit code;
//   - dropTemplate tries a plain DROP DATABASE IF EXISTS first (so a
//     CREATEDB-only role succeeds even while an autovacuum worker is in the
//     template) and retries WITH (FORCE) only on SQLSTATE 55006;
//   - dropTestDBOn tries DROP DATABASE IF EXISTS ... WITH (FORCE) first (so
//     open test sessions are terminated) and retries once with a plain
//     DROP DATABASE IF EXISTS only on SQLSTATE 42501 (so a CREATEDB-only role
//     succeeds even while an autovacuum worker is in the copy), and
//     cleanupTestDB reports drop errors via tb.Errorf;
//   - a failed template migration still registers the template for cleanup
//     and caches the error so subsequent calls fail immediately without
//     rebuilding;
//   - the orphan reaper drops unlocked templates of the same maintenance DB
//     and templates whose maintenance DB was dropped, while sparing locked
//     live templates (held on a different connection than the reaper's),
//     templates of other live maintenance databases, OID-prefix / LIKE
//     lookalike names, and lock IDs above 31 bits (which this package never
//     creates).
//
// Counter-proofs, each fails:
//   - skip dropTemplate in templatePool.cleanup: template remains in pg_database;
//   - pass WITH (FORCE) on the first statement in dropTemplateOn, or omit the
//     55006 WITH (FORCE) retry, or retry WITH (FORCE) on non-55006 errors:
//     dropTemplate subtests fail;
//   - try plain DROP DATABASE first in dropTestDBOn, or omit the 42501 plain
//     retry, or retry on non-42501 errors, or ignore the error in
//     cleanupTestDB: dropTestDB unit fails;
//   - connect lockHolder to base instead of the subtest's maintenance DB (or
//     omit the pg_try_advisory_lock check in reapOrphans): live locked template
//     is dropped;
//   - replace templateNameRE with a LIKE prefix match (e.g.
//     mailarchive_tpl_<base_oid>_%): lookalike database is dropped;
//   - parse the lock ID with bit size 32 instead of 31 in orphansToReap: a
//     name with a lock ID above 31 bits is reaped instead of spared.
func TestTemplateCleanupAndOrphanReaper(t *testing.T) {
	t.Run("orphansToReap unit", func(t *testing.T) {
		dbs := []pgDatabase{
			{oid: 16384, name: "mailarchive", owned: true},
			{oid: 163841, name: "other_maint", owned: true},
			// Same base OID (valid 31-bit lock IDs, including max 2^31-1) -> reap with advisory-lock check.
			{oid: 20001, name: "mailarchive_tpl_16384_01234567", owned: true},
			{oid: 20010, name: "mailarchive_tpl_16384_7fffffff", owned: true},
			// OID-prefix collision with another live maintenance DB (valid 31-bit ID) -> spare.
			{oid: 20002, name: "mailarchive_tpl_163841_12345678", owned: true},
			// Dropped maintenance DB (OID 99999 not in dbs) -> reap directly.
			{oid: 20003, name: "mailarchive_tpl_99999_00abcdef", owned: true},
			// Lock IDs above 31 bits (this package never creates them) -> spare.
			{oid: 20011, name: "mailarchive_tpl_16384_80000000", owned: true},
			{oid: 20012, name: "mailarchive_tpl_16384_deadbeef", owned: true},
			{oid: 20013, name: "mailarchive_tpl_99999_deadbeef", owned: true},
			// Owned by another role -> spare.
			{oid: 20004, name: "mailarchive_tpl_16384_00000001", owned: false},
			{oid: 20005, name: "mailarchive_tpl_99999_00000002", owned: false},
			// Non-matching names -> spare.
			{oid: 20006, name: "mailarchive_tpl_16384x_12345678", owned: true},
			{oid: 20007, name: "mailarchive_tpl_16384_012345678", owned: true},
			{oid: 20008, name: "mailarchive_tpl_16384_0123456G", owned: true},
			{oid: 20009, name: "mailarchive_test_aabbccddeeff", owned: true},
		}
		got := orphansToReap(dbs, 16384)
		want := []orphanCandidate{
			{name: "mailarchive_tpl_16384_01234567", needsLock: true, lockID: 0x01234567},
			{name: "mailarchive_tpl_16384_7fffffff", needsLock: true, lockID: 0x7fffffff},
			{name: "mailarchive_tpl_99999_00abcdef", needsLock: false, lockID: 0},
		}
		if len(got) != len(want) {
			t.Fatalf("orphansToReap = %+v, want %+v", got, want)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("orphansToReap[%d] = %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("dropTemplate unit", func(t *testing.T) {
		ctx := context.Background()
		const (
			plainDrop = `DROP DATABASE IF EXISTS "mailarchive_tpl_16384_01234567"`
			forceDrop = `DROP DATABASE IF EXISTS "mailarchive_tpl_16384_01234567" WITH (FORCE)`
		)

		// Plain drop succeeds without WITH (FORCE), matching a CREATEDB-only
		// role while an autovacuum worker is in the template (where WITH (FORCE)
		// fails with 42501).
		var calls []string
		err := dropTemplateOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			if strings.Contains(sql, "WITH (FORCE)") {
				return pgconn.CommandTag{}, &pgconn.PgError{Code: "42501", Message: "permission denied to terminate process"}
			}
			return pgconn.CommandTag{}, nil
		}), "mailarchive_tpl_16384_01234567")
		if err != nil {
			t.Fatalf("plain drop err = %v, want nil", err)
		}
		if !slices.Equal(calls, []string{plainDrop}) {
			t.Fatalf("plain drop calls = %q, want %q", calls, []string{plainDrop})
		}

		// SQLSTATE 55006 (object_in_use) retries once WITH (FORCE).
		calls = nil
		err = dropTemplateOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			if len(calls) == 1 {
				return pgconn.CommandTag{}, &pgconn.PgError{Code: "55006", Message: "database is being accessed by other users"}
			}
			return pgconn.CommandTag{}, nil
		}), "mailarchive_tpl_16384_01234567")
		if err != nil {
			t.Fatalf("55006 fallback err = %v, want nil", err)
		}
		if !slices.Equal(calls, []string{plainDrop, forceDrop}) {
			t.Fatalf("55006 fallback calls = %q, want %q", calls, []string{plainDrop, forceDrop})
		}

		// Non-55006 errors are returned directly without retrying WITH (FORCE).
		calls = nil
		err = dropTemplateOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			return pgconn.CommandTag{}, &pgconn.PgError{Code: "42501", Message: "must be owner of database"}
		}), "mailarchive_tpl_16384_01234567")
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("non-55006 err = %v, want PgError 42501", err)
		}
		if !slices.Equal(calls, []string{plainDrop}) {
			t.Fatalf("non-55006 calls = %q, want %q", calls, []string{plainDrop})
		}
	})

	t.Run("dropTestDB unit", func(t *testing.T) {
		ctx := context.Background()
		const (
			dbName    = "mailarchive_test_aabbccddeeff"
			forceDrop = `DROP DATABASE IF EXISTS "mailarchive_test_aabbccddeeff" WITH (FORCE)`
			plainDrop = `DROP DATABASE IF EXISTS "mailarchive_test_aabbccddeeff"`
		)

		// WITH (FORCE) runs first and succeeds without a plain fallback.
		var calls []string
		err := dropTestDBOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			return pgconn.CommandTag{}, nil
		}), dbName)
		if err != nil {
			t.Fatalf("force drop err = %v, want nil", err)
		}
		if !slices.Equal(calls, []string{forceDrop}) {
			t.Fatalf("force drop calls = %q, want %q", calls, []string{forceDrop})
		}

		// SQLSTATE 42501 retries once with plain DROP DATABASE and succeeds
		// (matching a CREATEDB-only role while autovacuum runs in the copy).
		calls = nil
		err = dropTestDBOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			if len(calls) == 1 {
				return pgconn.CommandTag{}, &pgconn.PgError{Code: "42501", Message: "permission denied to terminate process"}
			}
			return pgconn.CommandTag{}, nil
		}), dbName)
		if err != nil {
			t.Fatalf("42501 retry success err = %v, want nil", err)
		}
		if !slices.Equal(calls, []string{forceDrop, plainDrop}) {
			t.Fatalf("42501 retry success calls = %q, want %q", calls, []string{forceDrop, plainDrop})
		}

		// SQLSTATE 42501 retries once with plain DROP DATABASE and returns the
		// retry's error if the plain drop also fails (e.g. 55006 from another
		// role's open session).
		calls = nil
		err = dropTestDBOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			if len(calls) == 1 {
				return pgconn.CommandTag{}, &pgconn.PgError{Code: "42501", Message: "permission denied to terminate process"}
			}
			return pgconn.CommandTag{}, &pgconn.PgError{Code: "55006", Message: "database is being accessed by other users"}
		}), dbName)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" {
			t.Fatalf("42501 retry failure err = %v, want PgError 55006", err)
		}
		if !slices.Equal(calls, []string{forceDrop, plainDrop}) {
			t.Fatalf("42501 retry failure calls = %q, want %q", calls, []string{forceDrop, plainDrop})
		}

		// Non-42501 errors are returned directly without retrying plain drop.
		calls = nil
		err = dropTestDBOn(ctx, fakeExecFunc(func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
			calls = append(calls, sql)
			return pgconn.CommandTag{}, &pgconn.PgError{Code: "55006", Message: "database is being accessed by other users"}
		}), dbName)
		pgErr = nil
		if !errors.As(err, &pgErr) || pgErr.Code != "55006" {
			t.Fatalf("non-42501 err = %v, want PgError 55006", err)
		}
		if !slices.Equal(calls, []string{forceDrop}) {
			t.Fatalf("non-42501 calls = %q, want %q", calls, []string{forceDrop})
		}

		// cleanupTestDB reports no error on success and calls tb.Errorf on failure.
		var okTB fakeTB
		cleanupTestDB(ctx, &okTB, fakeExecFunc(func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, nil
		}), dbName)
		if len(okTB.errors) != 0 {
			t.Fatalf("cleanupTestDB on success reported %q, want none", okTB.errors)
		}

		var failTB fakeTB
		cleanupTestDB(ctx, &failTB, fakeExecFunc(func(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
			return pgconn.CommandTag{}, &pgconn.PgError{Code: "55006", Message: "database is being accessed by other users"}
		}), dbName)
		if len(failTB.errors) != 1 || !strings.Contains(failTB.errors[0], dbName) || !strings.Contains(failTB.errors[0], "55006") {
			t.Fatalf("cleanupTestDB on error reported %q, want 1 error mentioning %s and 55006", failTB.errors, dbName)
		}
	})

	base := requireBaseURL(t)
	admin := connectBase(t, base)
	ctx := context.Background()

	t.Run("normal cleanup", func(t *testing.T) {
		pool := newTemplatePool()
		var tplName string
		var stderr bytes.Buffer
		code := pool.runMain(func() int {
			t.Run("copy", func(t *testing.T) {
				_, _ = pool.newWithURL(t, base)
			})
			e := pool.entry(base)
			e.mu.RLock()
			tplName = e.name
			e.mu.RUnlock()
			if tplName == "" {
				t.Error("expected template name to be recorded")
				return 1
			}
			if !dbExists(t, admin, tplName) {
				t.Errorf("template %s missing before cleanup", tplName)
				return 1
			}
			var allowConn bool
			if err := admin.QueryRow(ctx, `SELECT datallowconn FROM pg_database WHERE datname = $1`, tplName).Scan(&allowConn); err != nil {
				t.Errorf("read datallowconn: %v", err)
				return 1
			}
			if allowConn {
				t.Errorf("template %s has datallowconn = true, want false", tplName)
				return 1
			}
			return 0
		}, &stderr)
		if code != 0 {
			t.Fatalf("runMain returned %d, stderr=%q", code, stderr.String())
		}
		if stderr.Len() != 0 {
			t.Fatalf("unexpected stderr: %q", stderr.String())
		}
		if dbExists(t, admin, tplName) {
			t.Fatalf("template %s still exists after cleanup", tplName)
		}
	})

	t.Run("cleanup failure sets non-zero exit", func(t *testing.T) {
		pool := newTemplatePool()
		var leaked string
		pool.dropFn = func(ctx context.Context, conn *pgx.Conn, name string) error {
			leaked = name
			return errors.New("simulated drop failure")
		}
		t.Cleanup(func() {
			if leaked != "" {
				if err := dropTemplate(context.Background(), admin, leaked); err != nil {
					t.Errorf("drop leaked template %s: %v", leaked, err)
				}
			}
		})
		var stderr bytes.Buffer
		code := pool.runMain(func() int {
			t.Run("copy", func(t *testing.T) {
				_, _ = pool.newWithURL(t, base)
			})
			return 0
		}, &stderr)
		if code == 0 {
			t.Fatalf("runMain returned 0 on cleanup failure, want non-zero")
		}
		if !strings.Contains(stderr.String(), "simulated drop failure") {
			t.Fatalf("stderr = %q, want simulated drop failure", stderr.String())
		}
	})

	t.Run("failed migration registers cleanup and caches error", func(t *testing.T) {
		pool := newTemplatePool()
		sentinel := errors.New("migration boom")
		var migrateCalls int
		pool.migrateFn = func(ctx context.Context, tplURL string) error {
			migrateCalls++
			return sentinel
		}

		_, err1 := pool.ensureTemplate(t, base)
		if !errors.Is(err1, sentinel) {
			t.Fatalf("first ensureTemplate err = %v, want %v", err1, sentinel)
		}
		if migrateCalls != 1 {
			t.Fatalf("migrateCalls = %d, want 1", migrateCalls)
		}

		e := pool.entry(base)
		e.mu.RLock()
		tplName := e.name
		e.mu.RUnlock()
		if tplName == "" {
			t.Fatal("failed template was not registered for cleanup")
		}
		t.Cleanup(func() {
			if err := dropTemplate(context.Background(), admin, tplName); err != nil {
				t.Errorf("drop failed template %s: %v", tplName, err)
			}
		})
		if !dbExists(t, admin, tplName) {
			t.Fatalf("template %s missing before cleanup", tplName)
		}

		_, err2 := pool.ensureTemplate(t, base)
		if !errors.Is(err2, sentinel) {
			t.Fatalf("second ensureTemplate err = %v, want %v", err2, sentinel)
		}
		if migrateCalls != 1 {
			t.Fatalf("second ensureTemplate triggered rebuild: migrateCalls = %d, want 1", migrateCalls)
		}

		if err := pool.cleanup(); err != nil {
			t.Fatalf("cleanup after failed migration: %v", err)
		}
		if dbExists(t, admin, tplName) {
			t.Fatalf("failed template %s still exists after cleanup", tplName)
		}
	})

	t.Run("dropTemplate forces on 55006 in postgres", func(t *testing.T) {
		suffix := make([]byte, 4)
		_, _ = rand.Read(suffix)
		busyName := "mailarchive_test_busy_" + hex.EncodeToString(suffix)
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{busyName}.Sanitize()); err != nil {
			t.Fatalf("create %s: %v", busyName, err)
		}
		t.Cleanup(func() {
			cctx := context.Background()
			_ = waitForNoSessions(cctx, admin, busyName, defaultWaitLimit)
			if err := dropTemplate(cctx, admin, busyName); err != nil {
				t.Errorf("cleanup %s: %v", busyName, err)
			}
		})

		busyURL, err := withDBName(base, busyName)
		if err != nil {
			t.Fatal(err)
		}
		busyConn, err := pgx.Connect(ctx, busyURL)
		if err != nil {
			t.Fatalf("connect %s: %v", busyName, err)
		}
		t.Cleanup(func() { _ = busyConn.Close(context.Background()) })

		if err := dropTemplate(ctx, admin, busyName); err != nil {
			t.Fatalf("dropTemplate on busy database %s: %v", busyName, err)
		}
		if dbExists(t, admin, busyName) {
			t.Fatalf("busy database %s still exists after dropTemplate", busyName)
		}
		if err := busyConn.Ping(ctx); err == nil {
			t.Fatalf("expected session on %s to be terminated by WITH (FORCE)", busyName)
		}
	})

	t.Run("orphan reaper in postgres", func(t *testing.T) {
		createTempDB := func(name string) {
			t.Helper()
			if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
			t.Cleanup(func() {
				if err := dropTemplate(context.Background(), admin, name); err != nil {
					t.Errorf("drop %s: %v", name, err)
				}
			})
		}
		createTempDBWithOID := func(name string) int64 {
			t.Helper()
			createTempDB(name)
			var oid int64
			if err := admin.QueryRow(ctx, `SELECT oid::bigint FROM pg_database WHERE datname = $1`, name).Scan(&oid); err != nil {
				t.Fatalf("oid of %s: %v", name, err)
			}
			return oid
		}

		suffix := make([]byte, 4)
		_, _ = rand.Read(suffix)
		tag := hex.EncodeToString(suffix)

		// Give this subtest its own maintenance DB so other test processes'
		// reapers ignore its templates. Registered before connectBase so LIFO
		// cleanup closes lockHolder and reaperConn before dropping it.
		maintName := "mailarchive_test_reaperbase_" + tag
		baseOID := createTempDBWithOID(maintName)
		maintURL, err := withDBName(base, maintName)
		if err != nil {
			t.Fatal(err)
		}

		// Hold the live template's advisory lock on a dedicated connection
		// distinct from the reaper's connection (session advisory locks are
		// reentrant within the same session).
		lockHolder := connectBase(t, maintURL)
		reaperConn := connectBase(t, maintURL)

		var liveLockID int32
		var locked bool
		for range 32 {
			liveLockID = randomLockID()
			if err := lockHolder.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, $2)`, templateLockClass, liveLockID).Scan(&locked); err != nil {
				t.Fatal(err)
			}
			if locked {
				break
			}
		}
		if !locked {
			t.Fatal("could not acquire test live lock")
		}
		t.Cleanup(func() {
			_, _ = lockHolder.Exec(context.Background(), `SELECT pg_advisory_unlock($1, $2)`, templateLockClass, liveLockID)
		})

		orphanLockID := randomLockID()
		for orphanLockID == liveLockID {
			orphanLockID = randomLockID()
		}

		// 1. Unlocked same-base orphan -> must be dropped.
		orphanSameBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, orphanLockID)
		createTempDB(orphanSameBase)

		// 2. Locked same-base live template -> must be spared.
		liveSameBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, liveLockID)
		createTempDB(liveSameBase)

		// 3. Template belonging to another live maintenance DB -> must be spared.
		otherLiveOID := createTempDBWithOID("mailarchive_test_livebase_" + tag)
		tplOfOtherLive := fmt.Sprintf("mailarchive_tpl_%d_%08x", otherLiveOID, randomLockID())
		createTempDB(tplOfOtherLive)

		// 4. Template whose maintenance DB was dropped -> must be dropped.
		//    Do not read its OID back: another reaper may remove it in between.
		droppedBaseName := "mailarchive_test_dropbase_" + tag
		droppedBaseOID := createTempDBWithOID(droppedBaseName)
		if _, err := admin.Exec(ctx, "DROP DATABASE "+pgx.Identifier{droppedBaseName}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Fatalf("drop temp base %s: %v", droppedBaseName, err)
		}
		orphanDroppedBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", droppedBaseOID, randomLockID())
		createTempDB(orphanDroppedBase)

		// 5. Lookalike name that a LIKE 'mailarchive_tpl_<base_oid>_%' would
		//    match -> must be spared.
		lookalike := fmt.Sprintf("mailarchive_tpl_%dx_%08x", baseOID, randomLockID())
		createTempDB(lookalike)

		// 6. Lock ID above 31 bits (this package never creates such a name) -> must be spared.
		highBitSameBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, uint32(randomLockID())|0x80000000)
		createTempDB(highBitSameBase)

		if err := reapOrphans(ctx, reaperConn, baseOID); err != nil {
			t.Fatalf("reapOrphans: %v", err)
		}

		if dbExists(t, admin, orphanSameBase) {
			t.Errorf("unlocked orphan %s was not reaped", orphanSameBase)
		}
		if dbExists(t, admin, orphanDroppedBase) {
			t.Errorf("dropped-base orphan %s was not reaped", orphanDroppedBase)
		}
		if !dbExists(t, admin, liveSameBase) {
			t.Errorf("locked live template %s was wrongly reaped", liveSameBase)
		}
		if !dbExists(t, admin, tplOfOtherLive) {
			t.Errorf("other live maintenance DB template %s was wrongly reaped", tplOfOtherLive)
		}
		if !dbExists(t, admin, lookalike) {
			t.Errorf("lookalike database %s was wrongly reaped", lookalike)
		}
		if !dbExists(t, admin, highBitSameBase) {
			t.Errorf("above-31-bit database %s was wrongly reaped", highBitSameBase)
		}
	})
}

// TestTemplateWorksWithCreatedbOnlyRole verifies that template setup,
// migration, disallowing connections, copying, resetting offline_feed, and
// cleanup all work with a non-superuser role that only has CREATEDB, leaving
// no databases owned by the role behind.
//
// Counter-proofs, each fails:
//   - execute a superuser-only statement (such as
//     SET session_replication_role = replica) during template setup: setup
//     fails with permission denied under the CREATEDB-only role;
//   - skip p.dropFn in templatePool.cleanup: template remains and cleanup
//     reports the leftover database owned by the role before dropping it as
//     admin and dropping the role.
func TestTemplateWorksWithCreatedbOnlyRole(t *testing.T) {
	base := requireBaseURL(t)
	admin := connectBase(t, base)
	ctx := context.Background()

	var canCreateRole bool
	if err := admin.QueryRow(ctx, `SELECT rolcreaterole OR rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&canCreateRole); err != nil {
		t.Fatal(err)
	}
	if !canCreateRole {
		t.Skip("the test role cannot create roles")
	}

	suffix := make([]byte, 4)
	_, _ = rand.Read(suffix)
	role := "tpl_createdb_" + hex.EncodeToString(suffix)
	pw := "pw_" + hex.EncodeToString(suffix)
	ident := pgx.Identifier{role}.Sanitize()

	if _, err := admin.Exec(ctx, "CREATE ROLE "+ident+" LOGIN PASSWORD '"+pw+"' NOSUPERUSER NOCREATEROLE CREATEDB"); err != nil {
		t.Fatalf("create role: %v", err)
	}
	t.Cleanup(func() {
		cctx := context.Background()
		rows, err := admin.Query(cctx, `SELECT datname FROM pg_database WHERE pg_get_userbyid(datdba) = $1`, role)
		if err != nil {
			t.Errorf("list databases owned by %s: %v", role, err)
		} else {
			owned, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				t.Errorf("collect databases owned by %s: %v", role, err)
			}
			if len(owned) > 0 {
				if _, err := admin.Exec(cctx, "GRANT "+ident+" TO CURRENT_USER"); err != nil {
					t.Errorf("grant %s to current_user: %v", role, err)
				}
				for _, db := range owned {
					t.Errorf("role %s still owned database %s before DROP ROLE", role, db)
					if err := dropTemplate(cctx, admin, db); err != nil {
						t.Errorf("drop database %s owned by %s: %v", db, role, err)
					}
				}
			}
		}
		if _, err := admin.Exec(cctx, "DROP ROLE "+ident); err != nil {
			t.Errorf("drop role %s: %v", role, err)
			_, _ = admin.Exec(cctx, "GRANT "+ident+" TO CURRENT_USER")
			_, _ = admin.Exec(cctx, "DROP OWNED BY "+ident)
			_, _ = admin.Exec(cctx, "DROP ROLE IF EXISTS "+ident)
		}
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, pw)
	roleURL := u.String()

	pool := newTemplatePool()
	var tplName string
	var stderr bytes.Buffer
	code := pool.runMain(func() int {
		t.Run("createdb role", func(t *testing.T) {
			st, copyURL := pool.newWithURL(t, roleURL)
			e := pool.entry(roleURL)
			e.mu.RLock()
			tplName = e.name
			e.mu.RUnlock()

			epoch, id, want := readOfflineFeed(t, copyURL)
			if epoch == "" || id != want {
				t.Fatalf("offline_feed epoch=%q id=%q want=%q", epoch, id, want)
			}
			changed, err := st.CheckOfflineIdentity(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil || changed {
				t.Fatalf("CheckOfflineIdentity = (%v, %v), want (false, nil)", changed, err)
			}
		})
		return 0
	}, &stderr)

	if code != 0 || stderr.Len() != 0 {
		t.Fatalf("runMain code=%d stderr=%q", code, stderr.String())
	}
	if tplName == "" {
		t.Fatal("expected template to be created")
	}
	if dbExists(t, admin, tplName) {
		t.Fatalf("template %s still exists after CREATEDB-only cleanup", tplName)
	}
}

// TestTemplateConcurrentCopies runs parallel NewWithURL calls under -race and
// verifies every copy succeeds with distinct offline_feed.epoch and valid
// distinct offline_feed.identity.
//
// Counter-proof: leave a connection open on the template database during
// setup (e.g. omit defer st.Close() in migrateTemplate): template setup fails
// waiting for open sessions in pg_stat_activity to close (and if that wait is
// also omitted, CREATE DATABASE ... TEMPLATE fails with SQLSTATE 55006 after
// PostgreSQL's 5 s wait).
func TestTemplateConcurrentCopies(t *testing.T) {
	requireBaseURL(t)
	const copies = 6
	var mu sync.Mutex
	epochs := map[string]bool{}
	identities := map[string]bool{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	t.Run("copies", func(t *testing.T) {
		for i := range copies {
			t.Run(fmt.Sprintf("%d", i), func(t *testing.T) {
				t.Parallel()
				st, copyURL := NewWithURL(t)
				epoch, id, want := readOfflineFeed(t, copyURL)
				if epoch == "" {
					t.Fatal("empty offline_feed.epoch")
				}
				if id != want {
					t.Fatalf("identity = %q, want %q", id, want)
				}
				changed, err := st.CheckOfflineIdentity(ctx, log)
				if err != nil || changed {
					t.Fatalf("CheckOfflineIdentity = (%v, %v), want (false, nil)", changed, err)
				}
				mu.Lock()
				epochs[epoch] = true
				identities[id] = true
				mu.Unlock()
			})
		}
	})

	if len(epochs) != copies {
		t.Fatalf("got %d distinct epochs, want %d", len(epochs), copies)
	}
	if len(identities) != copies {
		t.Fatalf("got %d distinct identities, want %d", len(identities), copies)
	}
}
