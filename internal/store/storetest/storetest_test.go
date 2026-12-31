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
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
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

// TestTemplateCleanupAndOrphanReaper verifies:
//   - normal cleanup drops the template from pg_database, and runMain writes
//     cleanup errors to stderr and returns a non-zero exit code;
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
//   - omit the pg_try_advisory_lock check in reapOrphans: live locked template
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
				_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{leaked}.Sanitize()+" WITH (FORCE)")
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
			_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{tplName}.Sanitize()+" WITH (FORCE)")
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

	t.Run("orphan reaper in postgres", func(t *testing.T) {
		var baseOID int64
		if err := admin.QueryRow(ctx, `SELECT oid::bigint FROM pg_database WHERE datname = current_database()`).Scan(&baseOID); err != nil {
			t.Fatal(err)
		}

		createTempDB := func(name string) int64 {
			t.Helper()
			if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
				t.Fatalf("create %s: %v", name, err)
			}
			t.Cleanup(func() {
				_, _ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)")
			})
			var oid int64
			if err := admin.QueryRow(ctx, `SELECT oid::bigint FROM pg_database WHERE datname = $1`, name).Scan(&oid); err != nil {
				t.Fatalf("oid of %s: %v", name, err)
			}
			return oid
		}

		// Hold the live template's advisory lock on a dedicated connection
		// distinct from the reaper's connection (session advisory locks are
		// reentrant within the same session).
		lockHolder := connectBase(t, base)
		reaperConn := connectBase(t, base)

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

		suffix := make([]byte, 4)
		_, _ = rand.Read(suffix)
		tag := hex.EncodeToString(suffix)

		// 1. Unlocked same-base orphan -> must be dropped.
		orphanSameBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, orphanLockID)
		createTempDB(orphanSameBase)

		// 2. Locked same-base live template -> must be spared.
		liveSameBase := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, liveLockID)
		createTempDB(liveSameBase)

		// 3. Template belonging to another live maintenance DB -> must be spared.
		otherLiveOID := createTempDB("mailarchive_test_livebase_" + tag)
		tplOfOtherLive := fmt.Sprintf("mailarchive_tpl_%d_%08x", otherLiveOID, randomLockID())
		createTempDB(tplOfOtherLive)

		// 4. Template whose maintenance DB was dropped -> must be dropped.
		droppedBaseName := "mailarchive_test_dropbase_" + tag
		droppedBaseOID := createTempDB(droppedBaseName)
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
		highBitSameBase := fmt.Sprintf("mailarchive_tpl_%d_80000000", baseOID)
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
// cleanup all work with a non-superuser role that only has CREATEDB.
//
// Counter-proof: execute a superuser-only statement (such as
// SET session_replication_role = replica) during template setup: setup fails
// with permission denied under the CREATEDB-only role.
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
		_, _ = admin.Exec(context.Background(), "DROP ROLE IF EXISTS "+ident)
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
