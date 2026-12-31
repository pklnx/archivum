// Package storetest provides a throwaway PostgreSQL database for tests.
package storetest

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/pklnx/archivum/internal/store"
	"github.com/pklnx/archivum/internal/testwait"
)

// EnvURL names the variable holding a PostgreSQL URL with CREATEDB rights.
const EnvURL = "TEST_DATABASE_URL"

const (
	// templateLockClass is the first key of the session advisory lock that
	// guards a process's live template database against orphan reaping.
	templateLockClass int32 = 0x6d74 // "mt"

	// defaultWaitLimit bounds session-drain waits when no testing.TB deadline
	// is available.
	defaultWaitLimit = 30 * time.Second
)

// templateNameRE matches the exact full name of a template database created
// by this package: mailarchive_tpl_<base_oid>_<8hex>. Exact matching (never
// LIKE) prevents matching other maintenance databases whose OIDs share a
// prefix or names with extra characters.
var templateNameRE = regexp.MustCompile(`^mailarchive_tpl_([0-9]+)_([0-9a-f]{8})$`)

var defaultPool = newTemplatePool()

// Main runs m with a per-process migrated template database enabled so that
// New and NewWithURL copy the template instead of running all migrations for
// every test. Packages that call New or NewWithURL invoke it from TestMain:
//
//	func TestMain(m *testing.M) { os.Exit(storetest.Main(m)) }
//
// Cleanup runs when m.Run returns (on both passing and failing runs); any
// template drop error is written to os.Stderr and forces a non-zero exit
// code. If a test panics, the process exits in the test's goroutine without
// running Main's deferred cleanup; the template stays behind until the next
// run's orphan reaper removes it.
func Main(m *testing.M) int {
	return defaultPool.runMain(m.Run, os.Stderr)
}

type templatePool struct {
	enabled atomic.Bool

	mu      sync.Mutex
	entries map[string]*templateEntry

	// Overridable hooks for unit and failure-mode tests in this package.
	migrateFn func(ctx context.Context, tplURL string) error
	dropFn    func(ctx context.Context, conn *pgx.Conn, name string) error
}

type templateEntry struct {
	initOnce sync.Once
	initErr  error

	// mu guards copying (RLock) against teardown/drop (Lock).
	mu     sync.RWMutex
	name   string
	keeper *pgx.Conn
	closed bool
}

func newTemplatePool() *templatePool {
	return &templatePool{
		entries:   map[string]*templateEntry{},
		migrateFn: migrateTemplate,
		dropFn:    dropTemplate,
	}
}

func (p *templatePool) runMain(run func() int, stderr io.Writer) (code int) {
	p.enabled.Store(true)
	defer func() {
		if err := p.cleanup(); err != nil {
			_, _ = fmt.Fprintf(stderr, "storetest: cleanup templates: %v\n", err)
			if code == 0 {
				code = 1
			}
		}
	}()
	return run()
}

func (p *templatePool) entry(base string) *templateEntry {
	p.mu.Lock()
	defer p.mu.Unlock()
	e, ok := p.entries[base]
	if !ok {
		e = &templateEntry{}
		p.entries[base] = e
	}
	return e
}

func (p *templatePool) ensureTemplate(tb testing.TB, base string) (*templateEntry, error) {
	e := p.entry(base)
	e.initOnce.Do(func() {
		e.initErr = p.initTemplate(tb, base, e)
	})
	if e.initErr != nil {
		return nil, e.initErr
	}
	return e, nil
}

func (p *templatePool) initTemplate(tb testing.TB, base string, e *templateEntry) error {
	ctx := context.Background()
	keeper, err := pgx.Connect(ctx, base)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}

	var baseOID int64
	if err := keeper.QueryRow(ctx, `SELECT oid::bigint FROM pg_database WHERE datname = current_database()`).Scan(&baseOID); err != nil {
		_ = keeper.Close(ctx)
		return fmt.Errorf("read database oid: %w", err)
	}

	// Run the orphan reaper BEFORE keeper acquires its own advisory lock.
	// PostgreSQL session advisory locks are reentrant within the same
	// session, so reaping on a connection that holds a live template's lock
	// would re-acquire that lock and drop the live template.
	if err := reapOrphans(ctx, keeper, baseOID); err != nil {
		_ = keeper.Close(ctx)
		return fmt.Errorf("reap orphan templates: %w", err)
	}

	var lockID int32
	var locked bool
	for range 32 {
		lockID = randomLockID()
		if err := keeper.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, $2)`, templateLockClass, lockID).Scan(&locked); err != nil {
			_ = keeper.Close(ctx)
			return fmt.Errorf("acquire template lock: %w", err)
		}
		if locked {
			break
		}
	}
	if !locked {
		_ = keeper.Close(ctx)
		return fmt.Errorf("could not acquire template advisory lock")
	}

	tplName := fmt.Sprintf("mailarchive_tpl_%d_%08x", baseOID, lockID)
	if _, err := keeper.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{tplName}.Sanitize()); err != nil {
		_ = keeper.Close(ctx)
		return fmt.Errorf("create template %s: %w", tplName, err)
	}

	// Register the template and keeper for cleanup immediately after CREATE
	// DATABASE so a failed migration or wait error still drops it when Main
	// cleans up, while keeping the advisory lock held until cleanup runs (if
	// the process panics or is killed, the advisory lock releases on exit and
	// the next run's orphan reaper drops it).
	e.mu.Lock()
	e.name = tplName
	e.keeper = keeper
	e.mu.Unlock()

	tplURL, err := withDBName(base, tplName)
	if err != nil {
		return fmt.Errorf("template url: %w", err)
	}
	if err := p.migrateFn(ctx, tplURL); err != nil {
		return fmt.Errorf("migrate template %s: %w", tplName, err)
	}

	if _, err := keeper.Exec(ctx, "ALTER DATABASE "+pgx.Identifier{tplName}.Sanitize()+" ALLOW_CONNECTIONS false"); err != nil {
		return fmt.Errorf("disallow connections on template %s: %w", tplName, err)
	}

	limit := defaultWaitLimit
	if tb != nil {
		limit = testwait.Limit(tb)
	}
	if err := waitForNoSessions(ctx, keeper, tplName, limit); err != nil {
		return fmt.Errorf("wait for sessions on template %s: %w", tplName, err)
	}
	return nil
}

func (p *templatePool) newWithURL(t *testing.T, base string) (*store.Store, string) {
	t.Helper()
	e, err := p.ensureTemplate(t, base)
	if err != nil {
		t.Fatalf("template setup: %v", err)
	}

	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	copyName := "mailarchive_test_" + hex.EncodeToString(suffix)

	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		_ = admin.Close(ctx)
		t.Fatal("template pool already cleaned up")
	}
	tplName := e.name
	_, err = admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{copyName}.Sanitize()+" TEMPLATE "+pgx.Identifier{tplName}.Sanitize())
	e.mu.RUnlock()
	if err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create database from template %s: %v", tplName, err)
	}
	t.Cleanup(func() {
		cleanupTestDB(ctx, t, admin, copyName)
		_ = admin.Close(ctx)
	})

	copyURL, err := withDBName(base, copyName)
	if err != nil {
		t.Fatal(err)
	}
	if err := resetCopiedDB(ctx, copyURL); err != nil {
		t.Fatalf("reset copied database %s: %v", copyName, err)
	}

	st, err := store.Open(ctx, copyURL)
	if err != nil {
		t.Fatal(err)
	}
	// Registered after the drop, so it runs before it.
	t.Cleanup(st.Close)
	return st, copyURL
}

func (p *templatePool) cleanup() error {
	p.mu.Lock()
	entries := make([]*templateEntry, 0, len(p.entries))
	for _, e := range p.entries {
		entries = append(entries, e)
	}
	clear(p.entries)
	p.mu.Unlock()

	ctx := context.Background()
	var errs []error
	for _, e := range entries {
		e.mu.Lock()
		e.closed = true
		name, keeper := e.name, e.keeper
		e.name, e.keeper = "", nil
		e.mu.Unlock()
		if keeper == nil {
			continue
		}
		if name != "" {
			if err := p.dropFn(ctx, keeper, name); err != nil {
				errs = append(errs, fmt.Errorf("drop template %s: %w", name, err))
			}
		}
		if err := keeper.Close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close keeper for %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

func migrateTemplate(ctx context.Context, tplURL string) error {
	st, err := store.Open(ctx, tplURL)
	if err != nil {
		return err
	}
	defer st.Close()
	_, err = st.Migrate(ctx)
	return err
}

type pgExecer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}

// dropTemplate drops a template database with a plain DROP DATABASE IF EXISTS
// first and retries WITH (FORCE) only when PostgreSQL reports SQLSTATE 55006
// (object_in_use). Plain DROP DATABASE lets PostgreSQL stop any autovacuum
// worker in the template itself, whereas WITH (FORCE) checks termination
// rights on every backend in the database and fails with 42501 for a
// CREATEDB-only role while autovacuum is running.
func dropTemplate(ctx context.Context, conn *pgx.Conn, name string) error {
	return dropTemplateOn(ctx, conn, name)
}

func dropTemplateOn(ctx context.Context, exec pgExecer, name string) error {
	ident := pgx.Identifier{name}.Sanitize()
	_, err := exec.Exec(ctx, "DROP DATABASE IF EXISTS "+ident)
	if isObjectInUse(err) {
		_, err = exec.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)")
	}
	return err
}

// dropTestDBOn drops a per-test database with DROP DATABASE IF EXISTS ... WITH
// (FORCE) first (so open test sessions are terminated) and retries once with a
// plain DROP DATABASE IF EXISTS only on SQLSTATE 42501
// (insufficient_privilege), so a CREATEDB-only role lets PostgreSQL stop any
// autovacuum worker in the copy itself.
func dropTestDBOn(ctx context.Context, exec pgExecer, name string) error {
	ident := pgx.Identifier{name}.Sanitize()
	_, err := exec.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)")
	if isInsufficientPrivilege(err) {
		_, err = exec.Exec(ctx, "DROP DATABASE IF EXISTS "+ident)
	}
	return err
}

func cleanupTestDB(ctx context.Context, tb testing.TB, exec pgExecer, name string) {
	tb.Helper()
	if err := dropTestDBOn(ctx, exec, name); err != nil {
		tb.Errorf("drop test database %s: %v", name, err)
	}
}

func waitForNoSessions(ctx context.Context, conn *pgx.Conn, datname string, limit time.Duration) error {
	wctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for {
		var n int
		if err := conn.QueryRow(wctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = $1`, datname).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}

func resetCopiedDB(ctx context.Context, copyURL string) error {
	conn, err := pgx.Connect(ctx, copyURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	tag, err := conn.Exec(ctx, `UPDATE offline_feed SET epoch = gen_random_uuid(), identity = offline_feed_identity()`)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("expected 1 offline_feed row, updated %d", tag.RowsAffected())
	}
	return nil
}

func withDBName(base, name string) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", err
	}
	u.Path = "/" + name
	return u.String(), nil
}

// randomLockID returns a random 31-bit non-negative int32 (0..2^31-1) so it
// fits PostgreSQL's two-key int4 advisory lock functions directly.
func randomLockID() int32 {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return int32(binary.BigEndian.Uint32(b[:]) & 0x7fffffff) //nolint:gosec // masked to 31 bits
}

type pgDatabase struct {
	oid   int64
	name  string
	owned bool
}

type orphanCandidate struct {
	name      string
	needsLock bool
	lockID    int32
}

// orphansToReap picks current_user-owned template databases to drop from a
// single snapshot of pg_database:
//   - templates of baseOID require an advisory-lock check (live keepers hold
//     their lock),
//   - templates whose base OID is no longer in pg_database have no live
//     maintenance database or keeper and can be dropped directly,
//   - templates of other live maintenance databases (including OID-prefix
//     collisions) and non-matching names are spared.
func orphansToReap(dbs []pgDatabase, baseOID int64) []orphanCandidate {
	liveOIDs := make(map[int64]bool, len(dbs))
	for _, d := range dbs {
		liveOIDs[d.oid] = true
	}
	var out []orphanCandidate
	for _, d := range dbs {
		if !d.owned {
			continue
		}
		m := templateNameRE.FindStringSubmatch(d.name)
		if m == nil {
			continue
		}
		tplBaseOID, err := strconv.ParseInt(m[1], 10, 64)
		if err != nil {
			continue
		}
		lockVal, err := strconv.ParseUint(m[2], 16, 31)
		if err != nil {
			continue
		}
		switch {
		case tplBaseOID == baseOID:
			out = append(out, orphanCandidate{name: d.name, needsLock: true, lockID: int32(lockVal)}) //nolint:gosec // 31-bit value fits non-negative int32
		case !liveOIDs[tplBaseOID]:
			out = append(out, orphanCandidate{name: d.name})
		}
	}
	return out
}

// reapOrphans drops template databases left behind by crashed, timed-out, or
// killed test processes. conn must not hold any template advisory lock
// (callers run it before taking their lock, or on a separate connection),
// because PostgreSQL session advisory locks are reentrant within the same
// session. Templates and live maintenance databases are read in one single
// query against pg_database so a newly created maintenance database and its
// template cannot appear dropped.
func reapOrphans(ctx context.Context, conn *pgx.Conn, baseOID int64) error {
	rows, err := conn.Query(ctx, `
		SELECT d.oid::bigint, d.datname, pg_get_userbyid(d.datdba) = current_user
		FROM pg_database d`)
	if err != nil {
		return err
	}
	dbs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (pgDatabase, error) {
		var d pgDatabase
		err := r.Scan(&d.oid, &d.name, &d.owned)
		return d, err
	})
	if err != nil {
		return err
	}

	var errs []error
	for _, c := range orphansToReap(dbs, baseOID) {
		if c.needsLock {
			var locked bool
			if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, $2)`, templateLockClass, c.lockID).Scan(&locked); err != nil {
				errs = append(errs, err)
				continue
			}
			if !locked {
				continue
			}
			err := dropTemplate(ctx, conn, c.name)
			_, _ = conn.Exec(ctx, `SELECT pg_advisory_unlock($1, $2)`, templateLockClass, c.lockID)
			if err != nil && !isUndefinedDatabase(err) {
				errs = append(errs, err)
			}
			continue
		}
		if err := dropTemplate(ctx, conn, c.name); err != nil && !isUndefinedDatabase(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func isObjectInUse(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55006"
}

func isInsufficientPrivilege(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42501"
}

func isUndefinedDatabase(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "3D000"
}

// New creates a fresh, migrated database that is dropped when the test ends.
// The test is skipped if TEST_DATABASE_URL is not set.
func New(t *testing.T) *store.Store {
	t.Helper()
	st, _ := NewWithURL(t)
	return st
}

// NewWithURL is like New and also returns the database URL, for tests that
// need to set up state the store API cannot create. When Main is active, it
// copies a per-process migrated template database; otherwise it falls back to
// NewUnmigrated + Migrate so a binary without TestMain never leaks a template.
func NewWithURL(t *testing.T) (*store.Store, string) {
	t.Helper()
	base := os.Getenv(EnvURL)
	if base == "" {
		t.Skip(EnvURL + " not set; skipping database test")
	}
	if defaultPool.enabled.Load() {
		return defaultPool.newWithURL(t, base)
	}
	dbURL := NewUnmigrated(t)
	ctx := context.Background()
	st, err := store.Open(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	// Registered after the drop, so it runs before it.
	t.Cleanup(st.Close)
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return st, dbURL
}

// NewUnmigrated creates a fresh, empty database without the schema and
// returns its URL. It is dropped when the test ends, after every cleanup
// registered later (stores opened on it close first). The test is skipped
// if TEST_DATABASE_URL is not set.
func NewUnmigrated(t *testing.T) string {
	t.Helper()
	base := os.Getenv(EnvURL)
	if base == "" {
		t.Skip(EnvURL + " not set; skipping database test")
	}
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	name := "mailarchive_test_" + hex.EncodeToString(suffix)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		cleanupTestDB(ctx, t, admin, name)
		_ = admin.Close(ctx)
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	return u.String()
}

// SimulateAlpineDatabase makes the test database at dbURL look like one
// created by the postgres:18-alpine image (musl), which records no collation
// version, while the server (glibc) reports one. It needs a superuser and a
// server that reports a collation version for the database; the test is
// skipped otherwise.
func SimulateAlpineDatabase(t *testing.T, dbURL string) {
	t.Helper()
	ctx := context.Background()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	name := u.Path[1:]
	admin, err := pgx.Connect(ctx, os.Getenv(EnvURL))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	var super bool
	if err := admin.QueryRow(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&super); err != nil {
		t.Fatal(err)
	}
	if !super {
		t.Skip("the test role is no superuser: cannot clear datcollversion")
	}
	var provider string
	var actual *string
	if err := admin.QueryRow(ctx, `SELECT datlocprovider::text, pg_database_collation_actual_version(oid) FROM pg_database WHERE datname = $1`, name).
		Scan(&provider, &actual); err != nil {
		t.Fatal(err)
	}
	if provider != "c" || actual == nil {
		t.Skipf("the test database uses locale provider %q and reports no collation version; the test needs a glibc locale such as en_US.UTF-8", provider)
	}
	if _, err := admin.Exec(ctx, `UPDATE pg_database SET datcollversion = NULL WHERE datname = $1`, name); err != nil {
		t.Fatalf("clear datcollversion: %v", err)
	}
}

// WithMaxConns returns dbURL with a pool of at most n connections, for
// tests of how the store copes with a small pool.
func WithMaxConns(t *testing.T, dbURL string, n int) string {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("pool_max_conns", strconv.Itoa(n))
	u.RawQuery = q.Encode()
	return u.String()
}

// WithApplicationName returns dbURL with the connections' application_name
// set to name, so that a test can find them in pg_stat_activity.
func WithApplicationName(t *testing.T, dbURL, name string) string {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("application_name", name)
	u.RawQuery = q.Encode()
	return u.String()
}

// OtherDatabaseSession opens a session with application_name app in a
// throwaway database of its own, not the test's, and closes it when the test
// ends. A test that terminates backends by application_name on the shared
// server uses it to show that it spares sessions of other databases:
// Ping fails once the session was terminated.
func OtherDatabaseSession(t *testing.T, app string) *pgx.Conn {
	t.Helper()
	ctx := context.Background()
	// Not WithApplicationName: its query string turns a space of the name
	// into a plus sign.
	cfg, err := pgx.ParseConfig(NewUnmigrated(t))
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["application_name"] = app
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	return conn
}

// Viewer returns the accounts userID may read (store.ViewerScope), for
// reads in tests.
func Viewer(t testing.TB, st *store.Store, userID int64) store.Scope {
	t.Helper()
	sc, err := st.ViewerScope(context.Background(), userID)
	if err != nil {
		t.Fatalf("viewer scope of user %d: %v", userID, err)
	}
	return sc
}

// OwnAccount is Viewer narrowed to the user's own account of this name.
func OwnAccount(t testing.TB, st *store.Store, userID int64, name string) store.Scope {
	t.Helper()
	return Viewer(t, st, userID).OwnAccount(name)
}

// ShiftGrant moves an auditor grant's validity window by d (#393), for
// tests of expired and future grants: activity is computed in SQL with
// now(). The trigger that keeps a grant's start fixed is off for the
// update only.
func ShiftGrant(t testing.TB, dbURL string, grantID int64, d time.Duration) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`ALTER TABLE auditor_grants DISABLE TRIGGER auditor_grants_same_group`, nil},
		{`UPDATE auditor_grants SET starts_at = starts_at + $2::interval, ends_at = ends_at + $2::interval WHERE id = $1`,
			[]any{grantID, fmt.Sprintf("%d microseconds", d.Microseconds())}},
		{`ALTER TABLE auditor_grants ENABLE TRIGGER auditor_grants_same_group`, nil},
	} {
		if _, err := tx.Exec(ctx, stmt.sql, stmt.args...); err != nil {
			t.Fatalf("shift grant %d: %v", grantID, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// RemovalsDue makes the scheduled file removals that are due by the
// application's clock due by the database's as well. The store writes due_at
// from the application's clock and the sweep compares it with now() of the
// database; while the database's clock is behind, by milliseconds between a
// Mac and its Linux VM, a removal without a grace period is not due yet. A
// test calls it between scheduling and a sweep that must find the removal;
// one with a grace period left stays as it is.
func RemovalsDue(t testing.TB, dbURL string) {
	t.Helper()
	if err := MakeRemovalsDue(context.Background(), dbURL); err != nil {
		t.Fatal(err)
	}
}

// MakeRemovalsDue is RemovalsDue for goroutines other than the test's.
func MakeRemovalsDue(ctx context.Context, dbURL string) error {
	conn, err := pgx.Connect(ctx, dbURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, `UPDATE blob_removals SET due_at = now() WHERE due_at > now() AND due_at <= $1`, time.Now())
	return err
}

// CredentialVersion returns the user's current credential version
// (store.User.TwoFactorVersion), which the store methods that follow a
// password check take.
func CredentialVersion(t testing.TB, st *store.Store, userID int64) int64 {
	t.Helper()
	u, err := st.GetUserByID(context.Background(), userID)
	if err != nil {
		t.Fatal(err)
	}
	return u.TwoFactorVersion
}
