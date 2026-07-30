package migrate

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// These tests run the real phase machine against a real PostgreSQL cluster. They
// are skipped unless PGSHIFT_TEST_PORT is set, so `go test ./...` stays offline
// and CI's unit run needs no database — but the integration behaviour is still
// one command away (`make test-integration`) and CI runs it as a separate job
// against a service container.
//
// The assertions here inspect the catalog and the data, never the migrator's own
// return values, for the same reason the benchmark's checkers do: a tool that
// grades its own homework proves only that it is self-consistent.

func testConn(t *testing.T, app string) *pgwire.Conn {
	t.Helper()
	portStr := os.Getenv("PGSHIFT_TEST_PORT")
	if portStr == "" {
		t.Skip("set PGSHIFT_TEST_PORT (and PGSHIFT_TEST_PASSWORD) to run integration tests")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("bad PGSHIFT_TEST_PORT: %v", err)
	}
	pw := os.Getenv("PGSHIFT_TEST_PASSWORD")
	if pw == "" {
		pw = "pgshift"
	}
	c, err := pgwire.Connect(context.Background(), pgwire.Config{
		Host: "127.0.0.1", Port: port, User: envOrTest("PGSHIFT_TEST_USER", "pgshift"),
		Password: pw, Database: envOrTest("PGSHIFT_TEST_DATABASE", "pgshift"),
		AppName: app, LockTimeout: 3 * time.Second, StatementTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	return c
}

func testReplica(t *testing.T) *pgwire.Conn {
	t.Helper()
	portStr := os.Getenv("PGSHIFT_TEST_REPLICA_PORT")
	if portStr == "" {
		return nil
	}
	port, _ := strconv.Atoi(portStr)
	pw := os.Getenv("PGSHIFT_TEST_PASSWORD")
	if pw == "" {
		pw = "pgshift"
	}
	c, err := pgwire.Connect(context.Background(), pgwire.Config{
		Host: "127.0.0.1", Port: port, User: envOrTest("PGSHIFT_TEST_USER", "pgshift"),
		Password: pw, Database: envOrTest("PGSHIFT_TEST_DATABASE", "pgshift"), AppName: "pgshift-test-replica",
	})
	if err != nil {
		t.Fatalf("connect replica: %v", err)
	}
	return c
}

func envOrTest(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func seedTestTable(t *testing.T, c *pgwire.Conn, table string, n int) {
	t.Helper()
	ctx := context.Background()
	qt := pgwire.QuoteIdent(table)
	if _, err := c.Exec(ctx, "DROP TABLE IF EXISTS "+qt); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, fmt.Sprintf(
		`CREATE TABLE %s (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
		 amount integer NOT NULL, updated_at timestamptz DEFAULT now())`, qt)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ExecParams(ctx, fmt.Sprintf(
		`INSERT INTO %s (amount) SELECT (g %% 1000000000)::integer FROM generate_series(1,$1) g`, qt), n); err != nil {
		t.Fatal(err)
	}
}

func testPlan(table string) Plan {
	p := DefaultPlan()
	p.Name = "it_" + table
	p.Table = table
	p.Column = "amount"
	p.NewType = "bigint"
	p.PrimaryKey = "id"
	p.Backfill.TargetLagMS = 0
	p.Cutover.LockTimeoutMS = 500
	return p
}

// TestFullCycleIntraRow runs expand→backfill→verify→cutover→contract on a quiet
// table and asserts, from the catalog, that the column is bigint at the end and
// the values survived — with the single-node (intra-row) verifier.
func TestFullCycleIntraRow(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, "pgshift-test")
	defer c.Close()
	if err := EnsureState(ctx, c); err != nil {
		t.Fatal(err)
	}
	table := "it_cycle"
	seedTestTable(t, c, table, 5000)

	p := testPlan(table)
	_ = DeleteState(ctx, c, p.Name)
	m := New(c, &p)

	if _, err := m.Preflight(ctx); err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if err := m.Expand(ctx); err != nil {
		t.Fatalf("expand: %v", err)
	}
	if err := m.Backfill(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	res, err := m.VerifyAndAdvance(ctx)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if res.Mode != "intra-row" {
		t.Errorf("expected intra-row mode with no replica, got %q", res.Mode)
	}
	if !res.Equal {
		t.Fatalf("verify reported not equal: %+v", res)
	}
	if err := m.Cutover(ctx); err != nil {
		t.Fatalf("cutover: %v", err)
	}

	// Independent catalog check: the live column is bigint.
	ci, ok, err := InspectColumn(ctx, c, "", table, "amount")
	if err != nil || !ok {
		t.Fatalf("inspect: %v ok=%v", err, ok)
	}
	if ci.Type != "bigint" {
		t.Errorf("column type after cutover = %q, want bigint", ci.Type)
	}

	// Independent data check: no row where amount differs from the old column.
	q := fmt.Sprintf("SELECT count(*) FROM %s WHERE amount IS DISTINCT FROM %s::bigint",
		pgwire.QuoteIdent(table), pgwire.QuoteIdent(p.OldColumnName()))
	cnt, err := c.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := cnt.ScanOneInt64(); n != 0 {
		t.Errorf("%d rows differ between new and old column after cutover", n)
	}

	if err := m.Contract(ctx, true); err != nil {
		t.Fatalf("contract: %v", err)
	}
	// After contract the old column is gone.
	if _, ok, _ := InspectColumn(ctx, c, "", table, p.OldColumnName()); ok {
		t.Error("old column still present after contract")
	}
}

// TestPreflightRejectsNonUniqueKey confirms the catalog-based guard: a chunk key
// with no unique index is refused, because a range-chunked backfill silently
// skips duplicate keys spanning a boundary.
func TestPreflightRejectsNonUniqueKey(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, "pgshift-test")
	defer c.Close()
	if err := EnsureState(ctx, c); err != nil {
		t.Fatal(err)
	}
	table := "it_nonuniq"
	if _, err := c.Exec(ctx, "DROP TABLE IF EXISTS "+pgwire.QuoteIdent(table)); err != nil {
		t.Fatal(err)
	}
	// k is NOT unique.
	if _, err := c.Exec(ctx, fmt.Sprintf(
		"CREATE TABLE %s (k bigint NOT NULL, amount integer NOT NULL)", pgwire.QuoteIdent(table))); err != nil {
		t.Fatal(err)
	}
	p := testPlan(table)
	p.PrimaryKey = "k"
	_ = DeleteState(ctx, c, p.Name)
	m := New(c, &p)
	_, err := m.Preflight(ctx)
	if err == nil {
		t.Fatal("preflight must reject a non-unique chunk key")
	}
}

// TestRollbackFromCutoverPreservesWrites is the cutover-rollback guarantee: a
// write made after cutover survives the rollback, because the reverse trigger
// kept the old column current.
func TestRollbackFromCutoverPreservesWrites(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, "pgshift-test")
	defer c.Close()
	if err := EnsureState(ctx, c); err != nil {
		t.Fatal(err)
	}
	table := "it_rb_cutover"
	seedTestTable(t, c, table, 2000)
	p := testPlan(table)
	_ = DeleteState(ctx, c, p.Name)
	m := New(c, &p)

	mustPhase(t, m, ctx)

	// Write through the application view (the original column name) after cutover.
	ins := fmt.Sprintf("INSERT INTO %s (amount) VALUES (777) RETURNING id", pgwire.QuoteIdent(table))
	r, err := c.Query(ctx, ins)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := r.ScanOneInt64()

	if _, err := m.Rollback(ctx, true); err != nil {
		t.Fatalf("rollback: %v", err)
	}
	// The post-cutover write must still be readable, and the column is integer.
	got, err := c.QueryParams(ctx, fmt.Sprintf("SELECT amount FROM %s WHERE id=$1", pgwire.QuoteIdent(table)), key)
	if err != nil {
		t.Fatal(err)
	}
	v, err := got.ScanOneInt64()
	if err != nil {
		t.Fatalf("post-cutover row not found after rollback — the reverse trigger lost it: %v", err)
	}
	if v != 777 {
		t.Errorf("post-cutover write = %d, want 777 (lost by rollback)", v)
	}
	ci, _, _ := InspectColumn(ctx, c, "", table, "amount")
	if ci.Type != "integer" {
		t.Errorf("column type after rollback = %q, want integer", ci.Type)
	}
}

func mustPhase(t *testing.T, m *Migrator, ctx context.Context) {
	t.Helper()
	if _, err := m.Preflight(ctx); err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if err := m.Expand(ctx); err != nil {
		t.Fatalf("expand: %v", err)
	}
	if err := m.Backfill(ctx); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if _, err := m.VerifyAndAdvance(ctx); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if err := m.Cutover(ctx); err != nil {
		t.Fatalf("cutover: %v", err)
	}
}

// TestCutoverReconcilesStateAfterCrash covers the window where the swap commits
// but the state save does not.
//
// SaveState runs in its own transaction after the cutover transaction commits, so
// a connection drop between them leaves a cut-over SCHEMA with a state row still
// reading "verified". Re-running cutover used to attempt the first rename again
// and fail with 42701 duplicate_column — non-retryable — while contract refused
// because the recorded phase was below cutover. Unrecoverable without manual
// surgery. The crash is simulated by rewinding the state row after a successful
// cutover, which reproduces exactly that on-disk state.
func TestCutoverReconcilesStateAfterCrash(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, "pgshift-test")
	defer c.Close()
	if err := EnsureState(ctx, c); err != nil {
		t.Fatal(err)
	}
	table := "it_cutover_crash"
	seedTestTable(t, c, table, 1000)
	p := testPlan(table)
	_ = DeleteState(ctx, c, p.Name)
	m := New(c, &p)

	mustPhase(t, m, ctx) // through cutover

	// Simulate the crash: the schema is cut over, but rewind the recorded phase to
	// what it was before the (lost) save.
	if err := SaveState(ctx, c, &p, PhaseVerified, "", 0, "simulated crash before cutover state save"); err != nil {
		t.Fatal(err)
	}

	// Re-running cutover must reconcile from the catalog, not fail.
	if err := m.Cutover(ctx); err != nil {
		t.Fatalf("cutover on an already-cut-over schema must reconcile the state row, not fail: %v", err)
	}
	st, err := LoadState(ctx, c, p.Name)
	if err != nil {
		t.Fatal(err)
	}
	if st.Phase != PhaseCutOver {
		t.Errorf("phase after reconciliation = %q, want cutover", st.Phase)
	}
	// And contract must now be permitted (it was refused before the fix).
	if err := m.Contract(ctx, true); err != nil {
		t.Errorf("contract should be permitted after reconciliation: %v", err)
	}
}

// TestCrossNodeVerifyCatchesFault runs the cross-node verifier against a
// fault-injected trigger and confirms it reports a mismatch — the core
// correctness claim, exercised end to end. Requires a replica.
func TestCrossNodeVerifyCatchesFault(t *testing.T) {
	ctx := context.Background()
	c := testConn(t, "pgshift-test")
	defer c.Close()
	replica := testReplica(t)
	if replica == nil {
		t.Skip("set PGSHIFT_TEST_REPLICA_PORT to run the cross-node verify test")
	}
	defer replica.Close()
	if err := EnsureState(ctx, c); err != nil {
		t.Fatal(err)
	}
	table := "it_xnode_fault"
	seedTestTable(t, c, table, 3000)
	p := testPlan(table)
	_ = DeleteState(ctx, c, p.Name)
	m := New(c, &p, WithFault(FaultLossy), WithReplica(replica))

	if _, err := m.Preflight(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Expand(ctx); err != nil {
		t.Fatal(err)
	}
	if err := m.Backfill(ctx); err != nil {
		t.Fatal(err)
	}
	// Wait for the replica to replay the backfill so the comparison is against
	// converged data, then verify.
	time.Sleep(500 * time.Millisecond)
	res, err := m.Verify(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Mode != "cross-node" {
		t.Errorf("expected cross-node mode with a replica, got %q", res.Mode)
	}
	if res.Equal {
		t.Error("cross-node verify certified lossy-fault data as equal — a false negative")
	}
}
