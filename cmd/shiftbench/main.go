// Command shiftbench produces every measured number in the README.
//
// It is structured as a set of self-contained experiments, each of which sets up
// its own table, runs a live workload, does something to the schema, and writes a
// JSON artifact. The experiments and what each one proves:
//
//	control      A naive `ALTER TABLE ... TYPE bigint` under sustained writes. The
//	             baseline arm: this is what the tool exists to replace, and its
//	             MaxGap is the write stall a zero-downtime migration must not have.
//	treated      The full expand/backfill/verify/cutover cycle under the SAME
//	             workload. Its per-phase latency and MaxGap are the headline claim.
//	faults       The verification experiment: a correct migration verifies clean;
//	             three fault-injected triggers each produce divergence, and the
//	             re-check verifier catches what the single-pass control arm misses.
//	throttle     The backfill's replication-lag response, measured against the real
//	             streaming standby.
//	rollback     Rollback demonstrated from every phase, each verified by a
//	             catalog + checksum check that does not read the tool's own logs.
//
// Nothing here reads the migrator's own success reports to decide whether it
// worked. Every verdict comes from an independent SQL query against the resulting
// table — a checksum, a catalog inspection, a NULL count — because a tool
// grading its own homework proves only that it is internally consistent.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/config"
	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
	"github.com/harsha-moparthy/pgshift/internal/workload"
)

func main() {
	mode := flag.String("mode", "all", "control | treated | faults | throttle | rollback | all")
	out := flag.String("out", "results/run", "output directory for JSON artifacts")
	rows := flag.Int("rows", 200_000, "rows to seed")
	workers := flag.Int("workers", 16, "concurrent workload connections")
	rps := flag.Int("rps", 2000, "aggregate offered writes/sec (0 = unthrottled)")
	seconds := flag.Int("seconds", 0, "extra idle workload seconds around a phase (0 = phase-driven)")
	flag.Parse()

	if err := os.MkdirAll(*out, 0o755); err != nil {
		fatal(err)
	}

	ctx, stop := signalContext()
	defer stop()

	env := environment(ctx)
	writeJSON(filepath.Join(*out, "environment.json"), env)
	fmt.Printf("shiftbench: %s, Go %s, %d rows, %d workers, %d rps\n",
		env.Platform, env.GoVersion, *rows, *workers, *rps)

	r := &runner{outDir: *out, rows: *rows, workers: *workers, rps: *rps, idleSeconds: *seconds}

	run := func(name string, fn func(context.Context) error) {
		if *mode != "all" && *mode != name {
			return
		}
		fmt.Printf("\n=== %s ===\n", name)
		if err := fn(ctx); err != nil {
			if errors.Is(err, context.Canceled) {
				fmt.Printf("%s: interrupted\n", name)
				os.Exit(1)
			}
			fatal(fmt.Errorf("%s: %w", name, err))
		}
	}

	run("control", r.control)
	run("treated", r.treated)
	run("faults", r.faults)
	run("throttle", r.throttle)
	run("rollback", r.rollback)
	fmt.Println("\nshiftbench: done")
}

type runner struct {
	outDir      string
	rows        int
	workers     int
	rps         int
	idleSeconds int
}

const (
	schema = "public"
	valCol = "amount"
	keyCol = "id"
)

// connect opens a control connection to the primary. Distinct from the workload's
// connections so the migration's own statements never wait behind the workload in
// a shared pool — which would make the tool look slower than it is.
func (r *runner) connect(ctx context.Context, app string) (*pgwire.Conn, error) {
	db := config.Env("PGSHIFT_")
	cfg, err := db.PgwireConfig(app, config.DefaultTimeouts)
	if err != nil {
		return nil, err
	}
	return pgwire.Connect(ctx, cfg)
}

// connectReplica opens a read connection to the streaming standby, or returns nil
// (with no error) if none is configured. A nil replica selects the verifier's
// single-node mode; the caller reports which mode ran rather than pretending the
// stronger guarantee held.
func (r *runner) connectReplica(ctx context.Context, app string) (*pgwire.Conn, error) {
	rdb, ok := config.EnvReplica()
	if !ok {
		return nil, nil
	}
	cfg, err := rdb.PgwireConfig(app, config.DefaultTimeouts)
	if err != nil {
		return nil, err
	}
	return pgwire.Connect(ctx, cfg)
}

// dialWorkload returns a dialer for the workload harness. Workload connections do
// NOT set a lock_timeout: a production writer does not give up its write because a
// migration is holding a lock, it waits — and measuring that wait is the point.
func (r *runner) dialWorkload(app string) func(context.Context) (*pgwire.Conn, error) {
	return func(ctx context.Context) (*pgwire.Conn, error) {
		db := config.Env("PGSHIFT_")
		t := config.DefaultTimeouts
		t.Lock = 0 // wait for locks like a real writer
		cfg, err := db.PgwireConfig(app, t)
		if err != nil {
			return nil, err
		}
		return pgwire.Connect(ctx, cfg)
	}
}

func (r *runner) newWorkload(table string, maxKey int64) (*workload.Harness, error) {
	return workload.New(workload.Config{
		Workers:     r.workers,
		TargetRPS:   r.rps,
		UpdateShare: 0.6,
		SelectShare: 0.2,
		Schema:      schema,
		Table:       table,
		KeyColumn:   keyCol,
		ValueColumn: valCol,
		MaxKey:      maxKey,
		Seed:        0x5c8e_1234,
	}, r.dialWorkload("shiftbench-load"), nil)
}

// startWorkload seeds the table, starts the harness, and returns a stop function.
func (r *runner) startWorkload(ctx context.Context, table string) (*workload.Harness, func(), error) {
	setup, err := r.connect(ctx, "shiftbench-setup")
	if err != nil {
		return nil, nil, err
	}
	defer setup.Close()

	if err := workload.SeedTable(ctx, setup, schema, table, r.rows); err != nil {
		return nil, nil, err
	}
	maxKey, err := workload.MaxKey(ctx, setup, schema, table, keyCol)
	if err != nil {
		return nil, nil, err
	}
	h, err := r.newWorkload(table, maxKey)
	if err != nil {
		return nil, nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	var runErr error
	go func() {
		defer wg.Done()
		runErr = h.Run(runCtx)
	}()
	// Let the workload reach steady state before measuring: the first fraction of
	// a second is connection establishment and cold caches, which is warm-up, not
	// the migration.
	if err := sleep(ctx, 800*time.Millisecond); err != nil {
		cancel()
		wg.Wait()
		return nil, nil, err
	}
	stop := func() {
		h.Stop()
		cancel()
		wg.Wait()
		_ = runErr
	}
	return h, stop, nil
}

func environment(ctx context.Context) Environment {
	e := Environment{
		GoVersion: goVersion(),
		Platform:  platform(),
	}
	c, err := (&runner{}).connect(ctx, "shiftbench-env")
	if err == nil {
		defer c.Close()
		e.ServerVersion = c.Param("server_version")
		probe := migrate.NewLagProbe(c, false)
		if st, err := probe.Status(ctx); err == nil {
			e.Standbys = st.Standbys
			e.ReplicationState = st.State
		}
	}
	return e
}

// Environment is committed alongside every run so a reader knows what produced
// the numbers.
type Environment struct {
	GoVersion        string `json:"go_version"`
	Platform         string `json:"platform"`
	ServerVersion    string `json:"server_version"`
	Standbys         int    `json:"standbys"`
	ReplicationState string `json:"replication_state"`
}

func writeJSON(path string, v any) {
	f, err := os.Create(path)
	if err != nil {
		fatal(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		fatal(err)
	}
	fmt.Printf("wrote %s\n", path)
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "shiftbench: %v\n", err)
	os.Exit(1)
}
