// Command pgshift is the phase-gated schema migration CLI.
//
// Every phase is a separate subcommand rather than one "migrate" command running
// the cycle end to end. That is deliberate: the phases have different risk
// profiles and wildly different durations, and the decision to proceed from one
// to the next belongs to a person who has read the verification output. A single
// command that expanded, backfilled, verified and cut over in one invocation
// would make the cutover — the only phase with an application-visible lock —
// something that happens while nobody is watching.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/config"
	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

const usage = `pgshift — zero-downtime schema migration for PostgreSQL

Usage:
  pgshift <command> -plan <plan.json> [flags]

Commands:
  preflight   Check every assumption the plan makes against pg_catalog. No changes.
  expand      Add the shadow column and install the dual-write trigger.
  backfill    Copy pre-existing rows in throttled batches.
  verify      Prove source and shadow are equal — correct under concurrent writes.
  cutover     Swap the column names. Requires phase=verified.
  contract    Drop the old column and the triggers. Irreversible; needs -confirm.
  rollback    Return to the pre-migration schema from any phase before contract.
  status      Report the recorded phase and the phase observed in the catalog.
  example     Print an example plan file.

Flags:
  -plan       Path to the plan JSON (required except for 'example').
  -dry-run    Print the DDL a phase would run, without running it.
  -confirm    Required for irreversible or application-visible operations.
  -json       Emit machine-readable output.
  -fault      Install a deliberately broken dual-write trigger (testing only):
              skip_update | lossy | drop_high_keys

Connection (environment):
  PGSHIFT_HOST (127.0.0.1)  PGSHIFT_PORT (5432)  PGSHIFT_USER (pgshift)
  PGSHIFT_DATABASE (pgshift)  PGSHIFT_PASSWORD
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	switch cmd {
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	case "example":
		fmt.Print(examplePlan)
		return
	}

	fs := flag.NewFlagSet("pgshift "+cmd, flag.ExitOnError)
	planPath := fs.String("plan", "", "path to the plan JSON")
	dryRun := fs.Bool("dry-run", false, "print DDL without executing it")
	confirm := fs.Bool("confirm", false, "confirm an irreversible or application-visible operation")
	asJSON := fs.Bool("json", false, "emit machine-readable output")
	faultFlag := fs.String("fault", "", "install a deliberately broken dual-write trigger (testing only)")
	if err := fs.Parse(os.Args[2:]); err != nil {
		os.Exit(2)
	}

	if *planPath == "" {
		fatalf("-plan is required (run 'pgshift example' for a template)")
	}
	plan, err := migrate.LoadPlan(*planPath)
	if err != nil {
		fatalf("%v", err)
	}

	fault := migrate.TriggerFault(*faultFlag)
	if !fault.Valid() {
		fatalf("unknown -fault %q; valid values are skip_update, lossy, drop_high_keys", *faultFlag)
	}
	if fault != migrate.FaultNone {
		// Loud, on stderr, every time. A fault-injected trigger writes wrong data
		// to a real table, and the one thing that must never happen is someone
		// running it against production because the flag was left in a script.
		fmt.Fprintf(os.Stderr,
			"!! pgshift: -fault=%s installs a DELIBERATELY BROKEN dual-write trigger.\n"+
				"!! This exists to prove the verifier detects divergence. It WILL corrupt\n"+
				"!! the shadow column of %s.%s. Never run it against data you care about.\n",
			fault, schemaOr(plan.Schema), plan.Table)
	}

	// SIGINT/SIGTERM cancels the context, and the phases respond by stopping at a
	// chunk boundary. Not by abandoning the process: an interrupted backfill that
	// left a transaction open would hold row locks until the connection dropped,
	// and the operator pressing ^C is usually doing so because something is
	// already wrong.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db := config.Env("PGSHIFT_")
	pgcfg, err := db.PgwireConfig("pgshift-"+cmd, config.DefaultTimeouts)
	if err != nil {
		fatalf("%v", err)
	}
	conn, err := pgwire.Connect(ctx, pgcfg)
	if err != nil {
		fatalf("connecting to %s: %v", db, err)
	}
	defer conn.Close()

	// Server NOTICEs are surfaced, not swallowed. Postgres reports real facts at
	// NOTICE level — "trigger does not exist, skipping" among them — and a tool
	// that hides them loses the server's own account of what its DDL did.
	conn.SetNoticeHandler(func(e *pgwire.Error) {
		fmt.Fprintf(os.Stderr, "pg %s: %s\n", e.Severity, e.Message)
	})

	if err := migrate.EnsureState(ctx, conn); err != nil {
		fatalf("%v", err)
	}

	logf := func(format string, args ...any) {
		fmt.Fprintf(os.Stderr, "%s  %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, args...))
	}

	// The lag signal and the cross-node verifier are wired only when a standby is
	// actually present.
	//
	// Wiring the lag signal unconditionally would make every single-node run log a
	// probe failure per chunk and — because a failed probe is treated as pressure
	// — throttle the backfill to its maximum sleep for no reason. And the verifier
	// falls back to its intra-row mode without a replica, which is a different and
	// weaker guarantee, so the replica connection is opened only if one exists.
	opts := []migrate.Option{
		migrate.WithLogger(logf),
		migrate.WithDryRun(*dryRun),
		migrate.WithFault(fault),
	}
	probe := migrate.NewLagProbe(conn, false)
	if st, err := probe.Status(ctx); err == nil && st.Standbys > 0 {
		logf("replication: %d standby(s), state=%s sync=%s lag=%dms",
			st.Standbys, st.State, st.SyncState, st.ReplayLagMS)
		opts = append(opts, migrate.WithLagSignal(probe.Lag))

		// Open a read connection to the replica for cross-node verification, if
		// its connection details are configured. Its absence is reported, not
		// silently downgraded: an operator who has a replica but forgot to point
		// the tool at it should know the verify ran in the weaker mode.
		if rdb, ok := config.EnvReplica(); ok {
			rcfg, err := rdb.PgwireConfig("pgshift-"+cmd+"-replica", config.DefaultTimeouts)
			if err == nil {
				if rconn, err := pgwire.Connect(ctx, rcfg); err == nil {
					defer rconn.Close()
					opts = append(opts, migrate.WithReplica(rconn))
					logf("replication: verifier will compare primary source against replica shadow (%s)", rdb)
				} else {
					logf("replication: could not connect to the configured replica (%s): %v — verify will "+
						"run in single-node intra-row mode", rdb, err)
				}
			}
		} else {
			logf("replication: a standby is streaming but PGSHIFT_REPLICA_* is not set, so verify runs in " +
				"single-node intra-row mode (set PGSHIFT_REPLICA_HOST/PORT for cross-node verification)")
		}
	} else if plan.Backfill.TargetLagMS > 0 {
		logf("replication: no standby connected — the lag throttle is inactive for this run "+
			"(target_lag_ms=%d has no signal to read)", plan.Backfill.TargetLagMS)
	}
	m := migrate.New(conn, &plan, opts...)

	if err := run(ctx, cmd, m, &plan, *confirm, *asJSON); err != nil {
		fatalf("%v", err)
	}
}

func run(ctx context.Context, cmd string, m *migrate.Migrator, plan *migrate.Plan, confirm, asJSON bool) error {
	switch cmd {
	case "preflight":
		rep, err := m.Preflight(ctx)
		if err != nil {
			return err
		}
		if asJSON {
			return emit(rep)
		}
		fmt.Printf("preflight for %s (%s.%s.%s -> %s)\n", plan.Name,
			schemaOr(plan.Schema), plan.Table, plan.Column, plan.NewType)
		fmt.Printf("  server                %s\n", rep.ServerVersion)
		fmt.Printf("  source type           %s (not null: %v)\n", rep.SourceType, rep.SourceNotNull)
		fmt.Printf("  chunk key             %s (unique: %v, not null: %v)\n",
			plan.PrimaryKey, rep.KeyUnique, rep.KeyNotNull)
		fmt.Printf("  shadow column exists  %v\n", rep.ShadowExists)
		fmt.Printf("  dual-write installed  %v\n", rep.TriggerExists)
		fmt.Printf("  recorded phase        %s\n", rep.RecordedPhase)
		fmt.Printf("  estimated rows        %d (reltuples, not an exact count)\n", rep.EstimatedRows)
		fmt.Println("preflight passed: every assumption the plan makes holds in the catalog")
		return nil

	case "expand":
		if _, err := m.Preflight(ctx); err != nil {
			return err
		}
		return m.Expand(ctx)

	case "backfill":
		if _, err := m.Preflight(ctx); err != nil {
			return err
		}
		if err := m.Backfill(ctx); err != nil {
			return err
		}
		s := m.Stats()
		fmt.Printf("backfilled %d rows in %d chunks (%d retries, %d throttle sleeps totalling %dms, "+
			"max observed lag %dms)\n",
			s.RowsBackfilled, s.ChunksApplied, s.ChunkRetries, s.ThrottleSleeps, s.ThrottleMS, s.MaxObservedLag)
		return nil

	case "verify":
		res, err := m.VerifyAndAdvance(ctx)
		if asJSON {
			// The report is emitted before the error is returned, so a failed
			// verification still produces its evidence. A tool that printed
			// nothing on failure would leave an operator with an exit code and
			// no mismatch samples.
			if e := emit(res); e != nil {
				return e
			}
			return err
		}
		fmt.Printf("verify: %d rows compared in %d chunks\n", res.RowsCompared, res.Chunks)
		fmt.Printf("  changed under us      %d (re-checked rather than trusted)\n", res.TransientDiffs)
		fmt.Printf("  recheck rounds        %d\n", res.Rechecks)
		fmt.Printf("  confirmed mismatches  %d\n", res.Mismatches)
		fmt.Printf("  unresolved            %d\n", res.Unresolved)
		fmt.Printf("  equal                 %v\n", res.Equal)
		for _, s := range res.MismatchSamples {
			fmt.Printf("    key=%s shadow=%q want=%q (shadow null: %v, want null: %v)\n",
				s.Key, s.Shadow, s.Source, s.ShadowIsNull, s.SourceIsNull)
		}
		return err

	case "cutover":
		return m.Cutover(ctx)

	case "contract":
		return m.Contract(ctx, confirm)

	case "rollback":
		res, err := m.Rollback(ctx, confirm)
		if err != nil {
			return err
		}
		if asJSON {
			return emit(res)
		}
		fmt.Printf("rolled back %s -> %s\n", res.From, res.To)
		for _, a := range res.Actions {
			fmt.Printf("  - %s\n", a)
		}
		return nil

	case "status":
		st, err := m.Status(ctx)
		if err != nil {
			return err
		}
		if asJSON {
			return emit(st)
		}
		fmt.Printf("migration %s\n", st.Name)
		fmt.Printf("  recorded phase   %s\n", st.RecordedPhase)
		fmt.Printf("  observed phase   %s (inferred from pg_catalog)\n", st.ObservedPhase)
		if !st.Agrees {
			fmt.Printf("  ** DISAGREEMENT: the catalog is ahead of the state row, which means a process\n" +
				"     died between a schema change and its state save. The catalog is the truth.\n")
		}
		fmt.Printf("  source column    %s %s\n", plan.Column, st.SourceType)
		fmt.Printf("  shadow column    %v %s\n", st.ShadowExists, st.ShadowType)
		fmt.Printf("  old column       %v\n", st.OldExists)
		fmt.Printf("  forward trigger  %s\n", orNone(st.ForwardTrigger))
		fmt.Printf("  reverse trigger  %s\n", orNone(st.ReverseTrigger))
		fmt.Printf("  rows with NULL shadow  %d\n", st.NullShadowRows)
		if st.Note != "" {
			fmt.Printf("  note             %s\n", st.Note)
		}
		return nil

	default:
		return fmt.Errorf("unknown command %q (run 'pgshift help')", cmd)
	}
}

func emit(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

func schemaOr(s string) string {
	if s == "" {
		return "public"
	}
	return s
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "pgshift: "+format+"\n", args...)
	var pe *pgwire.Error
	for _, a := range args {
		if err, ok := a.(error); ok && errors.As(err, &pe) && pe.Hint != "" {
			fmt.Fprintf(os.Stderr, "  server hint: %s\n", pe.Hint)
		}
	}
	os.Exit(1)
}

const examplePlan = `{
  "name": "widen_amount_to_bigint",
  "schema": "public",
  "table": "ledger",
  "column": "amount",
  "new_type": "bigint",
  "primary_key": "id",

  "//backfill": "chunk_size is small because one chunk is one transaction holding row locks: its size is how long a production writer touching those rows waits. target_lag_ms throttles on replication lag, which a backfill generates WAL fast enough to outrun.",
  "backfill": {
    "chunk_size": 2000,
    "sleep_ms": 10,
    "max_sleep_ms": 2000,
    "target_lag_ms": 1000,
    "target_latency_ms": 25,
    "max_retries": 5
  },

  "//verify": "max_recheck_rounds bounds the re-check-on-change loop. On a continuously-written table some rows keep changing, so rows still unsettled at the bound are reported as unresolved rather than as equal.",
  "verify": {
    "chunk_size": 5000,
    "sleep_ms": 5,
    "max_recheck_rounds": 8
  },

  "//cutover": "lock_timeout_ms is the most important number here. The rename is microseconds; the LOCK WAIT is the risk, because once the DDL's ACCESS EXCLUSIVE request is queued every later query queues behind it. A short timeout means writers block for at most this long per attempt.",
  "cutover": {
    "lock_timeout_ms": 200,
    "max_attempts": 20,
    "retry_sleep_ms": 500
  }
}
`
