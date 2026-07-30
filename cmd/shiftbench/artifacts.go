package main

import (
	"context"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"github.com/harsha-moparthy/pgshift/internal/metrics"
	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/workload"
)

// ControlArtifact is the naive-migration baseline.
type ControlArtifact struct {
	Mode        string                          `json:"mode"`
	Rows        int                             `json:"rows"`
	Workers     int                             `json:"workers"`
	RPS         int                             `json:"rps"`
	AlterMS     int64                           `json:"alter_duration_ms"`
	StallMS     float64                         `json:"write_stall_ms"`
	Description string                          `json:"description"`
	Phases      map[string]workload.PhaseReport `json:"phases"`
	Overall     metrics.Summary                 `json:"overall"`
}

// TreatedArtifact is the full-cycle result.
type TreatedArtifact struct {
	Mode             string                          `json:"mode"`
	Rows             int                             `json:"rows"`
	Workers          int                             `json:"workers"`
	RPS              int                             `json:"rps"`
	CutoverStallMS   float64                         `json:"cutover_stall_ms"`
	CutoverLockMS    int64                           `json:"cutover_lock_hold_ms"`
	IndependentEqual bool                            `json:"independent_checksum_equal"`
	FinalColumnType  string                          `json:"final_column_type"`
	SourceTypeBefore string                          `json:"source_type_before"`
	Stats            migrate.Stats                   `json:"migration_stats"`
	Verify           migrate.VerifyResult            `json:"verify"`
	Phases           map[string]workload.PhaseReport `json:"phases"`
	Overall          metrics.Summary                 `json:"overall"`
}

// FaultsArtifact is the verification experiment.
type FaultsArtifact struct {
	Mode       string      `json:"mode"`
	Rows       int         `json:"rows"`
	Skipped    bool        `json:"skipped,omitempty"`
	SkipReason string      `json:"skip_reason,omitempty"`
	Cases      []FaultCase `json:"cases,omitempty"`
}

// FaultCase is one fault mode's outcome, from both verifiers and the independent
// judge.
type FaultCase struct {
	Fault                    string `json:"fault"`
	Description              string `json:"description"`
	RowsUpdatedAfterBackfill int64  `json:"rows_updated_after_backfill"`

	// The ground truth, computed by an intra-row checksum on the primary that
	// does not use either verifier.
	IndependentEqual bool `json:"independent_equal"`

	// The re-check verifier (the real one), run across induced replication lag.
	RecheckEqual      bool  `json:"recheck_equal"`
	RecheckMismatches int64 `json:"recheck_mismatches"`
	RecheckUnresolved int64 `json:"recheck_unresolved"`
	// RecheckTransient is how many lagging rows the xmin fence recognised as
	// version differences and resolved rather than reporting as mismatches — the
	// false positives a single-pass verifier would have raised.
	RecheckTransient int64 `json:"recheck_transient_diffs"`

	// The single-pass control verifier, on the same induced-lag condition.
	SinglePassEqual      bool  `json:"single_pass_equal"`
	SinglePassMismatches int64 `json:"single_pass_mismatches"`
}

// ThrottleArtifact is the replication-lag response.
type ThrottleArtifact struct {
	Mode       string        `json:"mode"`
	Rows       int           `json:"rows"`
	Standbys   int           `json:"standbys"`
	Skipped    bool          `json:"skipped"`
	SkipReason string        `json:"skip_reason,omitempty"`
	Arms       []ThrottleArm `json:"arms,omitempty"`
}

// ThrottleArm is one throttle configuration's measured behaviour.
type ThrottleArm struct {
	Name             string `json:"name"`
	TargetLagMS      int    `json:"target_lag_ms"`
	DurationMS       int64  `json:"duration_ms"`
	ThrottleSleeps   int64  `json:"throttle_sleeps"`
	ThrottleBackoffs int64  `json:"throttle_backoffs"`
	ThrottleMS       int64  `json:"throttle_total_ms"`
	MaxObservedLag   int64  `json:"max_observed_lag_ms"`
	Chunks           int64  `json:"chunks"`
	Rows             int64  `json:"rows"`
}

// RollbackArtifact is the per-phase rollback demonstration.
type RollbackArtifact struct {
	Mode   string          `json:"mode"`
	Drills []RollbackDrill `json:"drills"`
}

// RollbackDrill is one phase's rollback, judged from the catalog and the data.
type RollbackDrill struct {
	FromPhase                 string   `json:"from_phase"`
	Actions                   []string `json:"actions"`
	SchemaClean               bool     `json:"schema_clean"`
	SourceType                string   `json:"source_type_after"`
	DataPreserved             bool     `json:"data_preserved"`
	PostCutoverWritePreserved bool     `json:"post_cutover_write_preserved,omitempty"`
	Note                      string   `json:"note"`
}

func signalContext() (context.Context, func()) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func goVersion() string { return runtime.Version() }

func platform() string { return runtime.GOOS + "/" + runtime.GOARCH }
