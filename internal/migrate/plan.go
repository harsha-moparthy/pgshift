package migrate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// Phase is a point in the expand–backfill–verify–cutover–contract cycle.
//
// The phases are ordered and the order is enforced, because the safety property
// each one establishes is a precondition for the next. Backfilling before the
// dual-write trigger exists produces a shadow column that is stale for every row
// written during the backfill, and no amount of later verification finds those
// rows — the verifier would compare a stale shadow against a source that has
// since changed and see them agree at the moment it looked.
type Phase string

const (
	// PhaseNone: nothing has been done. Rolling back is a no-op.
	PhaseNone Phase = "none"
	// PhaseExpanded: the shadow column exists and the dual-write trigger is
	// installed. Every write from now on lands in both columns. Reversible by
	// dropping both, with no data consequence.
	PhaseExpanded Phase = "expanded"
	// PhaseBackfilled: every row that existed at expand time has been copied.
	// Rows written after expand were already correct via the trigger.
	PhaseBackfilled Phase = "backfilled"
	// PhaseVerified: source and shadow were proven equal for every row, with
	// re-checks resolving rows that changed mid-verification.
	PhaseVerified Phase = "verified"
	// PhaseCutOver: the columns have swapped names. The application now reads
	// the new type. The old column still exists and still receives writes via
	// the reverse trigger, so rollback is a rename back — this is the phase
	// where "instant rollback until cutover" stops being free and becomes
	// "instant rollback because we kept writing to the old column".
	PhaseCutOver Phase = "cutover"
	// PhaseContracted: the old column and the triggers are gone. This is the one
	// irreversible step, and the tool requires an explicit confirmation for it.
	PhaseContracted Phase = "contracted"
)

// Ordinal gives the phases a total order for progress comparisons.
func (p Phase) Ordinal() int {
	switch p {
	case PhaseNone:
		return 0
	case PhaseExpanded:
		return 1
	case PhaseBackfilled:
		return 2
	case PhaseVerified:
		return 3
	case PhaseCutOver:
		return 4
	case PhaseContracted:
		return 5
	}
	return -1
}

// Valid reports whether p is a known phase. Used when loading persisted state:
// an unrecognised phase must be an error rather than defaulting to PhaseNone,
// since defaulting would make a tool from an older version re-run expand against
// a table that is already cut over.
func (p Phase) Valid() bool { return p.Ordinal() >= 0 }

// AllPhases in order.
func AllPhases() []Phase {
	return []Phase{PhaseNone, PhaseExpanded, PhaseBackfilled, PhaseVerified, PhaseCutOver, PhaseContracted}
}

// Plan is a single-column type migration: change table.Column from its current
// type to NewType without blocking writes.
//
// Scope is deliberately one column. The expand-and-contract dance generalises to
// whole-table copies, but the interesting engineering — dual-write correctness,
// verification under concurrent mutation, the cutover lock window — is identical
// and is easier to hold to an exact standard on one column. A multi-column
// version is listed as a limitation rather than half-built.
type Plan struct {
	// Name identifies this migration in the state table. Two migrations with the
	// same name against the same table are the same migration resumed.
	Name string `json:"name"`

	Schema string `json:"schema"`
	Table  string `json:"table"`
	Column string `json:"column"`

	// NewType is the target SQL type, e.g. "bigint". Emitted into DDL verbatim,
	// which is why [Plan.Validate] restricts it to a vetted set rather than
	// quoting it — a type name is not an identifier and cannot be quoted, so the
	// only safe handling is an allowlist.
	NewType string `json:"new_type"`

	// ShadowColumn is the temporary column name. Defaults to
	// pgshift_<column>_new.
	ShadowColumn string `json:"shadow_column,omitempty"`

	// PrimaryKey is the column used to order and chunk the backfill. It must be
	// unique and NOT NULL; the tool verifies both against the catalog rather
	// than trusting the config, because a non-unique chunk key silently skips
	// rows (a chunk boundary lands inside a run of duplicates).
	PrimaryKey string `json:"primary_key"`

	// Cast is the expression used to convert the old value to the new type,
	// with %s substituted for the source column reference. Defaults to a plain
	// cast. A lossy conversion is the caller's business to get right, and the
	// verify phase is what catches it if they did not.
	Cast string `json:"cast,omitempty"`

	// Backfill tuning.
	Backfill BackfillConfig `json:"backfill"`
	// Verify tuning.
	Verify VerifyConfig `json:"verify"`
	// Cutover tuning.
	Cutover CutoverConfig `json:"cutover"`
}

// BackfillConfig tunes the throttled batch loop.
type BackfillConfig struct {
	// ChunkSize is rows per UPDATE statement. The default is small on purpose:
	// a chunk is one transaction holding row locks, so its size is the length of
	// time a production writer touching those rows waits. 2,000 rows is roughly
	// a 10–30 ms transaction on ordinary hardware.
	ChunkSize int `json:"chunk_size"`

	// SleepMS is the floor pause between chunks, before adaptive throttling.
	SleepMS int `json:"sleep_ms"`

	// MaxSleepMS caps the adaptive backoff. A throttle with no ceiling can
	// converge on "never make progress" and report itself healthy the whole
	// time, which is a migration that runs forever without ever failing.
	MaxSleepMS int `json:"max_sleep_ms"`

	// TargetLagMS is the replication lag above which the backfill slows down.
	// Zero disables the lag signal (single-node deployments).
	//
	// Lag matters because a backfill is a WAL generator: rewriting every row of
	// a large table can outrun a standby's replay, and a standby that falls far
	// enough behind stops being a failover candidate. That turns a routine
	// migration into a window with no disaster recovery.
	TargetLagMS int `json:"target_lag_ms"`

	// TargetLatencyMS is the production write p99 above which the backfill slows
	// down. Zero disables the latency signal.
	TargetLatencyMS int `json:"target_latency_ms"`

	// MaxRetries per chunk on a retryable error (deadlock, lock timeout).
	MaxRetries int `json:"max_retries"`
}

// VerifyConfig tunes the chunked comparison.
type VerifyConfig struct {
	// ChunkSize is rows per comparison statement.
	ChunkSize int `json:"chunk_size"`
	// SleepMS between comparison chunks.
	SleepMS int `json:"sleep_ms"`
	// MaxRecheckRounds bounds the re-check-on-change loop. See
	// [Verifier.Verify]: rows that changed mid-comparison are re-compared, and
	// on a continuously-written table that set is never empty, so the loop needs
	// a bound and a defined outcome when it hits one.
	MaxRecheckRounds int `json:"max_recheck_rounds"`
	// SinglePass disables re-check-on-change. This exists to be the CONTROL ARM
	// of the verification experiment: it is the naive verifier that most tools
	// ship, and the fault-injection suite demonstrates it certifying diverged
	// data as equal. It must never be enabled for a real migration, and the
	// tool refuses to advance the phase to verified when it is set.
	SinglePass bool `json:"single_pass,omitempty"`
}

// CutoverConfig tunes the rename.
type CutoverConfig struct {
	// LockTimeoutMS bounds how long the cutover waits for its ACCESS EXCLUSIVE
	// lock. This is the single most important number in the config.
	//
	// The rename itself is O(catalog) — microseconds. What is dangerous is the
	// WAIT: a lock request queues, and once the migrator's ACCESS EXCLUSIVE
	// request is queued, every subsequent read and write on that table queues
	// behind it, even though the DDL has not started. So an unbounded wait
	// behind one long-running SELECT converts a microsecond rename into an
	// outage lasting as long as that SELECT. A short timeout means the cutover
	// gives up and retries instead, having blocked writers for at most this long.
	LockTimeoutMS int `json:"lock_timeout_ms"`
	// MaxAttempts for the cutover under lock contention.
	MaxAttempts int `json:"max_attempts"`
	// RetrySleepMS between cutover attempts.
	RetrySleepMS int `json:"retry_sleep_ms"`
}

// DefaultPlan returns a plan with the tuning defaults applied.
func DefaultPlan() Plan {
	return Plan{
		Backfill: BackfillConfig{
			ChunkSize:       2000,
			SleepMS:         10,
			MaxSleepMS:      2000,
			TargetLagMS:     1000,
			TargetLatencyMS: 0,
			MaxRetries:      5,
		},
		Verify: VerifyConfig{
			ChunkSize:        5000,
			SleepMS:          5,
			MaxRecheckRounds: 8,
		},
		Cutover: CutoverConfig{
			LockTimeoutMS: 200,
			MaxAttempts:   20,
			RetrySleepMS:  500,
		},
	}
}

// allowedTypes is the set of target types this tool will emit into DDL.
//
// An allowlist rather than escaping, because a type name is not an identifier:
// `bigint`, `numeric(20,4)` and `timestamptz` are all syntax, not names, so
// there is nothing to quote. Emitting an arbitrary string here would make the
// config a DDL injection point — and unlike a table name, a "type" is a
// plausible place for someone to paste something exotic.
//
// The list is short because the interesting migrations are numeric widenings and
// timestamp normalisations. Adding one is a deliberate act with a test, which is
// the correct cost for extending what this tool will execute.
var allowedTypes = map[string]bool{
	"smallint": true, "integer": true, "bigint": true,
	"real": true, "double precision": true,
	"text": true, "boolean": true, "uuid": true, "jsonb": true,
	"date": true, "timestamp": true, "timestamptz": true,
	"timestamp with time zone": true, "timestamp without time zone": true,
}

// allowedTypePrefixes covers the parameterised types, whose parameters are
// checked to be digits and commas only.
var allowedTypePrefixes = []string{"numeric", "decimal", "varchar", "character varying"}

func validateType(t string) error {
	norm := strings.ToLower(strings.TrimSpace(t))
	if allowedTypes[norm] {
		return nil
	}
	for _, p := range allowedTypePrefixes {
		if !strings.HasPrefix(norm, p) {
			continue
		}
		rest := strings.TrimSpace(norm[len(p):])
		if rest == "" {
			return nil
		}
		if !strings.HasPrefix(rest, "(") || !strings.HasSuffix(rest, ")") {
			break
		}
		inner := rest[1 : len(rest)-1]
		if inner == "" {
			break
		}
		for _, r := range inner {
			if (r < '0' || r > '9') && r != ',' && r != ' ' {
				return fmt.Errorf("pgshift: new_type %q has a non-numeric type parameter", t)
			}
		}
		return nil
	}
	return fmt.Errorf("pgshift: new_type %q is not in the allowlist; a type name cannot be quoted, so this "+
		"tool only emits vetted types (add it to allowedTypes with a test if you need it)", t)
}

// Validate checks a plan before anything touches the database.
//
// Everything checkable without a connection is checked here, and the errors name
// the JSON field. The ones that need the catalog — does the column exist, is the
// primary key actually unique — are in [Migrator.Preflight], because a config
// file cannot know them and guessing is what produces a migration that skips
// rows.
func (p *Plan) Validate() error {
	if strings.TrimSpace(p.Name) == "" {
		return fmt.Errorf("pgshift: name is required")
	}
	if len(p.Name) > 63 {
		return fmt.Errorf("pgshift: name is %d bytes; it is stored as an identifier-length key", len(p.Name))
	}
	for _, f := range []struct{ kind, val string }{
		{"table", p.Table},
		{"column", p.Column},
		{"primary_key", p.PrimaryKey},
	} {
		if err := pgwire.ValidateIdent(f.kind, f.val); err != nil {
			return err
		}
	}
	if p.Schema != "" {
		if err := pgwire.ValidateIdent("schema", p.Schema); err != nil {
			return err
		}
	}
	if err := pgwire.ValidateIdent("shadow_column", p.ShadowColumnName()); err != nil {
		return err
	}
	if err := validateType(p.NewType); err != nil {
		return err
	}
	if p.Column == p.ShadowColumnName() {
		return fmt.Errorf("pgshift: shadow_column %q equals column; the shadow must be a distinct column",
			p.Column)
	}
	if p.Column == p.PrimaryKey {
		return fmt.Errorf("pgshift: column %q is also primary_key; migrating the chunk key's own type "+
			"would change the chunk boundaries mid-backfill", p.Column)
	}
	// The cast template must consume the source reference exactly once. Zero
	// substitutions produces a cast that ignores the source and writes a
	// constant into every row — which the verifier would catch, but only after
	// rewriting the whole table.
	if p.Cast != "" && strings.Count(p.Cast, "%s") != 1 {
		return fmt.Errorf("pgshift: cast %q must contain exactly one %%s placeholder for the source column",
			p.Cast)
	}
	if p.Backfill.ChunkSize <= 0 {
		return fmt.Errorf("pgshift: backfill.chunk_size must be positive")
	}
	if p.Backfill.ChunkSize > 1_000_000 {
		return fmt.Errorf("pgshift: backfill.chunk_size %d is large enough that one chunk is a long "+
			"transaction holding row locks, which is the thing this tool exists to avoid", p.Backfill.ChunkSize)
	}
	if p.Verify.ChunkSize <= 0 {
		return fmt.Errorf("pgshift: verify.chunk_size must be positive")
	}
	if p.Verify.MaxRecheckRounds < 0 {
		return fmt.Errorf("pgshift: verify.max_recheck_rounds must not be negative")
	}
	if !p.Verify.SinglePass && p.Verify.MaxRecheckRounds == 0 {
		return fmt.Errorf("pgshift: verify.max_recheck_rounds is 0 with single_pass off, which means rows " +
			"changed during comparison would never be re-checked; set it or set single_pass explicitly")
	}
	if p.Backfill.MaxSleepMS > 0 && p.Backfill.SleepMS > p.Backfill.MaxSleepMS {
		return fmt.Errorf("pgshift: backfill.sleep_ms (%d) exceeds max_sleep_ms (%d)",
			p.Backfill.SleepMS, p.Backfill.MaxSleepMS)
	}
	if p.Cutover.LockTimeoutMS <= 0 {
		return fmt.Errorf("pgshift: cutover.lock_timeout_ms must be positive; an unbounded lock wait is " +
			"how a microsecond rename becomes an outage (every writer queues behind the waiting DDL)")
	}
	if p.Cutover.LockTimeoutMS > 30_000 {
		return fmt.Errorf("pgshift: cutover.lock_timeout_ms of %d ms means writers can queue behind the "+
			"cutover for that long; this tool caps it at 30s", p.Cutover.LockTimeoutMS)
	}
	if p.Cutover.MaxAttempts <= 0 {
		return fmt.Errorf("pgshift: cutover.max_attempts must be positive")
	}
	return nil
}

// ShadowColumnName returns the configured shadow column or the default.
func (p *Plan) ShadowColumnName() string {
	if p.ShadowColumn != "" {
		return p.ShadowColumn
	}
	// Truncated to fit 63 bytes with the prefix. Postgres would truncate it
	// itself, silently, to a name this tool would then fail to find.
	base := p.Column
	const prefix = "pgshift_"
	const suffix = "_new"
	maxBase := 63 - len(prefix) - len(suffix)
	if len(base) > maxBase {
		base = base[:maxBase]
	}
	return prefix + base + suffix
}

// OldColumnName is where the original column ends up after cutover.
func (p *Plan) OldColumnName() string {
	base := p.Column
	const prefix = "pgshift_"
	const suffix = "_old"
	maxBase := 63 - len(prefix) - len(suffix)
	if len(base) > maxBase {
		base = base[:maxBase]
	}
	return prefix + base + suffix
}

// TriggerName is the dual-write trigger's name.
func (p *Plan) TriggerName() string { return truncIdent("pgshift_dw_" + p.Name) }

// FunctionName is the dual-write trigger function's name.
func (p *Plan) FunctionName() string { return truncIdent("pgshift_dwf_" + p.Name) }

func truncIdent(s string) string {
	if len(s) <= 63 {
		return s
	}
	return s[:63]
}

// QualifiedTable renders the table reference.
func (p *Plan) QualifiedTable() string { return pgwire.QuoteQualified(p.Schema, p.Table) }

// CastExpr renders the conversion of src into the new type.
func (p *Plan) CastExpr(src string) string {
	if p.Cast != "" {
		return fmt.Sprintf(p.Cast, src)
	}
	return fmt.Sprintf("(%s)::%s", src, p.NewType)
}

// LoadPlan reads a plan from a JSON file, applying defaults for absent tuning.
//
// Defaults are applied by starting from DefaultPlan and unmarshalling over it, so
// an omitted tuning block keeps its default while a present one with a single
// field set keeps the defaults for the rest.
//
// DisallowUnknownFields is on, and it is the reason this function is not a
// two-liner. A misspelled key in a migration config is a silent behaviour change:
// the field keeps its default, the operator believes they set it, and the first
// evidence is a cutover that waited far longer than the lock_timeout they thought
// they configured. For a tool that runs DDL against production that has to be an
// error at load time.
//
// Keys beginning with "//" are stripped before decoding, so a plan can carry
// explanatory comments — JSON has none, and the alternative is either an
// undocumented config file or relaxing the unknown-field check that catches the
// typos. Only top-level and nested object keys are considered, and the prefix is
// required, so a real field can never be silently discarded by this.
func LoadPlan(path string) (Plan, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Plan{}, fmt.Errorf("pgshift: reading plan: %w", err)
	}
	cleaned, err := stripCommentKeys(b)
	if err != nil {
		return Plan{}, fmt.Errorf("pgshift: parsing plan %s: %w", path, err)
	}
	p := DefaultPlan()
	dec := json.NewDecoder(bytes.NewReader(cleaned))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return Plan{}, fmt.Errorf("pgshift: parsing plan %s: %w", path, err)
	}
	if err := p.Validate(); err != nil {
		return Plan{}, err
	}
	return p, nil
}

// stripCommentKeys removes object members whose key starts with "//", at every
// nesting level, and re-encodes.
//
// Implemented by round-tripping through map[string]any rather than by text
// manipulation: a regex over the raw bytes would match "//" inside a string
// VALUE (a URL in a note field, for instance) and corrupt the document. Decoding
// first means only real keys are considered.
func stripCommentKeys(b []byte) ([]byte, error) {
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, err
	}
	return json.Marshal(stripValue(v))
}

func stripValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			if strings.HasPrefix(k, "//") {
				continue
			}
			out[k] = stripValue(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = stripValue(val)
		}
		return out
	default:
		return v
	}
}

// State is the persisted progress of one migration.
type State struct {
	Name        string    `json:"name"`
	Phase       Phase     `json:"phase"`
	Schema      string    `json:"schema"`
	Table       string    `json:"table"`
	Column      string    `json:"column"`
	NewType     string    `json:"new_type"`
	Shadow      string    `json:"shadow_column"`
	UpdatedAt   time.Time `json:"updated_at"`
	BackfillKey string    `json:"backfill_cursor,omitempty"`
	Rows        int64     `json:"rows_backfilled"`
	Note        string    `json:"note,omitempty"`
}
