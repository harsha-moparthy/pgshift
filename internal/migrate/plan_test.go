package migrate

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func validPlan() Plan {
	p := DefaultPlan()
	p.Name = "m"
	p.Table = "ledger"
	p.Column = "amount"
	p.NewType = "bigint"
	p.PrimaryKey = "id"
	return p
}

func TestValidateAllowedTypes(t *testing.T) {
	ok := []string{"bigint", "integer", "numeric(20,4)", "varchar(255)", "timestamptz", "double precision"}
	for _, ty := range ok {
		p := validPlan()
		p.NewType = ty
		if err := p.Validate(); err != nil {
			t.Errorf("type %q should be allowed: %v", ty, err)
		}
	}
	// A type name cannot be quoted, so anything off the allowlist is a DDL
	// injection surface and must be refused.
	bad := []string{"bigint; DROP TABLE users", "int4range", "numeric(20,4); --", "mytype"}
	for _, ty := range bad {
		p := validPlan()
		p.NewType = ty
		if err := p.Validate(); err == nil {
			t.Errorf("type %q must be rejected (not on the allowlist)", ty)
		}
	}
}

func TestValidateRejectsColumnEqualToKey(t *testing.T) {
	// Migrating the chunk key's own type would change the chunk boundaries
	// mid-backfill.
	p := validPlan()
	p.Column = "id"
	if err := p.Validate(); err == nil || !strings.Contains(err.Error(), "chunk") {
		t.Errorf("column == primary_key must be rejected, got %v", err)
	}
}

func TestValidateRejectsUnboundedLockTimeout(t *testing.T) {
	p := validPlan()
	p.Cutover.LockTimeoutMS = 0
	if err := p.Validate(); err == nil {
		t.Error("a zero cutover lock_timeout must be rejected — it means an unbounded lock wait")
	}
	p.Cutover.LockTimeoutMS = 60_000
	if err := p.Validate(); err == nil {
		t.Error("a 60s cutover lock_timeout must be rejected — writers would queue that long")
	}
}

func TestValidateRejectsRecheckWithoutRounds(t *testing.T) {
	// max_recheck_rounds 0 with single_pass off means changed rows are never
	// re-checked, silently.
	p := validPlan()
	p.Verify.SinglePass = false
	p.Verify.MaxRecheckRounds = 0
	if err := p.Validate(); err == nil {
		t.Error("recheck rounds 0 without single_pass must be rejected")
	}
}

func TestValidateCastPlaceholderCount(t *testing.T) {
	p := validPlan()
	p.Cast = "(%s)::bigint * %s" // two placeholders
	if err := p.Validate(); err == nil {
		t.Error("a cast with two placeholders must be rejected")
	}
	p.Cast = "floor(x)::bigint" // zero placeholders
	if err := p.Validate(); err == nil {
		t.Error("a cast with no placeholder must be rejected")
	}
	p.Cast = "(%s)::bigint"
	if err := p.Validate(); err != nil {
		t.Errorf("a cast with one placeholder is valid: %v", err)
	}
}

func TestShadowAndOldColumnNamesTruncate(t *testing.T) {
	// A shadow/old name must fit 63 bytes with its prefix/suffix, or Postgres
	// truncates it to a name the tool would then fail to find.
	p := validPlan()
	p.Column = strings.Repeat("c", 60)
	if len(p.ShadowColumnName()) > 63 {
		t.Errorf("shadow name %d bytes, must be <= 63", len(p.ShadowColumnName()))
	}
	if len(p.OldColumnName()) > 63 {
		t.Errorf("old name %d bytes, must be <= 63", len(p.OldColumnName()))
	}
}

func TestPhaseOrdinalTotalOrder(t *testing.T) {
	phases := AllPhases()
	for i := 1; i < len(phases); i++ {
		if phases[i].Ordinal() <= phases[i-1].Ordinal() {
			t.Errorf("phase order broken at %s -> %s", phases[i-1], phases[i])
		}
	}
	if Phase("bogus").Valid() {
		t.Error("an unknown phase must not be Valid — defaulting it would re-run expand on a live table")
	}
}

func TestLoadPlanStripsCommentKeysButKeepsUnknownFieldCheck(t *testing.T) {
	dir := t.TempDir()
	// A plan with // comments (which must be stripped) and a real typo (which must
	// be rejected — a misspelled key is a silent behaviour change).
	good := filepath.Join(dir, "good.json")
	os.WriteFile(good, []byte(`{
		"//note": "a comment",
		"name": "m", "table": "t", "column": "amount", "new_type": "bigint", "primary_key": "id",
		"backfill": {"//c": "x", "chunk_size": 1000, "sleep_ms": 5, "max_sleep_ms": 100,
			"target_lag_ms": 0, "target_latency_ms": 0, "max_retries": 3},
		"verify": {"chunk_size": 100, "sleep_ms": 0, "max_recheck_rounds": 4},
		"cutover": {"lock_timeout_ms": 200, "max_attempts": 5, "retry_sleep_ms": 100}
	}`), 0o644)
	if _, err := LoadPlan(good); err != nil {
		t.Errorf("plan with // comments should load: %v", err)
	}

	bad := filepath.Join(dir, "bad.json")
	os.WriteFile(bad, []byte(`{
		"name": "m", "table": "t", "column": "amount", "new_type": "bigint", "primary_key": "id",
		"chunk_sze": 1000
	}`), 0o644)
	if _, err := LoadPlan(bad); err == nil {
		t.Error("a misspelled key (chunk_sze) must be an error — silent defaulting is dangerous for DDL")
	}
}

func TestCastExprDefault(t *testing.T) {
	p := validPlan()
	if got := p.CastExpr("t.amount"); got != "(t.amount)::bigint" {
		t.Errorf("default cast: %q", got)
	}
	p.Cast = "(%s)::text::bigint"
	if got := p.CastExpr("t.amount"); got != "(t.amount)::text::bigint" {
		t.Errorf("custom cast: %q", got)
	}
}
