package pgwire

import (
	"errors"
	"strings"
	"testing"
)

func TestQuoteIdentDoublesQuotes(t *testing.T) {
	// The only escape identifier syntax has. A name containing a quote that is not
	// doubled closes the identifier early and turns the rest into SQL.
	cases := map[string]string{
		"users":      `"users"`,
		"user\"; --": `"user""; --"`,
		"CamelCase":  `"CamelCase"`,
		`a"b"c`:      `"a""b""c"`,
	}
	for in, want := range cases {
		if got := QuoteIdent(in); got != want {
			t.Errorf("QuoteIdent(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestValidateIdentRejectsTruncationLength(t *testing.T) {
	// 64 bytes exceeds NAMEDATALEN-1; Postgres would silently truncate to a
	// different name, so the tool's later DROP of the intended name would miss.
	long := strings.Repeat("a", 64)
	if err := ValidateIdent("column", long); err == nil || !errors.Is(err, ErrInvalidIdent) {
		t.Errorf("a 64-byte identifier must be rejected, got %v", err)
	}
	if err := ValidateIdent("column", strings.Repeat("a", 63)); err != nil {
		t.Errorf("a 63-byte identifier is legal, got %v", err)
	}
}

func TestValidateIdentRejectsInvisibleWhitespace(t *testing.T) {
	// "users " and "users" are different columns; the trailing space is invisible
	// in a config diff, which is exactly what makes it dangerous.
	for _, bad := range []string{"users ", " users", "a\tb ", "line\nbreak"} {
		if err := ValidateIdent("column", bad); err == nil {
			t.Errorf("ValidateIdent should reject %q", bad)
		}
	}
}

func TestValidateIdentRejectsDotAndNul(t *testing.T) {
	if err := ValidateIdent("column", "schema.table"); err == nil {
		t.Error("a dotted name must be rejected (qualification uses separate fields)")
	}
	if err := ValidateIdent("column", "a\x00b"); err == nil {
		t.Error("a NUL byte must be rejected (it terminates the wire cstring)")
	}
}

func TestQuoteLiteralForcesEPrefixOnBackslash(t *testing.T) {
	// Without the E prefix, a backslash's meaning depends on
	// standard_conforming_strings — a server GUC. The tool must not emit DDL whose
	// semantics change with a setting.
	if got := QuoteLiteral(`a\b`); !strings.HasPrefix(got, "E'") {
		t.Errorf("QuoteLiteral(%q) = %q, want an E'' literal", `a\b`, got)
	}
	if got := QuoteLiteral("o'brien"); got != "'o''brien'" {
		t.Errorf("QuoteLiteral doubled quote wrong: %q", got)
	}
}

func TestQuoteQualified(t *testing.T) {
	if got := QuoteQualified("", "t"); got != `"t"` {
		t.Errorf("empty schema: got %q", got)
	}
	if got := QuoteQualified("s", "t"); got != `"s"."t"` {
		t.Errorf("schema.table: got %q", got)
	}
}
