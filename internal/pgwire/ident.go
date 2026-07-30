package pgwire

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// QuoteIdent renders s as a quoted SQL identifier.
//
// A migration tool's injection surface is its identifiers, not its values.
// Parameters cover values, but no protocol lets you bind a table or column name —
// every DDL statement this tool builds concatenates identifiers into SQL text.
// Those names come from a config file, and a config file is a place a mistake
// gets made.
//
// Always quoting, rather than quoting only when necessary, is the safe direction:
// an unquoted identifier is case-folded to lower case by the parser, so a tool
// that omits quotes cannot address a column named "userID" at all, and one that
// adds them conditionally has two code paths where the rarely-taken one is
// wrong. Embedded quotes are doubled, which is the only escape the identifier
// syntax has.
func QuoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// QuoteQualified renders a possibly schema-qualified name.
//
// Splitting on the first dot is deliberate and is why [ValidateIdent] rejects
// dots inside a single part: a name like `public.my.table` is ambiguous, and
// guessing which dot is the separator produces DDL against a table that may
// exist. Anything more exotic than schema.table must be spelled out by the
// caller in two fields.
func QuoteQualified(schema, table string) string {
	if schema == "" {
		return QuoteIdent(table)
	}
	return QuoteIdent(schema) + "." + QuoteIdent(table)
}

// ErrInvalidIdent reports an identifier this tool refuses to use.
var ErrInvalidIdent = errors.New("pgshift: invalid identifier")

// ValidateIdent rejects identifiers this tool will not build DDL from.
//
// QuoteIdent alone is sufficient against injection — doubling quotes closes the
// syntax. This check exists for a different reason: to refuse names that are
// legal SQL but indicate a mistake, before that mistake becomes DDL against
// something real. It runs at config load time so the failure names the config
// field rather than surfacing as a syntax error mid-migration.
//
// Specifically refused:
//   - empty, or longer than 63 bytes. Postgres silently TRUNCATES identifiers at
//     NAMEDATALEN-1, so a 70-character shadow column name becomes a different,
//     shorter name — and the tool's later DROP of the name it intended would
//     target a column that does not exist while the real one survives.
//   - NUL bytes, which terminate the cstring the identifier is written into. The
//     server would receive a truncated statement that may still parse.
//   - a leading or trailing space, and any newline or carriage return. All are
//     legal inside quotes and all are invisible in a config diff, which is
//     exactly what makes `"users "` and `"users"` a dangerous pair.
//   - a dot, since qualification is expressed with separate schema and table
//     fields (see [QuoteQualified]).
//   - invalid UTF-8, which the server rejects on a UTF8 database anyway, but
//     later and with a less useful message.
func ValidateIdent(kind, s string) error {
	switch {
	case s == "":
		return fmt.Errorf("%w: %s is empty", ErrInvalidIdent, kind)
	case len(s) > 63:
		return fmt.Errorf("%w: %s is %d bytes; PostgreSQL truncates identifiers at 63 and would "+
			"silently use a different name", ErrInvalidIdent, kind, len(s))
	case strings.ContainsRune(s, 0):
		return fmt.Errorf("%w: %s contains a NUL byte", ErrInvalidIdent, kind)
	case !utf8.ValidString(s):
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalidIdent, kind)
	case strings.ContainsAny(s, "\n\r"):
		return fmt.Errorf("%w: %s contains a newline", ErrInvalidIdent, kind)
	case strings.Contains(s, "."):
		return fmt.Errorf("%w: %s contains a dot; use separate schema and table fields",
			ErrInvalidIdent, kind)
	case s != strings.TrimSpace(s):
		return fmt.Errorf("%w: %s has leading or trailing whitespace (%q), which is legal but "+
			"invisible in review", ErrInvalidIdent, kind, s)
	}
	return nil
}

// QuoteLiteral renders s as a SQL string literal.
//
// Used only where a value genuinely cannot be a parameter: inside a trigger
// function body, and inside the DDL text of a CHECK constraint. Both are SQL
// source compiled by the server, so there is no bind slot to put a parameter in.
//
// A backslash forces the E” prefix. Without it the meaning of a backslash
// depends on the standard_conforming_strings setting — on for two decades, but a
// tool that emits DDL whose semantics change with a server GUC is a tool that
// works until someone's legacy configuration is inherited.
func QuoteLiteral(s string) string {
	if strings.ContainsRune(s, 0) {
		// Unrepresentable: Postgres text cannot hold a NUL. Encoding it as \0
		// would produce a literal that silently differs from the input.
		panic("pgwire: QuoteLiteral: string contains a NUL byte")
	}
	escaped := strings.ReplaceAll(s, `'`, `''`)
	if strings.Contains(s, `\`) {
		return "E'" + strings.ReplaceAll(escaped, `\`, `\\`) + "'"
	}
	return "'" + escaped + "'"
}

// Tx runs fn inside a transaction, committing on success and rolling back on
// error or panic.
//
// The panic path is not defensive padding. An open transaction holds its locks
// and its snapshot until the connection is closed, so a panic that escaped
// without a ROLLBACK would leave a migrator holding an ACCESS EXCLUSIVE lock on
// a production table while the process unwinds — every writer blocked behind a
// transaction nobody is running. The panic is re-raised after the rollback.
func (c *Conn) Tx(ctx context.Context, fn func(*Conn) error) (err error) {
	if _, err := c.Exec(ctx, "BEGIN"); err != nil {
		return fmt.Errorf("pgwire: BEGIN: %w", err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		// A fresh context: the caller's may already be cancelled, and a rollback
		// that is skipped because of that is the exact case where the lock is
		// held longest. This uses the connection's own timeout rather than
		// context.Background() without one.
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if _, rbErr := c.Exec(rbCtx, "ROLLBACK"); rbErr != nil && err == nil {
			err = fmt.Errorf("pgwire: ROLLBACK after success path: %w", rbErr)
		}
		if p := recover(); p != nil {
			panic(p)
		}
	}()

	if err := fn(c); err != nil {
		return err
	}
	if _, err := c.Exec(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("pgwire: COMMIT: %w", err)
	}
	committed = true
	return nil
}

// ScanOne returns the single value of a single-row, single-column result.
//
// Both cardinalities are checked. A query written to return one row that returns
// two means the tool's assumption about uniqueness is wrong, and taking the first
// row would proceed on that broken assumption — which for a migrator means acting
// on one of several rows it did not know existed.
func (r Result) ScanOne() ([]byte, error) {
	if len(r.Rows) != 1 {
		return nil, fmt.Errorf("pgwire: expected exactly 1 row, got %d", len(r.Rows))
	}
	if len(r.Rows[0]) != 1 {
		return nil, fmt.Errorf("pgwire: expected exactly 1 column, got %d", len(r.Rows[0]))
	}
	return r.Rows[0][0], nil
}

// ScanOneString is ScanOne with NULL reported as a distinct flag rather than as
// the empty string, since for a checksum or an LSN the two mean different things.
func (r Result) ScanOneString() (string, bool, error) {
	v, err := r.ScanOne()
	if err != nil {
		return "", false, err
	}
	if v == nil {
		return "", false, nil
	}
	return string(v), true, nil
}

// ScanOneInt64 parses a single integer result.
func (r Result) ScanOneInt64() (int64, error) {
	s, ok, err := r.ScanOneString()
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, errors.New("pgwire: expected an integer, got NULL")
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("pgwire: parsing %q as int64: %w", s, err)
	}
	return n, nil
}

// ScanOneBool parses a single boolean result.
func (r Result) ScanOneBool() (bool, error) {
	s, ok, err := r.ScanOneString()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, errors.New("pgwire: expected a boolean, got NULL")
	}
	switch s {
	case "t", "true", "yes", "on", "1":
		return true, nil
	case "f", "false", "no", "off", "0":
		return false, nil
	}
	return false, fmt.Errorf("pgwire: %q is not a boolean", s)
}

// Col returns the index of the named column, or -1.
func (r Result) Col(name string) int {
	for i, c := range r.Columns {
		if c == name {
			return i
		}
	}
	return -1
}
