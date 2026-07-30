package pgwire

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"
)

// QueryParams runs sql with bound parameters via the extended query protocol.
//
// Every value that originates outside this tool's own validated identifiers goes
// through here. The reason is not style: a migrator interpolating a value into
// SQL is building a string from data it read out of the table it is migrating,
// and the classic form of that bug is a chunk boundary key containing a quote
// that turns a WHERE clause into a different WHERE clause — quietly backfilling
// the wrong range rather than failing.
//
// Parameters are sent as text with unspecified type OIDs (0), letting the server
// infer from context. That is the right default for a tool whose parameters are
// keys and counts: sending a guessed OID is how a bigint key gets bound as int4
// and fails at 2^31 on a table that has been fine for years.
func (c *Conn) QueryParams(ctx context.Context, sql string, args ...any) (Result, error) {
	if c.closed.Load() {
		return Result{}, errors.New("pgwire: connection closed")
	}
	encoded, err := encodeParams(args)
	if err != nil {
		return Result{}, err
	}

	c.wb.reset()
	// Unnamed statement and portal. Named prepared statements would need a cache
	// and invalidation on DDL — and this tool runs DDL, so its own ALTER would
	// invalidate its own cached plans mid-migration.
	off := c.wb.start('P')
	c.wb.cstring("") // unnamed statement
	c.wb.cstring(sql)
	c.wb.int16(0) // zero parameter type hints: let the server infer
	c.wb.finish(off)

	off = c.wb.start('B')
	c.wb.cstring("") // unnamed portal
	c.wb.cstring("") // unnamed statement
	c.wb.int16(0)    // zero format codes => all parameters are text
	c.wb.int16(int16(len(encoded)))
	for _, p := range encoded {
		if p == nil {
			c.wb.int32(-1) // NULL
			continue
		}
		c.wb.int32(int32(len(p)))
		c.wb.raw(p)
	}
	c.wb.int16(0) // zero result format codes => all results are text
	c.wb.finish(off)

	off = c.wb.start('E')
	c.wb.cstring("") // unnamed portal
	c.wb.int32(0)    // no row limit
	c.wb.finish(off)

	// Close the portal explicitly, then Sync. Without the Close an unnamed
	// portal lives until the next Bind, which holds its snapshot — and a held
	// snapshot on the migrator's connection blocks vacuum from reclaiming the
	// dead tuples the backfill is producing, so the table bloats for reasons
	// that look unrelated to the migration.
	off = c.wb.start('C')
	c.wb.byte('P') // close a portal
	c.wb.cstring("")
	c.wb.finish(off)

	off = c.wb.start('S')
	c.wb.finish(off)

	if _, err := c.conn.Write(c.wb.b); err != nil {
		return Result{}, fmt.Errorf("pgwire: write extended query: %w", err)
	}
	return c.readUntilReady(ctx, true, sql)
}

// ExecParams is QueryParams for statements whose rows are not wanted.
func (c *Conn) ExecParams(ctx context.Context, sql string, args ...any) (Result, error) {
	return c.QueryParams(ctx, sql, args...)
}

// encodeParams renders arguments as protocol text values.
//
// The supported set is exactly what this tool binds: integers, strings, bools,
// byte slices, times and nil. An unsupported type is an error rather than a
// fmt.Sprint fallback, because %v on a struct produces a string the server will
// happily try to parse — turning a programming mistake into a silently wrong
// query instead of a compile-time-obvious failure.
func encodeParams(args []any) ([][]byte, error) {
	out := make([][]byte, len(args))
	for i, a := range args {
		switch v := a.(type) {
		case nil:
			out[i] = nil
		case int:
			out[i] = []byte(strconv.FormatInt(int64(v), 10))
		case int32:
			out[i] = []byte(strconv.FormatInt(int64(v), 10))
		case int64:
			out[i] = []byte(strconv.FormatInt(v, 10))
		case uint64:
			out[i] = []byte(strconv.FormatUint(v, 10))
		case float64:
			// -1 uses the shortest representation that round-trips exactly,
			// which is what keeps a bound float identical to the one read back.
			out[i] = []byte(strconv.FormatFloat(v, 'g', -1, 64))
		case bool:
			if v {
				out[i] = []byte("t")
			} else {
				out[i] = []byte("f")
			}
		case string:
			out[i] = []byte(v)
		case []byte:
			// bytea in hex format. The \x prefix is required; without it the
			// server applies the legacy escape format and any 0x5c byte in the
			// data is reinterpreted.
			out[i] = []byte(`\x` + hexEncode(v))
		case time.Time:
			// RFC 3339 with microseconds: Postgres timestamps have microsecond
			// resolution, so nanosecond precision would be silently rounded and
			// a verifier comparing what it wrote against what it read would
			// report a spurious mismatch.
			out[i] = []byte(v.UTC().Format("2006-01-02 15:04:05.999999-07"))
		default:
			return nil, fmt.Errorf("pgwire: parameter %d has unsupported type %T "+
				"(add an explicit case rather than relying on a string fallback)", i, a)
		}
	}
	return out, nil
}

const hexDigits = "0123456789abcdef"

func hexEncode(b []byte) string {
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexDigits[v>>4]
		out[i*2+1] = hexDigits[v&0x0f]
	}
	return string(out)
}

// CopyFrom streams rows into a table via COPY ... FROM STDIN.
//
// This is the backfill's fast path when a chunk is being written rather than
// computed in-place by the server. next is called until it returns nil, and each
// returned slice is one already-encoded COPY line including its trailing
// newline.
//
// Error handling here is the part that goes wrong in hand-rolled clients: when
// the server rejects a line mid-stream it sends ErrorResponse and stops reading,
// so a client that keeps writing blocks on a full socket buffer forever. This
// implementation checks for a pending backend message between chunks and, on
// error, sends CopyFail and drains to ReadyForQuery — so a rejected COPY leaves
// a usable connection instead of a hung one.
func (c *Conn) CopyFrom(ctx context.Context, sql string, next func() ([]byte, error)) (Result, error) {
	if c.closed.Load() {
		return Result{}, errors.New("pgwire: connection closed")
	}
	c.wb.reset()
	off := c.wb.start('Q')
	c.wb.cstring(sql)
	c.wb.finish(off)
	if _, err := c.conn.Write(c.wb.b); err != nil {
		return Result{}, fmt.Errorf("pgwire: write COPY statement: %w", err)
	}

	// Wait for CopyInResponse. Anything else means the statement was not a
	// COPY ... FROM STDIN, or it failed before starting.
	for {
		msg, err := c.read()
		if err != nil {
			return Result{}, err
		}
		switch msg.typ {
		case msgCopyInResponse:
			goto streaming
		case msgErrorResponse:
			pe := parseError(msg.body)
			pe.Query = sql
			_, _ = c.readUntilReady(ctx, false, sql)
			return Result{}, pe
		case msgNoticeResponse:
			c.notice(parseError(msg.body))
		case msgParameterStatus:
			if k, v, err := parseParameterStatus(msg.body); err == nil {
				c.params[k] = v
			}
		case msgReadyForQuery:
			if len(msg.body) > 0 {
				c.txStatus = msg.body[0]
			}
			return Result{}, fmt.Errorf("pgwire: %q did not start a COPY", truncate(sql, 80))
		default:
			return Result{}, fmt.Errorf("%w: unexpected message %q awaiting CopyInResponse", ErrProtocol, msg.typ)
		}
	}

streaming:
	var copyErr error
	for {
		if err := ctx.Err(); err != nil {
			copyErr = err
			break
		}
		line, err := next()
		if err != nil {
			copyErr = err
			break
		}
		if line == nil {
			break
		}
		c.wb.reset()
		off := c.wb.start('d')
		c.wb.raw(line)
		c.wb.finish(off)
		if _, err := c.conn.Write(c.wb.b); err != nil {
			// A write failure here is very often the server having already
			// rejected the stream and stopped reading. Recording it and falling
			// through to the drain gives the server's own ErrorResponse — which
			// names the offending column — precedence over "broken pipe".
			copyErr = fmt.Errorf("pgwire: write CopyData: %w", err)
			break
		}
	}

	if copyErr != nil {
		c.wb.reset()
		off := c.wb.start('f') // CopyFail
		c.wb.cstring(truncate(copyErr.Error(), 200))
		c.wb.finish(off)
		_, _ = c.conn.Write(c.wb.b)
		// Drain to ReadyForQuery so the connection stays usable, then prefer the
		// server's error if it produced one.
		if _, err := c.readUntilReady(ctx, false, sql); err != nil {
			return Result{}, err
		}
		return Result{}, copyErr
	}

	c.wb.reset()
	off = c.wb.start('c') // CopyDone
	c.wb.finish(off)
	if _, err := c.conn.Write(c.wb.b); err != nil {
		return Result{}, fmt.Errorf("pgwire: write CopyDone: %w", err)
	}
	return c.readUntilReady(ctx, false, sql)
}
