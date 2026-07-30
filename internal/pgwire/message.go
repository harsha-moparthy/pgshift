package pgwire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Backend message types (server -> client). Only the ones this client acts on
// are named; the rest are skipped by the reader, which is safe because every v3
// message is length-prefixed.
const (
	msgAuthentication      byte = 'R'
	msgBackendKeyData      byte = 'K'
	msgBindComplete        byte = '2'
	msgCloseComplete       byte = '3'
	msgCommandComplete     byte = 'C'
	msgCopyData            byte = 'd'
	msgCopyDone            byte = 'c'
	msgCopyInResponse      byte = 'G'
	msgCopyOutResponse     byte = 'H'
	msgDataRow             byte = 'D'
	msgEmptyQueryResponse  byte = 'I'
	msgErrorResponse       byte = 'E'
	msgNoData              byte = 'n'
	msgNoticeResponse      byte = 'N'
	msgNotification        byte = 'A'
	msgParameterDesc       byte = 't'
	msgParameterStatus     byte = 'S'
	msgParseComplete       byte = '1'
	msgPortalSuspended     byte = 's'
	msgReadyForQuery       byte = 'Z'
	msgRowDescription      byte = 'T'
	msgFunctionCallResp    byte = 'V'
	msgNegotiateProtocolV3 byte = 'v'
)

// Authentication sub-types, from the int32 that follows the 'R' header.
const (
	authOK                = 0
	authKerberosV5        = 2
	authCleartextPassword = 3
	authMD5Password       = 5
	authSCMCredential     = 6
	authGSS               = 7
	authGSSContinue       = 8
	authSSPI              = 9
	authSASL              = 10
	authSASLContinue      = 11
	authSASLFinal         = 12
)

// maxMessageSize caps a single backend message body.
//
// The wire format's length is a signed int32 the client must trust before it
// has read any of the body, so an allocation sized from it is an allocation
// sized by the peer. Without a cap, a corrupted or hostile length of 2 GB is a
// 2 GB make([]byte) — the process dies of OOM while the connection looks
// healthy. 64 MiB is far above any message this client provokes (the widest is
// a DataRow of a checksum aggregate) and far below a size that matters.
const maxMessageSize = 64 << 20

// ErrProtocol reports a malformed or unexpected message. It is deliberately
// distinct from a server-side [Error]: a protocol violation means this client
// and the server disagree about the byte stream and the connection must be
// discarded, whereas a server Error means the connection is fine and the
// statement was not.
var ErrProtocol = errors.New("pgwire: protocol violation")

// message is one backend message: its type byte and its body, excluding the
// 4-byte length prefix.
type message struct {
	typ  byte
	body []byte
}

// Error is a PostgreSQL ErrorResponse or NoticeResponse, decoded into the fields
// a migrator makes decisions on.
//
// Code (SQLSTATE) is the field that matters and the reason this type exists
// rather than a wrapped string. A migrator has to distinguish "the lock could
// not be acquired in time, retry is correct" (55P03 lock_not_available) from
// "this statement is wrong and retrying is a loop" (42701 duplicate_column) —
// and matching on message text to do that breaks on the server's locale and on
// every wording change between releases.
type Error struct {
	Severity string
	Code     string
	Message  string
	Detail   string
	Hint     string
	Schema   string
	Table    string
	Column   string
	Where    string
	// Query is the statement this client sent, attached locally rather than
	// taken from the wire. The server does not echo it, and an error with no
	// statement text is close to unusable in a migration log.
	Query string
}

func (e *Error) Error() string {
	s := fmt.Sprintf("pgwire: %s %s: %s", e.Severity, e.Code, e.Message)
	if e.Detail != "" {
		s += " (detail: " + e.Detail + ")"
	}
	if e.Hint != "" {
		s += " (hint: " + e.Hint + ")"
	}
	if e.Query != "" {
		s += " [statement: " + truncate(e.Query, 200) + "]"
	}
	return s
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// SQLSTATE codes this tool branches on. Named because the branch is a
// correctness decision, not a log line.
const (
	// SQLStateLockNotAvailable is what a statement that hit lock_timeout
	// returns. For a migrator this is the good failure: the DDL yielded rather
	// than queueing behind a long transaction and blocking every writer behind
	// itself. It is retryable by definition.
	SQLStateLockNotAvailable = "55P03"
	// SQLStateQueryCanceled is statement_timeout, or an explicit cancel.
	SQLStateQueryCanceled = "57014"
	// SQLStateDeadlockDetected: the backfill and a production writer chose
	// opposite lock orders. Retryable, and the retry usually succeeds.
	SQLStateDeadlockDetected = "40P01"
	// SQLStateSerializationFailure appears under REPEATABLE READ or higher.
	SQLStateSerializationFailure   = "40001"
	SQLStateDuplicateColumn        = "42701"
	SQLStateDuplicateTable         = "42P07"
	SQLStateDuplicateObject        = "42710"
	SQLStateUndefinedColumn        = "42703"
	SQLStateUndefinedTable         = "42P01"
	SQLStateUndefinedFunction      = "42883"
	SQLStateNumericValueOutOfRange = "22003"
	SQLStateNotNullViolation       = "23502"
	SQLStateUniqueViolation        = "23505"
	SQLStateAdminShutdown          = "57P01"
	SQLStateCannotConnectNow       = "57P03"
	SQLStateInvalidPassword        = "28P01"
	SQLStateInvalidAuthSpec        = "28000"
	SQLStateInsufficientPrivilege  = "42501"
	SQLStateReadOnlySQLTransaction = "25006"
	SQLStateObjectInUse            = "55006"
	SQLStateInFailedSQLTransaction = "25P02"
)

// IsRetryable reports whether err is a transient server-side condition where
// re-running the identical statement is the correct response.
//
// The set is deliberately narrow, and the narrowness is the point: a broad
// "looks transient" rule turns a permanent error into an infinite retry loop
// that logs the same failure forever while a migration appears to be running.
// Everything here is a concurrency or timing outcome that a later attempt can
// genuinely resolve.
func IsRetryable(err error) bool {
	var pe *Error
	if !errors.As(err, &pe) {
		return false
	}
	switch pe.Code {
	case SQLStateLockNotAvailable, SQLStateDeadlockDetected,
		SQLStateSerializationFailure, SQLStateObjectInUse:
		return true
	}
	return false
}

// SQLState returns err's SQLSTATE, or "" if err is not a server error.
func SQLState(err error) string {
	var pe *Error
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// HasSQLState reports whether err is a server error with the given SQLSTATE.
func HasSQLState(err error, code string) bool { return SQLState(err) == code }

// parseError decodes an ErrorResponse or NoticeResponse body: a sequence of
// (field type byte, NUL-terminated value) pairs ended by a zero byte.
func parseError(body []byte) *Error {
	e := &Error{}
	r := newReadBuf(body)
	for {
		f, ok := r.byte()
		if !ok || f == 0 {
			return e
		}
		v, ok := r.cstring()
		if !ok {
			return e
		}
		switch f {
		case 'S':
			e.Severity = v
		case 'C':
			e.Code = v
		case 'M':
			e.Message = v
		case 'D':
			e.Detail = v
		case 'H':
			e.Hint = v
		case 's':
			e.Schema = v
		case 't':
			e.Table = v
		case 'c':
			e.Column = v
		case 'W':
			e.Where = v
		}
	}
}

// readBuf is a bounds-checked cursor over a message body.
//
// Every accessor returns an ok flag rather than panicking, because the input is
// bytes from the network and a malformed message must produce an error rather
// than take the process down. The [Fuzz] target over ParseMessage exists to
// hold that property.
type readBuf struct {
	b   []byte
	pos int
}

func newReadBuf(b []byte) *readBuf { return &readBuf{b: b} }

func (r *readBuf) remaining() int { return len(r.b) - r.pos }

func (r *readBuf) byte() (byte, bool) {
	if r.remaining() < 1 {
		return 0, false
	}
	v := r.b[r.pos]
	r.pos++
	return v, true
}

func (r *readBuf) int16() (int16, bool) {
	if r.remaining() < 2 {
		return 0, false
	}
	v := int16(binary.BigEndian.Uint16(r.b[r.pos:]))
	r.pos += 2
	return v, true
}

func (r *readBuf) int32() (int32, bool) {
	if r.remaining() < 4 {
		return 0, false
	}
	v := int32(binary.BigEndian.Uint32(r.b[r.pos:]))
	r.pos += 4
	return v, true
}

// cstring reads a NUL-terminated string. A body that ends without its
// terminator is malformed, and returning false rather than the remainder is
// what stops a truncated ParameterStatus from being read as a valid value.
func (r *readBuf) cstring() (string, bool) {
	for i := r.pos; i < len(r.b); i++ {
		if r.b[i] == 0 {
			s := string(r.b[r.pos:i])
			r.pos = i + 1
			return s, true
		}
	}
	return "", false
}

// bytes reads exactly n bytes, copying them.
//
// The copy is not incidental. The reader reuses one scratch buffer across
// messages, so a returned sub-slice would be overwritten by the next message —
// a use-after-free in all but name, where a value read now silently changes
// later. Slice-aliasing bugs of this shape are the classic way a hand-rolled
// protocol client corrupts data that every unit test says is fine.
func (r *readBuf) bytes(n int) ([]byte, bool) {
	if n < 0 || r.remaining() < n {
		return nil, false
	}
	out := make([]byte, n)
	copy(out, r.b[r.pos:r.pos+n])
	r.pos += n
	return out, true
}

// writeBuf builds a frontend message.
type writeBuf struct {
	b []byte
}

// start begins a message with the given type byte, reserving 4 bytes for the
// length that finish backfills. A zero type byte means an untyped message
// (StartupMessage, CancelRequest, SSLRequest), which carries a length but no tag.
func (w *writeBuf) start(typ byte) int {
	if typ != 0 {
		w.b = append(w.b, typ)
	}
	off := len(w.b)
	w.b = append(w.b, 0, 0, 0, 0)
	return off
}

// finish writes the length prefix, which by protocol includes the 4 length
// bytes themselves but excludes the type byte.
func (w *writeBuf) finish(off int) {
	binary.BigEndian.PutUint32(w.b[off:], uint32(len(w.b)-off))
}

func (w *writeBuf) byte(v byte)   { w.b = append(w.b, v) }
func (w *writeBuf) raw(v []byte)  { w.b = append(w.b, v...) }
func (w *writeBuf) int16(v int16) { w.b = binary.BigEndian.AppendUint16(w.b, uint16(v)) }
func (w *writeBuf) int32(v int32) { w.b = binary.BigEndian.AppendUint32(w.b, uint32(v)) }
func (w *writeBuf) cstring(s string) {
	w.b = append(w.b, s...)
	w.b = append(w.b, 0)
}

func (w *writeBuf) reset() { w.b = w.b[:0] }

// readMessage reads one backend message into scratch, returning a message whose
// body aliases scratch. Callers must copy anything they retain past the next
// read — [readBuf.bytes] and [readBuf.cstring] both do.
func readMessage(r io.Reader, scratch []byte) (message, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return message{}, scratch, err
	}
	length := int32(binary.BigEndian.Uint32(hdr[1:]))
	// The length includes its own 4 bytes, so anything under 4 is malformed and
	// 4 exactly means an empty body. Checking the lower bound matters as much as
	// the upper one: length-4 on a length of 0 is a negative size.
	if length < 4 {
		return message{}, scratch, fmt.Errorf("%w: message %q declared length %d", ErrProtocol, hdr[0], length)
	}
	bodyLen := int(length) - 4
	if bodyLen > maxMessageSize {
		return message{}, scratch, fmt.Errorf("%w: message %q body %d bytes exceeds %d cap",
			ErrProtocol, hdr[0], bodyLen, maxMessageSize)
	}
	if cap(scratch) < bodyLen {
		scratch = make([]byte, bodyLen)
	}
	body := scratch[:bodyLen]
	if _, err := io.ReadFull(r, body); err != nil {
		// A truncated body is not a clean close even if the error says EOF: the
		// header promised more. Reporting it as ErrUnexpectedEOF is what lets a
		// caller tell "server closed between statements" from "server died
		// mid-message", which are different incidents.
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return message{}, scratch, err
	}
	return message{typ: hdr[0], body: body}, scratch, nil
}
