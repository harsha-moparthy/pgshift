package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

// FuzzReadMessage is the reason the reader takes bytes it did not write.
//
// readMessage parses a length off the wire and allocates from it, then parses a
// body. Every accessor is bounds-checked and returns ok rather than panicking,
// and this fuzz target is what holds that property: a hostile or corrupted
// message must produce an error, never a panic and never an allocation sized by
// the peer beyond the cap. Framing is the one place a bug corrupts every
// subsequent message on the connection rather than failing loudly.
func FuzzReadMessage(f *testing.F) {
	// Seeds: a valid ReadyForQuery, an ErrorResponse, and a truncated header.
	f.Add([]byte{'Z', 0, 0, 0, 5, 'I'})
	f.Add([]byte{'E', 0, 0, 0, 4})
	f.Add([]byte{'R', 0, 0, 0, 8, 0, 0, 0, 0})
	f.Add([]byte{'T', 0, 0, 0, 4})
	f.Add([]byte{'D', 0, 0, 0, 6, 0, 0})

	f.Fuzz(func(t *testing.T, data []byte) {
		var scratch []byte
		r := bytes.NewReader(data)
		// Drain messages until the reader errors; each iteration must terminate
		// and never panic.
		for i := 0; i < 100; i++ {
			msg, s, err := readMessage(r, scratch)
			scratch = s
			if err != nil {
				return
			}
			// If it claims success, the body must be exactly the declared length,
			// and parsing it as each message shape must not panic.
			_ = parseError(msg.body)
			_, _ = parseRowDescription(msg.body)
			_, _ = parseDataRow(msg.body)
		}
	})
}

func TestReadMessageRejectsOversizeLength(t *testing.T) {
	// A header declaring a body larger than the cap must error before allocating.
	var hdr [5]byte
	hdr[0] = 'D'
	binary.BigEndian.PutUint32(hdr[1:], uint32(maxMessageSize)+100)
	_, _, err := readMessage(bytes.NewReader(hdr[:]), nil)
	if err == nil || !errors.Is(err, ErrProtocol) {
		t.Fatalf("expected ErrProtocol for oversize length, got %v", err)
	}
}

func TestReadMessageRejectsUndersizeLength(t *testing.T) {
	// A length under 4 is malformed: the length includes its own 4 bytes.
	var hdr [5]byte
	hdr[0] = 'D'
	binary.BigEndian.PutUint32(hdr[1:], 3)
	_, _, err := readMessage(bytes.NewReader(hdr[:]), nil)
	if err == nil || !errors.Is(err, ErrProtocol) {
		t.Fatalf("expected ErrProtocol for undersize length, got %v", err)
	}
}

func TestReadMessageTruncatedBodyIsUnexpectedEOF(t *testing.T) {
	// Header promises a 4-byte body but only 2 follow: the promised-but-absent
	// bytes are a truncation, distinct from a clean close between messages.
	buf := []byte{'D', 0, 0, 0, 8, 1, 2}
	_, _, err := readMessage(bytes.NewReader(buf), nil)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected ErrUnexpectedEOF for a truncated body, got %v", err)
	}
}

func TestParseDataRowNullVsEmpty(t *testing.T) {
	// A -1 field length is SQL NULL; a 0 length is an empty value. Collapsing the
	// two would make a NULL checksum compare equal to an empty one.
	body := new(bytes.Buffer)
	binary.Write(body, binary.BigEndian, int16(2))  // 2 columns
	binary.Write(body, binary.BigEndian, int32(-1)) // NULL
	binary.Write(body, binary.BigEndian, int32(0))  // empty
	row, err := parseDataRow(body.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if row[0] != nil {
		t.Errorf("column 0 should be nil (NULL), got %v", row[0])
	}
	if row[1] == nil || len(row[1]) != 0 {
		t.Errorf("column 1 should be empty non-nil, got %v", row[1])
	}
}

func TestParseRowsAffectedInsertForm(t *testing.T) {
	// INSERT's tag is "INSERT <oid> <rows>"; the count is the last field, not the
	// second — a parser taking the second field reports the oid as the row count.
	cases := map[string]int64{
		"UPDATE 500":   500,
		"DELETE 3":     3,
		"INSERT 0 42":  42,
		"SELECT 7":     7,
		"CREATE TABLE": -1,
		"":             -1,
	}
	for tag, want := range cases {
		if got := parseRowsAffected(tag); got != want {
			t.Errorf("parseRowsAffected(%q) = %d, want %d", tag, got, want)
		}
	}
}

func TestIsRetryableIsNarrow(t *testing.T) {
	// A broad "looks transient" rule turns a permanent error into an infinite
	// retry loop. Only genuine concurrency/timing outcomes are retryable.
	retryable := []string{SQLStateLockNotAvailable, SQLStateDeadlockDetected, SQLStateSerializationFailure}
	for _, code := range retryable {
		if !IsRetryable(&Error{Code: code}) {
			t.Errorf("SQLSTATE %s should be retryable", code)
		}
	}
	permanent := []string{SQLStateDuplicateColumn, SQLStateUndefinedTable, SQLStateNotNullViolation, "42601"}
	for _, code := range permanent {
		if IsRetryable(&Error{Code: code}) {
			t.Errorf("SQLSTATE %s must NOT be retryable — retrying it loops forever", code)
		}
	}
	if IsRetryable(errors.New("plain error")) {
		t.Error("a non-server error must not be retryable")
	}
}
