package pgwire

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const protocolVersion3 = 196608 // 3 << 16

// Config describes one connection. No DSN parsing: a migrator's connection
// details come from a config file this repo owns, and a URL parser would add a
// second place for a typo to become a connection to the wrong database.
type Config struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	// AppName lands in application_name, which is what makes this tool's own
	// sessions identifiable in pg_stat_activity during an incident. An operator
	// deciding whether to kill a long-running backfill needs to see which
	// backend is the migrator and which is the application.
	AppName string
	// SSLMode accepts only "disable" (or ""). See the package doc: an untested
	// TLS path that looks supported is worse than one that refuses clearly.
	SSLMode string
	// ConnectTimeout bounds dial + startup + auth as a whole.
	ConnectTimeout time.Duration
	// StatementTimeout, LockTimeout and IdleInTransactionTimeout are applied as
	// session GUCs immediately after startup, when non-zero.
	//
	// These are set per connection rather than globally, and never with
	// set_config(..., false), because a session GUC set inside a transaction
	// with is_local=false survives past that transaction — so a "temporary"
	// relaxation of lock_timeout for one DDL statement silently applies to
	// every later statement on the same connection.
	StatementTimeout         time.Duration
	LockTimeout              time.Duration
	IdleInTransactionTimeout time.Duration
}

func (c Config) addr() string { return net.JoinHostPort(c.Host, strconv.Itoa(c.Port)) }

// Conn is one PostgreSQL connection. Not safe for concurrent use except for
// [Conn.CancelRequest] and [Conn.PID].
type Conn struct {
	cfg  Config
	conn net.Conn
	br   *bufio.Reader
	wb   writeBuf
	// scratch backs the current message body. Reused across reads, which is why
	// readBuf copies anything it hands out.
	scratch []byte

	pid       int32
	secretKey int32

	params map[string]string

	// txStatus is the last ReadyForQuery indicator: 'I' idle, 'T' in a
	// transaction, 'E' in a failed transaction.
	txStatus byte

	// closed is atomic because CancelRequest may be called from another
	// goroutine while this connection is blocked in a read.
	closed atomic.Bool

	// notices receives NoticeResponse messages. Postgres reports genuinely
	// important things at NOTICE — a skipped index because it already exists,
	// the exact identity a CREATE INDEX CONCURRENTLY left invalid — and a client
	// that drops them loses the server's own account of what a DDL did.
	notices func(*Error)
}

// Connect dials, performs startup and authentication, and applies session GUCs.
func Connect(ctx context.Context, cfg Config) (*Conn, error) {
	if cfg.SSLMode != "" && cfg.SSLMode != "disable" {
		return nil, fmt.Errorf("pgwire: sslmode %q unsupported: this client speaks plaintext to loopback only "+
			"(see package doc — a TLS path that is not tested should not look available)", cfg.SSLMode)
	}
	if cfg.User == "" {
		return nil, errors.New("pgwire: config: User is required")
	}
	if cfg.Database == "" {
		return nil, errors.New("pgwire: config: Database is required")
	}
	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	d := net.Dialer{}
	nc, err := d.DialContext(dialCtx, "tcp", cfg.addr())
	if err != nil {
		return nil, fmt.Errorf("pgwire: dial %s: %w", cfg.addr(), err)
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		// Nagle off. A v3 exchange is many small request/response round trips,
		// and Nagle's 40 ms coalescing delay lands directly in the per-statement
		// latency this tool reports — it would show up as a phase cost that is
		// really a socket option.
		_ = tc.SetNoDelay(true)
		// Keepalive so a migration blocked on a dead peer eventually fails
		// rather than waiting out the default TCP timeout, which is minutes.
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(30 * time.Second)
	}

	c := &Conn{
		cfg:     cfg,
		conn:    nc,
		br:      bufio.NewReaderSize(nc, 32*1024),
		params:  make(map[string]string),
		scratch: make([]byte, 4096),
	}

	// The deadline covers startup and auth together: PBKDF2 plus four round
	// trips, all of which must fit inside ConnectTimeout or the caller's budget
	// is not being honoured.
	if dl, ok := dialCtx.Deadline(); ok {
		_ = nc.SetDeadline(dl)
	}
	if err := c.startup(); err != nil {
		nc.Close()
		return nil, err
	}
	// Clear the deadline: from here timeouts are per-operation, driven by the
	// caller's context, because a migration's backfill legitimately runs longer
	// than any connect timeout.
	_ = nc.SetDeadline(time.Time{})

	if err := c.applySessionSettings(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	return c, nil
}

// SetNoticeHandler installs a callback for NoticeResponse messages.
func (c *Conn) SetNoticeHandler(f func(*Error)) { c.notices = f }

// PID is the backend process id, needed for pg_stat_activity correlation and for
// [Conn.CancelRequest]. Safe to call from any goroutine.
func (c *Conn) PID() int32 { return c.pid }

// Param returns a server parameter reported at startup (server_version,
// integer_datetimes, and so on).
func (c *Conn) Param(k string) string { return c.params[k] }

// TxStatus returns the transaction status from the last ReadyForQuery.
func (c *Conn) TxStatus() byte { return c.txStatus }

func (c *Conn) startup() error {
	c.wb.reset()
	off := c.wb.start(0)
	c.wb.int32(protocolVersion3)
	c.wb.cstring("user")
	c.wb.cstring(c.cfg.User)
	c.wb.cstring("database")
	c.wb.cstring(c.cfg.Database)
	app := c.cfg.AppName
	if app == "" {
		app = "pgshift"
	}
	c.wb.cstring("application_name")
	c.wb.cstring(app)
	// The migrator reads text results and parses them itself, so it pins the
	// formats it depends on rather than inheriting the server's locale. A
	// DateStyle of DMY would silently reinterpret every timestamp this tool
	// compares during verification.
	c.wb.cstring("DateStyle")
	c.wb.cstring("ISO, MDY")
	c.wb.cstring("client_encoding")
	c.wb.cstring("UTF8")
	// extra_float_digits=3 makes float8 output round-trip exactly. A verifier
	// that compares float columns as text would otherwise report a mismatch
	// caused by the server truncating its own output.
	c.wb.cstring("extra_float_digits")
	c.wb.cstring("3")
	c.wb.cstring("") // terminator
	c.wb.finish(off)
	if _, err := c.conn.Write(c.wb.b); err != nil {
		return fmt.Errorf("pgwire: write startup: %w", err)
	}
	return c.authenticate()
}

func (c *Conn) authenticate() error {
	var scram *scramClient
	for {
		msg, err := c.read()
		if err != nil {
			return err
		}
		switch msg.typ {
		case msgAuthentication:
			r := newReadBuf(msg.body)
			code, ok := r.int32()
			if !ok {
				return fmt.Errorf("%w: truncated Authentication message", ErrProtocol)
			}
			switch code {
			case authOK:
				// Auth accepted. Keep reading until ReadyForQuery: BackendKeyData
				// and the ParameterStatus set still follow.
				continue
			case authSASL:
				mechs, err := readSASLMechanisms(r)
				if err != nil {
					return err
				}
				if !contains(mechs, scramSHA256) {
					return fmt.Errorf("pgwire: server offered SASL mechanisms %v, none of which is %s",
						mechs, scramSHA256)
				}
				// PostgreSQL also offers SCRAM-SHA-256-PLUS when it has TLS.
				// This client has no channel to bind, so it must choose the
				// non-PLUS variant — choosing PLUS and sending "n,," would be a
				// downgrade the server is entitled to reject.
				scram, err = newSCRAMClient(c.cfg.Password)
				if err != nil {
					return err
				}
				if err := c.sendSASLInitialResponse(scramSHA256, scram.first()); err != nil {
					return err
				}
			case authSASLContinue:
				if scram == nil {
					return fmt.Errorf("%w: SASLContinue before SASLInitialResponse", ErrProtocol)
				}
				serverFirst := string(msg.body[4:])
				final, err := scram.final(serverFirst)
				if err != nil {
					return err
				}
				if err := c.sendSASLResponse(final); err != nil {
					return err
				}
			case authSASLFinal:
				if scram == nil {
					return fmt.Errorf("%w: SASLFinal before SASLInitialResponse", ErrProtocol)
				}
				// Verified before AuthenticationOk is accepted. Deferring this
				// until after the connection is usable would make the check
				// decorative — by then DDL could already have been sent.
				if err := scram.verify(string(msg.body[4:])); err != nil {
					return err
				}
			case authCleartextPassword:
				return errors.New("pgwire: server requested cleartext password authentication; " +
					"refused (configure scram-sha-256 in pg_hba.conf)")
			case authMD5Password:
				return errors.New("pgwire: server requested md5 authentication; refused as a downgrade " +
					"(configure scram-sha-256 in pg_hba.conf)")
			case authGSS, authGSSContinue, authSSPI, authKerberosV5, authSCMCredential:
				return fmt.Errorf("pgwire: server requested authentication method %d, which this client "+
					"does not implement", code)
			default:
				return fmt.Errorf("pgwire: unknown authentication request %d", code)
			}
		case msgBackendKeyData:
			r := newReadBuf(msg.body)
			pid, ok1 := r.int32()
			key, ok2 := r.int32()
			if !ok1 || !ok2 {
				return fmt.Errorf("%w: truncated BackendKeyData", ErrProtocol)
			}
			c.pid, c.secretKey = pid, key
		case msgParameterStatus:
			k, v, err := parseParameterStatus(msg.body)
			if err != nil {
				return err
			}
			c.params[k] = v
		case msgReadyForQuery:
			if len(msg.body) > 0 {
				c.txStatus = msg.body[0]
			}
			if scram != nil && scram.serverSignature == nil {
				// Reachable only if a server sent AuthenticationOk without ever
				// completing the SASL exchange it started. Treating that as
				// success would mean an unauthenticated connection that looks
				// authenticated.
				return errors.New("pgwire: SASL exchange did not complete before ReadyForQuery")
			}
			return nil
		case msgErrorResponse:
			return parseError(msg.body)
		case msgNoticeResponse:
			c.notice(parseError(msg.body))
		case msgNegotiateProtocolV3:
			return errors.New("pgwire: server negotiated a different protocol version")
		default:
			return fmt.Errorf("%w: unexpected message %q during startup", ErrProtocol, msg.typ)
		}
	}
}

func readSASLMechanisms(r *readBuf) ([]string, error) {
	var mechs []string
	for {
		m, ok := r.cstring()
		if !ok {
			return nil, fmt.Errorf("%w: truncated SASL mechanism list", ErrProtocol)
		}
		if m == "" {
			return mechs, nil
		}
		mechs = append(mechs, m)
	}
}

func parseParameterStatus(body []byte) (string, string, error) {
	r := newReadBuf(body)
	k, ok1 := r.cstring()
	v, ok2 := r.cstring()
	if !ok1 || !ok2 {
		return "", "", fmt.Errorf("%w: truncated ParameterStatus", ErrProtocol)
	}
	return k, v, nil
}

func contains(ss []string, s string) bool {
	for _, v := range ss {
		if v == s {
			return true
		}
	}
	return false
}

func (c *Conn) sendSASLInitialResponse(mech, data string) error {
	c.wb.reset()
	off := c.wb.start('p')
	c.wb.cstring(mech)
	c.wb.int32(int32(len(data)))
	c.wb.raw([]byte(data))
	c.wb.finish(off)
	_, err := c.conn.Write(c.wb.b)
	return err
}

func (c *Conn) sendSASLResponse(data string) error {
	c.wb.reset()
	off := c.wb.start('p')
	c.wb.raw([]byte(data))
	c.wb.finish(off)
	_, err := c.conn.Write(c.wb.b)
	return err
}

// applySessionSettings pins the timeouts that make this tool safe to run against
// production.
//
// lock_timeout is the load-bearing one, and it is set at the session level so it
// cannot be forgotten at a call site. Without it, a DDL statement that cannot get
// its ACCESS EXCLUSIVE lock waits — and because lock requests queue, every
// subsequent read and write on that table queues behind the waiting DDL. That is
// the single most common way a "zero-downtime" migration takes an application
// down: not the DDL itself, but the queue that forms behind its lock wait.
func (c *Conn) applySessionSettings(ctx context.Context) error {
	type setting struct {
		name string
		d    time.Duration
	}
	for _, s := range []setting{
		{"statement_timeout", c.cfg.StatementTimeout},
		{"lock_timeout", c.cfg.LockTimeout},
		{"idle_in_transaction_session_timeout", c.cfg.IdleInTransactionTimeout},
	} {
		if s.d <= 0 {
			continue
		}
		// Rounding up: a sub-millisecond timeout truncates to 0, and 0 means
		// "no timeout" in Postgres. A lock_timeout the caller asked to be
		// 500µs silently becoming infinite is the exact inversion of intent
		// that this tool must never make.
		ms := (s.d + time.Millisecond - 1) / time.Millisecond
		stmt := fmt.Sprintf("SET %s = %d", s.name, ms)
		if _, err := c.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("pgwire: %s: %w", stmt, err)
		}
	}
	return nil
}

func (c *Conn) notice(e *Error) {
	if c.notices != nil {
		c.notices(e)
	}
}

func (c *Conn) read() (message, error) {
	msg, scratch, err := readMessage(c.br, c.scratch)
	c.scratch = scratch
	return msg, err
}

// Result is the outcome of one statement.
type Result struct {
	// Rows are the returned rows as raw column values. A nil element is SQL
	// NULL, which is distinct from an empty byte slice — collapsing the two
	// would make a NULL checksum compare equal to an empty one.
	Rows [][][]byte
	// Columns are the column names from RowDescription.
	Columns []string
	// Tag is the CommandComplete tag, e.g. "UPDATE 500".
	Tag string
	// RowsAffected is parsed from Tag. -1 when the tag carries no count, which
	// is not the same as 0: DDL reports no count at all, and reporting it as 0
	// would let a caller conclude an ALTER touched nothing.
	RowsAffected int64
}

// Exec runs a statement using the simple query protocol and discards rows.
func (c *Conn) Exec(ctx context.Context, sql string) (Result, error) {
	return c.simpleQuery(ctx, sql, false)
}

// Query runs a statement using the simple query protocol and returns its rows.
//
// The simple protocol is used for statements this tool builds from its own
// validated identifiers, never for anything containing caller data — see
// [Conn.QueryParams] for that. Simple query is required for DDL in any case,
// because ALTER TABLE cannot be parameterised.
func (c *Conn) Query(ctx context.Context, sql string) (Result, error) {
	return c.simpleQuery(ctx, sql, true)
}

func (c *Conn) simpleQuery(ctx context.Context, sql string, wantRows bool) (Result, error) {
	if c.closed.Load() {
		return Result{}, errors.New("pgwire: connection closed")
	}
	c.wb.reset()
	off := c.wb.start('Q')
	c.wb.cstring(sql)
	c.wb.finish(off)
	if _, err := c.conn.Write(c.wb.b); err != nil {
		return Result{}, fmt.Errorf("pgwire: write query: %w", err)
	}
	res, err := c.readUntilReady(ctx, wantRows, sql)
	if err != nil {
		return res, err
	}
	return res, nil
}

// readUntilReady drains messages to the next ReadyForQuery.
//
// Draining fully even on error is mandatory rather than tidy: v3 keeps the
// connection in a state where the server is still sending until it emits
// ReadyForQuery, so returning early on ErrorResponse leaves those bytes in the
// socket. The next statement then reads the previous statement's tail as its own
// response, and the connection returns wrong results without ever reporting an
// error.
func (c *Conn) readUntilReady(ctx context.Context, wantRows bool, sql string) (Result, error) {
	var (
		res      Result
		firstErr error
	)
	// A context cancellation between messages is turned into a cancel request on
	// a second connection; the current statement then fails with 57014 and the
	// stream stays in sync.
	ctxDone := ctx.Done()
	cancelSent := false

	for {
		if !cancelSent && ctxDone != nil {
			select {
			case <-ctxDone:
				cancelSent = true
				// Best effort by design: if the cancel does not land, the read
				// below still blocks until the statement finishes, which is
				// correct behaviour rather than a hang — the alternative
				// (abandoning the connection) leaks a running server-side query.
				_ = c.CancelRequest()
				_ = c.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
			default:
			}
		}
		msg, err := c.read()
		if err != nil {
			if firstErr != nil {
				return res, firstErr
			}
			return res, err
		}
		switch msg.typ {
		case msgRowDescription:
			cols, err := parseRowDescription(msg.body)
			if err != nil {
				return res, err
			}
			res.Columns = cols
		case msgDataRow:
			row, err := parseDataRow(msg.body)
			if err != nil {
				return res, err
			}
			if wantRows {
				res.Rows = append(res.Rows, row)
			}
		case msgCommandComplete:
			r := newReadBuf(msg.body)
			tag, ok := r.cstring()
			if !ok {
				return res, fmt.Errorf("%w: truncated CommandComplete", ErrProtocol)
			}
			res.Tag = tag
			res.RowsAffected = parseRowsAffected(tag)
		case msgEmptyQueryResponse:
			res.Tag = ""
			res.RowsAffected = -1
		case msgReadyForQuery:
			if len(msg.body) > 0 {
				c.txStatus = msg.body[0]
			}
			_ = c.conn.SetReadDeadline(time.Time{})
			if firstErr != nil {
				return res, firstErr
			}
			return res, nil
		case msgErrorResponse:
			pe := parseError(msg.body)
			pe.Query = sql
			// Keep the FIRST error. A failing statement inside an implicit
			// transaction is often followed by 25P02 for everything after it,
			// and reporting the last one would name the consequence instead of
			// the cause.
			if firstErr == nil {
				firstErr = pe
			}
		case msgNoticeResponse:
			c.notice(parseError(msg.body))
		case msgParameterStatus:
			if k, v, err := parseParameterStatus(msg.body); err == nil {
				c.params[k] = v
			}
		case msgNotification:
			// LISTEN/NOTIFY is not used by this tool; skipped rather than
			// treated as a protocol error, since the server may send it.
		case msgParseComplete, msgBindComplete, msgCloseComplete, msgNoData,
			msgParameterDesc, msgPortalSuspended:
			// Extended-protocol acknowledgements.
		case msgCopyInResponse, msgCopyOutResponse, msgCopyData, msgCopyDone:
			// Handled by CopyFrom; if one arrives here the caller issued a COPY
			// through the wrong entry point, which must not be silently ignored.
			return res, fmt.Errorf("%w: COPY message %q outside a COPY operation", ErrProtocol, msg.typ)
		default:
			return res, fmt.Errorf("%w: unexpected message %q", ErrProtocol, msg.typ)
		}
	}
}

func parseRowDescription(body []byte) ([]string, error) {
	r := newReadBuf(body)
	n, ok := r.int16()
	if !ok || n < 0 {
		return nil, fmt.Errorf("%w: truncated RowDescription", ErrProtocol)
	}
	cols := make([]string, 0, n)
	for i := int16(0); i < n; i++ {
		name, ok := r.cstring()
		if !ok {
			return nil, fmt.Errorf("%w: truncated RowDescription field", ErrProtocol)
		}
		// tableOID, columnAttrNum, typeOID, typeSize, typeModifier, format
		if r.remaining() < 18 {
			return nil, fmt.Errorf("%w: truncated RowDescription metadata", ErrProtocol)
		}
		r.pos += 18
		cols = append(cols, name)
	}
	return cols, nil
}

func parseDataRow(body []byte) ([][]byte, error) {
	r := newReadBuf(body)
	n, ok := r.int16()
	if !ok || n < 0 {
		return nil, fmt.Errorf("%w: truncated DataRow", ErrProtocol)
	}
	row := make([][]byte, 0, n)
	for i := int16(0); i < n; i++ {
		length, ok := r.int32()
		if !ok {
			return nil, fmt.Errorf("%w: truncated DataRow length", ErrProtocol)
		}
		if length == -1 {
			// SQL NULL, kept distinct from a zero-length value.
			row = append(row, nil)
			continue
		}
		v, ok := r.bytes(int(length))
		if !ok {
			return nil, fmt.Errorf("%w: DataRow field claims %d bytes, %d remain",
				ErrProtocol, length, r.remaining())
		}
		row = append(row, v)
	}
	return row, nil
}

// parseRowsAffected extracts the count from a CommandComplete tag.
//
// Returns -1 when there is no count. INSERT is the special case: its tag is
// "INSERT <oid> <rows>", so the count is the last field, not the second.
func parseRowsAffected(tag string) int64 {
	if tag == "" {
		return -1
	}
	i := strings.LastIndexByte(tag, ' ')
	if i < 0 {
		return -1
	}
	n, err := strconv.ParseInt(tag[i+1:], 10, 64)
	if err != nil {
		return -1
	}
	return n
}

// Close terminates the connection politely, then closes the socket.
func (c *Conn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	// Terminate is best-effort. A server that has already gone away makes this
	// write fail, and that is not an error worth reporting from Close.
	c.wb.reset()
	off := c.wb.start('X')
	c.wb.finish(off)
	_ = c.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, _ = c.conn.Write(c.wb.b)
	return c.conn.Close()
}

// CancelRequest asks the server to cancel whatever this connection is currently
// running. Safe to call from another goroutine, which is the entire point.
//
// By protocol this opens a NEW connection carrying the backend pid and secret
// key, because the connection being cancelled is by definition busy. It is
// advisory: the server may have already finished. For a migrator this is what
// makes a DDL statement blocked behind an unexpected lock abortable without
// killing the process and leaving the migration state ambiguous.
func (c *Conn) CancelRequest() error {
	if c.pid == 0 {
		return errors.New("pgwire: no BackendKeyData; cannot cancel")
	}
	d := net.Dialer{Timeout: 5 * time.Second}
	nc, err := d.Dial("tcp", c.cfg.addr())
	if err != nil {
		return fmt.Errorf("pgwire: dial for cancel: %w", err)
	}
	defer nc.Close()

	var w writeBuf
	off := w.start(0)
	w.int32(80877102) // cancel request code: 1234 << 16 | 5678
	w.int32(c.pid)
	w.int32(c.secretKey)
	w.finish(off)
	_ = nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := nc.Write(w.b); err != nil {
		return fmt.Errorf("pgwire: write cancel: %w", err)
	}
	// The server closes without replying. Reading to EOF confirms it processed
	// the request rather than that the bytes merely left this process.
	_ = nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var buf [1]byte
	if _, err := nc.Read(buf[:]); err != nil && !errors.Is(err, io.EOF) {
		return nil // best effort; the cancel may still have landed
	}
	return nil
}
