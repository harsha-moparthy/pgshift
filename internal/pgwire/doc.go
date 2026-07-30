// Package pgwire is a minimal PostgreSQL frontend/backend protocol v3 client.
//
// It implements the subset a schema migrator needs and nothing else: startup
// with SCRAM-SHA-256 authentication, the simple query protocol, the extended
// query protocol with parameter binding, COPY-in for bulk backfill, structured
// ErrorResponse carrying its SQLSTATE, and the out-of-band cancel request that
// makes a blocked DDL statement abortable from another connection.
//
// # Why not a driver
//
// The claims this tool makes are per-statement latency distributions attributed
// to migration phases. A driver owns the things that perturb exactly that
// measurement: connection pooling, prepared-statement caching, automatic
// re-preparation when DDL invalidates a plan, and its own retry policy. pgx
// re-preparing a statement whose plan this tool's own ALTER just invalidated
// would charge that round trip to the phase, and the number would be a
// measurement of the driver.
//
// # What is deliberately absent
//
//   - No connection pool. Each [Conn] is one TCP connection used by one
//     goroutine. A migrator's connections are long-lived and few, and pooling
//     would put a queue in front of the latency being measured.
//   - No TLS. This client connects to loopback in this repo's test cluster and
//     to nothing else. Rather than ship an untested TLS path that would look
//     like production readiness, [Config.SSLMode] accepts only "disable" and
//     rejects anything else at dial time with an error saying so.
//   - No md5 or cleartext authentication. Both are offered by the server as
//     AuthenticationMD5Password / AuthenticationCleartextPassword and are
//     refused here: silently downgrading to md5 would mean the SCRAM path this
//     package exists to exercise could stop working without any test noticing.
//   - No result-set decoding beyond text and int8/int4 binary. The migrator
//     reads counts, OIDs, LSNs and checksums. Everything else arrives as text.
//
// # Concurrency
//
// A [Conn] is NOT safe for concurrent use — v3 is a request/response protocol
// over a stream, so two goroutines writing to one connection interleave their
// bytes and the reader begins parsing one message's body as another's header.
// That failure is silent rather than loud: the connection does not error, it
// starts returning misattributed rows. The one operation that is safe from
// another goroutine is [Conn.CancelRequest], which by protocol design opens its
// own connection precisely so it can interrupt a connection that is blocked.
package pgwire
