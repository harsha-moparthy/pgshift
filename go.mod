module github.com/harsha-moparthy/pgshift

go 1.26

// No dependencies, deliberately.
//
// This tool's whole value proposition is that it does not block production
// writes, and the numbers it reports are per-statement latencies measured
// against a real Postgres. A driver sits exactly on that measurement path: it
// owns connection pooling, statement caching, retry-on-error and the decision
// of whether a query is sent as a simple or an extended query — and every one
// of those changes the latency being attributed to a migration phase. pgx will
// silently re-prepare a statement whose plan was invalidated by the DDL this
// tool just ran, and that re-preparation lands in the p99 as a phase cost.
//
// The pgwire v3 subset a migrator needs is small and stable: startup with
// SCRAM-SHA-256, simple query, extended query with binary results, COPY-in for
// the backfill, ErrorResponse with its SQLSTATE, and the out-of-band cancel
// request that makes a hung DDL abortable. Writing it means the bytes on the
// wire, the exact statement text, and the timing boundaries are all code in
// this repo, so a claimed "+0.4 ms p99 during backfill" is a measurement of
// Postgres rather than of somebody's pool.
