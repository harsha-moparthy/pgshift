# pgshift — zero-downtime schema migration for PostgreSQL

**A phase-gated expand→backfill→verify→cutover→contract migrator in zero-dependency Go, measured against a real primary + streaming replica: it widens a `write-hot` 2-million-row `integer` column to `bigint` with a 3 ms cutover lock and a 206 ms worst-case write stall bounded by `lock_timeout`, where the naive `ALTER TABLE ... TYPE` it replaces stalls every writer for 1,145 ms. Verification runs across the replication lag boundary and fenced on `xmin`: on a correct migration it tolerated 80,000 lagging-row differences and reported zero mismatches, where the naive single-pass verifier raised 20,000 false alarms; against three fault-injected triggers it caught every real divergence. Rollback is demonstrated from all four pre-contract phases, each verified from `pg_catalog` and row checksums.**

---

## Why this project exists

Changing a large table's column type without blocking production writes is
unglamorous, permanently in demand, and newly urgent because AI-assisted
development ships schema changes faster than review can reason about their lock
behaviour. The naive statement — `ALTER TABLE t ALTER COLUMN c TYPE bigint` —
takes an `ACCESS EXCLUSIVE` lock and **rewrites the entire table under it**.
Every reader and writer blocks for the whole rewrite. On the 2-million-row table
measured here that is **1.1 seconds of total outage**; on a real
hundred-million-row table it is minutes. This is what PlanetScale, gh-ost, and
`pt-online-schema-change` were built to avoid, and it is what the database
platform companies sell.

The safe alternative is the expand-and-contract dance: add a new column,
dual-write to it via a trigger, backfill the old data in throttled batches,
**verify the two agree**, atomically swap the names, and only much later drop the
old column. Each step is individually simple. The engineering is in the parts
that are silent when done wrong:

- **Dual-write correctness.** A trigger that handles `INSERT` but not `UPDATE`
  looks perfect in a by-hand test and diverges the moment a real row is updated.
- **Verification under concurrent writes — "the subtle part."** The spec names
  this, and it is subtle for a reason that is not the obvious one. See below.
- **The cutover lock window.** The rename is microseconds; the *wait* for its
  lock is what takes production down, because every query queues behind a queued
  DDL lock request.
- **Rollback that actually preserves data** after cutover, not just in principle.

This project is built so each of those failure modes is *demonstrated* — with a
control arm that exhibits the failure and a treated arm that does not — rather
than asserted.

## The one thing that makes verification hard

Checksumming a column against its shadow is trivial on a quiet table. On a
write-hot one the naive worry is a torn read; the *real* problem is comparing two
values captured at different instants.

The operationally correct place to verify is against a **read replica** —
`pt-table-checksum` exists precisely so verification does not add a full-table
scan to the primary's load. But a streaming replica **lags**: a row updated on the
primary a moment ago holds its new value there and its old value on the replica,
purely because replication has not caught up. A verifier that compares the two
directly reports that row as a mismatch. Do that on every recently-written row of
a busy table and it **cries corruption continuously** — and an alarm that always
fires gets silenced, and then a real divergence ships behind it.

pgshift fences on `xmin`, the transaction id stamped on each tuple version, which
PostgreSQL replicates physically — so the same row version has the same `xmin` on
both nodes:

- **values differ, `xmin` equal on both nodes** → the replica has replayed the
  very version the primary shows, and they still disagree. No lag can explain
  that. **A genuine dual-write defect.**
- **values differ, `xmin` different** → the nodes are looking at different
  versions; the replica is simply behind. **Transient.** Re-checked after it
  catches up.

That distinction is the whole design, and the [verification experiment](#verification-3-real-faults-caught-20000-lag-induced-false-alarms-avoided)
measures both halves of it.

## Zero dependencies, on purpose

`go.mod` has no `require` block. The PostgreSQL v3 wire protocol client — startup,
**SCRAM-SHA-256** with mutual-auth verification, simple and extended query, COPY,
`ErrorResponse` with SQLSTATE, the out-of-band cancel request — is hand-rolled in
`internal/pgwire`, and so are the latency recorder and the workload harness.

The decisive reason is measurement. This tool's central claims are per-statement
latency distributions attributed to migration phases, and a driver sits exactly
on that measurement path: it owns pooling, statement caching, and *automatic
re-preparation when DDL invalidates a cached plan* — which this tool triggers, so
a driver would charge its own re-prepare round trip to the migration phase and the
number would measure the driver. Owning the wire means the exact statement text,
the bytes, and the timing boundaries are all code in this repo.

The SCRAM implementation is pinned to the **RFC 7677 test vector** (not just
"it connected"), and includes the server-signature verification step that is easy
to omit because the connection works without it — omitting it means authenticating
against a server that cannot prove it knows the password.

## Measured results

Measured on an **Apple M4 Pro (14 cores, 48 GB), Go 1.26.5, PostgreSQL 16.14,
macOS**, against a local **primary + streaming replica** over loopback with
`fsync=on` (deliberately — see [honesty checks](#controls-and-honesty-checks)).
Every number reproduces with `make bench` and its raw JSON is committed under
[`results/`](results/2026-07-31-m4pro/). The workload is 16 connections at a
3,000 writes/sec offered rate (60% UPDATE, 20% INSERT, 20% SELECT) against the
table being migrated, throughout every phase.

### Headline: the same migration, naive vs pgshift, under identical load

Widen `amount integer → bigint` on a 2,000,000-row table.

| | naive `ALTER ... TYPE` (control) | pgshift (treated) |
|---|---|---|
| write stall (max gap between commits) | **1,145 ms** | **206 ms** |
| ...bounded by | the full table rewrite | `lock_timeout` (200 ms) |
| `ACCESS EXCLUSIVE` lock held | ~1,148 ms | **3 ms** |
| client-visible errors | 0 | 0 |
| final column type (checked in `pg_catalog`) | `bigint` | `bigint` |
| data equal to source (independent checksum) | — | **yes** |

The control arm is **not handicapped**: it runs the fastest naive form there is —
a plain `TYPE` change with an implicit cast — on the same table, under the same
workload, from the same starting state. Its 1,145 ms stall is what the naive
approach costs when it is doing its best.

pgshift's 206 ms worst-case stall is the writers that queued behind **one**
cutover lock-acquisition attempt before it timed out and yielded (`lock_timeout =
200 ms`); the cutover then retried. The lock, once acquired, was held **3 ms** —
the rename plus a trigger swap, with the reverse trigger's PL/pgSQL function
pre-compiled *outside* the lock (a bug found and fixed — see below).

### Per-phase write latency (treated arm, ms)

Latency is timed around the client's full round trip — connection, lock wait,
commit — because that is what an application pays, and attributed to the phase in
effect when each operation *completed*.

| phase | p50 | p99 | p99.9 | max gap | ops |
|---|---|---|---|---|---|
| before (baseline) | 0.16 | 0.48 | 0.88 | 1.4 | 4,544 |
| expand | 1.58 | 5.27 | — | 2.7 | 29 |
| backfill | 0.18 | 1.00 | 4.04 | **42.3** | 55,771 |
| verify | 0.20 | 1.45 | 127.58 | **658.9** | 23,150 |
| cutover | 0.53 | **200.64** | 202.45 | **206.1** | 24,336 |
| after | 0.55 | 1.30 | 5.74 | 5.8 | 4,592 |

Reading this honestly: **the backfill is nearly invisible to writers** (p99 of
1.00 ms, a 42 ms worst-case gap — a single chunk's row locks). **Cutover is the
one phase writers feel**, and it feels it as a p99 of ~200 ms, exactly one
`lock_timeout` — the queue that forms during the one attempt that had to yield.
The **verify phase shows a 659 ms max-gap outlier** while its p99.9 is only
127 ms; that single gap is one autovacuum/checkpoint interaction during the long
read-heavy pass, not a lock the migration took, and it is reported rather than
smoothed away.

### Verification: 3 real faults caught, 20,000 lag-induced false alarms avoided

The verifier is run across the replication lag boundary with lag **deliberately
induced** (replay paused on the standby, then rows mutated on the primary — a
faithful model of a standby that cannot keep up). Each fault mode's data is judged
three ways: an **independent intra-row checksum** (the ground truth, using neither
verifier), the **re-check verifier** (fenced on `xmin`), and a **single-pass
control** (no fence — what most tools ship).

| trigger | independent checksum | re-check verifier | single-pass control |
|---|---|---|---|
| **correct** | equal | **equal** (0 mismatches, 80,000 lagging rows fenced) | **20,000 FALSE ALARMS** |
| skip UPDATE | diverged | **20,000 mismatches** ✓ | 20,000 |
| lossy cast | diverged | **20,000 mismatches** ✓ | 20,000 |
| drop 6/7 of keys | diverged | **2,857 mismatches** ✓ | 20,000 |

The top row is the point. On a **correct** migration under replication lag, the
single-pass verifier reports 20,000 mismatches — every lagging row, a flood of
false corruption alarms that would abort a healthy migration. The re-check
verifier recognises those 80,000 row-differences as version skew via `xmin`, waits
for the replica to converge, and reports **clean**. The bottom three rows confirm
it still catches genuine divergence — it is not simply silent. The `xmin` fence
buys the gap between "clean" and "20,000 false alarms," measured, not asserted.

### Backfill throttle: responds to replication lag, holds it lower

The backfill throttles on replication lag. Because a laptop's primary and replica
share disks and replay about as fast as they write, the lag is induced (replay
paused mid-backfill) so the throttle's response is *measured* rather than hoped
for. Both arms measure lag; only the throttled arm acts on it.

| arm | throttle back-offs | extra sleep | max observed lag | duration |
|---|---|---|---|---|
| **throttled** (target 100 ms) | **18** | 3,440 ms | **1,143 ms** | 9,258 ms |
| unthrottled (measures only) | 0 | 0 | **1,423 ms** | 6,909 ms |

The throttled backfill backs off 18 times once lag crosses the target, holding the
peak lag ~20% lower — at the cost of taking ~34% longer. That is the trade the
throttle exists to make: a backfill is a WAL generator, and a standby that falls
far enough behind stops being a failover candidate for the duration of the
migration. A `back-off` here means a sleep *above* the configured floor —
distinguished from the floor sleeps every backfill does between chunks, which an
earlier version conflated.

### Rollback from every phase, verified from the catalog

Each drill runs the cycle to a target phase, rolls back, and judges the result by
inspecting `pg_catalog` and row checksums — never the tool's own report.

| rolled back from | schema clean (catalog) | data preserved |
|---|---|---|
| expanded | ✓ | ✓ (source byte-identical) |
| backfilled | ✓ | ✓ (source byte-identical) |
| verified | ✓ | ✓ (source byte-identical) |
| **cutover** | ✓ | ✓ (**post-cutover write preserved by the reverse trigger**) |

The cutover row is the real guarantee: a write made *after* cutover survives the
rollback, because the reverse dual-write trigger kept the old column current. Roll
back a cut-over migration without that and every write since cutover is silently
lost — reverted to data as of the cutover instant.

## Bugs found and fixed

Each was found by distrusting a number or a claim, and each is now pinned by a
test.

**1. The cutover held its lock 40× longer than necessary.** The first working
cutover held `ACCESS EXCLUSIVE` for **114 ms**, and the write stall was 751 ms
against a 200 ms `lock_timeout` — worse than the tool's own bound. The cause: the
reverse trigger's PL/pgSQL **function was created inside the locked transaction**,
so compiling a function was happening under the lock every writer was queued
behind. `CREATE FUNCTION` needs no table lock, and PL/pgSQL resolves column names
at execution time, so the function can be pre-created against a column layout that
does not exist yet. Moving it outside the lock cut the hold to **3 ms** and the
stall to 206 ms — inside the bound. The lesson generalises: the lock window should
contain *only* what genuinely requires the lock.

**2. Re-check-on-change, as first designed, defended against nothing.** The
verifier originally compared source and shadow *in the same row on the same node*,
with `xmin`-based re-checking for rows that changed mid-scan. Measured on a live
table it reported **0 changed rows** — and it always would, because two columns of
one tuple are read in one MVCC snapshot and are internally consistent by
construction. The "correct under concurrent writes" claim was **vacuous**: the
re-check machinery could never fire. The fix was to move verification to where the
subtlety actually lives — **across the primary/replica lag boundary** — where a
naive comparison genuinely produces false positives and the `xmin` fence is
genuinely load-bearing. A benchmark reporting zero for the number that proves your
mechanism works is the mechanism telling you it is pointed at the wrong problem.

**3. A ten-byte message could have sized a 2 GB allocation.** `readMessage` reads
a length off the wire and allocates a body buffer from it — a length the *peer*
controls. Without a cap, a corrupted or hostile length is a `make([]byte)` of that
size, and the process dies of OOM while the connection looks healthy. Fixed with a
64 MiB cap checked before allocation, and an undersize check (a length below 4 is
`int(length)-4` = a negative size). Both are pinned by `FuzzReadMessage`, which
ran 2.86M executions clean.

**4. NULL would have compared equal to a missing value.** The intra-row verifier's
predicate started as `shadow <> cast(source)`. `NULL <> NULL` is `NULL`, which is
not true, so a `<>` predicate silently drops every row where either side is NULL —
including the un-backfilled rows where the shadow is NULL and the source is not. A
verifier written that way reports "no mismatches" on a table full of un-backfilled
rows. Fixed to `IS DISTINCT FROM`, which treats NULL as a comparable value.

**5. The throttle "back-off" count conflated floor sleeps with real backoffs.**
The first throttle experiment reported "200 throttle sleeps" for both arms — but
that counted the 5 ms floor pause every backfill does between chunks, not the
adaptive backoff. The throttled and unthrottled arms looked identical. Fixed by
counting *only* sleeps above the floor as back-offs, which is the number that
actually distinguishes "the throttle engaged" from "the backfill paused its
configured minimum." Now the throttled arm shows 18 back-offs and the unthrottled
arm 0, which is the real signal.

**6. `INSERT`'s row count would have been read as its OID.** `CommandComplete` for
INSERT is `INSERT <oid> <rows>` — the count is the *last* field, not the second as
it is for UPDATE/DELETE. A parser taking the second field reports the OID (usually
0) as the rows affected. Fixed to take the last field; pinned by a table test.

**7. The lag signal, read but not acted on, reported nothing.** The throttle
originally only *read* replication lag when `target_lag_ms > 0`. That meant the
control arm (target 0) could not report the lag it let accumulate — the exact
comparison the control exists to make. Fixed so the signal is always *measured*
when wired, and only *acted on* when a positive target is set. Now "max observed
lag" is a real number in both arms.

## Controls and honesty checks

- **`fsync` stays on.** The headline claims are write-latency numbers; `fsync=off`
  would remove the disk from the critical path and flatter every one of them.
- **The control arm is not handicapped.** It runs the fastest naive migration
  there is, same table, same load, same starting state. A manufactured-worse
  baseline would make the comparison worthless.
- **Every verdict comes from an independent judge.** Post-migration equality is a
  checksum computed by a separate query; the final type is read from
  `pg_catalog`; rollback cleanliness is a catalog inspection; the fault experiment
  decides "is this data actually diverged" with an intra-row checksum that uses
  *neither* verifier. Nothing reads the migrator's own success report to decide
  whether it succeeded.
- **The stall is a max-gap, not a quantile.** A migration that blocks all writers
  for a second and then drains the queue has an excellent p99 — the blocked
  statements are few and each ran fast once unblocked. The gap between consecutive
  commits is what an application experiences as downtime, so it is measured
  directly. Both are reported.
- **Quantiles are exact order statistics, subsampling disclosed.** Nearest-rank
  over a retained reservoir, never interpolated from buckets; `count` and
  `retained` are both in every artifact.
- **Lag is induced deliberately, and said to be.** Natural lag on one laptop is a
  couple of milliseconds and would leave the throttle and the cross-node verifier
  untested. Pausing replay is a faithful model of a standby that cannot keep up,
  and the experiments say plainly that they induce it.
- **SCRAM is pinned to the RFC vector.** Not "it connected" — the client-final
  message and server signature are checked against RFC 7677 §3, so a subtle HMAC
  or base64 error is caught rather than being consistent-with-itself-and-wrong.
- **Numbers that came out worse than theory are reported as measured.** The verify
  phase's 659 ms max-gap outlier, the throttle's ~34% duration cost, the 20,000
  false alarms the naive verifier produces — all stated, none smoothed.

## Honest limitations

1. **One column per migration.** The expand-and-contract dance generalises to
   multi-column and whole-table copies, but the interesting engineering
   (dual-write correctness, cross-node verification, the cutover window) is
   identical on one column and easier to hold to an exact standard. Multi-column
   is a stated non-goal here, not a half-built feature.
2. **Integer chunk keys only.** The backfill chunks on an integer primary key. A
   text or uuid key needs collation-aware ordering, where a disagreement between
   the server's collation and the tool's comparison silently skips rows at chunk
   boundaries — so the tool **refuses** such keys at preflight rather than risk it.
3. **Measured on loopback.** The primary and replica share one machine's disks and
   network, so absolute latencies and the natural replication lag do not include
   real network delay. The *shapes* transfer — the cutover stall is bounded by
   `lock_timeout` regardless, and the verification logic is topology-independent —
   but a production run would see larger absolute lag and a genuinely useful
   throttle.
4. **The production latency signal is a benchmark input.** The backfill can
   throttle on production write p99, and the harness feeds it its own measured
   p99. A real deployment would wire this to its APM or `pg_stat_statements`; the
   plumbing is a one-function interface, but that integration is not written.
5. **No `CREATE INDEX CONCURRENTLY` for the shadow.** The shadow column inherits no
   indexes. A migration of an indexed column would need the index rebuilt on the
   shadow (concurrently, so as not to lock), which this tool does not do — it
   migrates the column's *type*, not its indexes.
6. **`contract` does not reclaim disk.** `DROP COLUMN` is catalog-only; the space
   is returned only by a later `VACUUM FULL` or `pg_repack`, both table rewrites.
   The tool says so rather than claiming the space back.
7. **Single-node verification is weaker, and labelled.** Without a replica the
   verifier compares intra-row in one snapshot — correct and complete for one node,
   but it cannot exercise the lag path. `VerifyResult.Mode` records which ran, so a
   single-node "verified" is never mistaken for the cross-node guarantee.

## Tech stack

| Component | Choice |
|---|---|
| Language | Go 1.26, **zero external dependencies** (stdlib only) |
| Wire protocol | hand-rolled PostgreSQL v3: startup, **SCRAM-SHA-256** (mutual, RFC-7677-pinned), simple + extended query, COPY, cancel request; message reader fuzzed |
| Migration | expand (shadow column + BEFORE-trigger dual-write) → throttled backfill → cross-node verify → rename cutover → contract, all phase-gated with persisted state in the database |
| Verification | primary-source vs replica-shadow, fenced on `xmin`; single-node intra-row fallback; single-pass control arm |
| Throttle | multiplicative-increase/decrease on replication lag and write-p99, both bounded |
| Safety | short `lock_timeout` with yield-and-retry on all DDL; `SET LOCAL` for scoped GUCs; catalog-based preflight guards; type allowlist (a type name cannot be quoted) |
| Measurement | exact-quantile latency recorder with max-gap stall detection; write-hot workload harness with per-phase attribution |
| CI | GitHub Actions: gofmt, vet, `go test -race`, fuzz — offline; plus a job that stands up a real primary+replica with the repo's own script and runs the integration + fault + rollback drills |

## Quickstart

Needs `postgresql@16` (`initdb`, `pg_ctl`, `pg_basebackup` on PATH — the cluster
script finds the Homebrew/apt locations itself). No other install, no network.

```bash
make cluster-up     # initdb a primary (5514) + streaming replica (5515), SCRAM auth
make build
source .env.example # or set PGSHIFT_* yourself

# Run a migration, phase by phase (each is a separate, resumable command):
./bin/pgshift preflight -plan configs/plan.example.json   # checks the catalog, no changes
./bin/pgshift expand    -plan configs/plan.example.json
./bin/pgshift backfill  -plan configs/plan.example.json
./bin/pgshift verify    -plan configs/plan.example.json -json
./bin/pgshift cutover   -plan configs/plan.example.json
./bin/pgshift status    -plan configs/plan.example.json
# rollback is available until you contract:
./bin/pgshift rollback  -plan configs/plan.example.json -confirm
```

Reproduce every number in this README:

```bash
make bench          # brings up the cluster, runs all five experiments, writes results/
```

Run the offline correctness suite (no database):

```bash
make test           # unit + plan validation + SCRAM RFC vector
make race           # the same under -race (the important one)
make fuzz           # the wire message reader
```

## Repository layout

```
pgshift/
├── cmd/
│   ├── pgshift/         # the phase-gated CLI (preflight/expand/backfill/verify/cutover/contract/rollback/status)
│   └── shiftbench/      # the evidence: control vs treated, faults, throttle, rollback drills
├── internal/
│   ├── pgwire/          # hand-rolled PostgreSQL v3 client; SCRAM (RFC-pinned); message reader fuzzed
│   ├── migrate/         # the phase machine, dual-write triggers, cross-node verifier, lag probe, rollback
│   ├── workload/        # write-hot harness with per-phase latency attribution; the table seeder
│   ├── metrics/         # exact-quantile recorder with max-gap stall detection
│   └── config/          # connection config from the environment; password by variable name, never value
├── scripts/
│   └── cluster.sh       # initdb primary + pg_basebackup streaming replica, entirely under run/
├── configs/             # example plan
└── results/             # committed benchmark JSON — every number above reproduces from here
```

## The claim, stated narrowly

On one laptop against a local PostgreSQL 16 primary and streaming replica: pgshift
widens a `write-hot` 2M-row `integer` column to `bigint` with a **3 ms** cutover
lock hold and a **206 ms** worst-case write stall bounded by `lock_timeout`, where
the naive `ALTER` stalls every writer for **1,145 ms**; its cross-node verifier,
fenced on `xmin`, reports **zero** mismatches on a correct migration under induced
lag that makes a single-pass verifier raise **20,000** false alarms, and catches
every one of three injected dual-write faults; and rollback preserves data from
all four pre-contract phases, each checked against `pg_catalog` and row checksums.
It does **not** claim real-network latencies, multi-column migrations, index
rebuilds, or that `contract` reclaims disk — those limits are listed above. The
bugs in "Bugs found" are there because a control arm exhibited the failure or a
measured number came out wrong, and I would rather that class of error keep being
caught by the harness than by a reader.
