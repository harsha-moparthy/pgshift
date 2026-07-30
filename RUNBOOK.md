# pgshift RUNBOOK

Operating a zero-downtime column-type migration on a write-hot PostgreSQL table.
This is the document you follow during a real migration, and the one you reach
for when a phase does something unexpected.

The governing idea: **every phase before `contract` is reversible, and the tool
refuses to advance past a gate it cannot prove is safe.** When in doubt, stop.
The shadow column and the dual-write trigger cost you disk and a small per-write
overhead, nothing else, and they can sit installed for as long as you need.

---

## 0. Before you start

```bash
cp .env.example .env      # edit for your cluster; PGSHIFT_PASSWORD is a var name upstream
source .env
make build
```

Confirm the connection and the replica:

```bash
./bin/pgshift status -plan your-plan.json
```

If a standby is streaming and you want cross-node verification (you do — see
§4), set `PGSHIFT_REPLICA_PORT` (and host, if different). The tool prints which
verification mode it will use; if it says *single-node intra-row mode* and you
have a replica, your `PGSHIFT_REPLICA_*` is not set.

---

## 1. Preflight — always, every time

```bash
./bin/pgshift preflight -plan your-plan.json
```

Preflight makes **no changes**. It checks, against `pg_catalog`, every assumption
the plan makes. Each failure it reports corresponds to a way the migration would
otherwise succeed while silently corrupting or skipping data:

| Preflight failure | What it prevents |
|---|---|
| chunk key has no single-column unique index | A range-chunked backfill silently skips duplicate keys spanning a boundary — reports success having missed rows. |
| chunk key is nullable | Range predicates never match NULL, so every NULL-key row is silently never backfilled. |
| chunk key is not an integer type | Text/uuid keys need collation-aware ordering; a mismatch between the server's collation and the tool's comparison skips rows at boundaries. This tool refuses rather than risk it. |
| source column is GENERATED | A BEFORE trigger cannot assign to a generated column; the trigger would fail every write. |
| source column is IDENTITY | Changing its type needs the sequence rebuilt too, which this tool does not do. |
| plan disagrees with recorded state | You edited the plan mid-migration; continuing would contract a different column than was expanded. |

**If preflight fails, do not force past it.** Fix the plan or the schema.

---

## 2. Expand

```bash
./bin/pgshift expand -plan your-plan.json
```

Adds the shadow column (`pgshift_<col>_new`) and installs the dual-write trigger.
Both are catalog-only changes — no table rewrite. From this moment every INSERT
and UPDATE writes both columns.

**Verify it took:**

```bash
./bin/pgshift status -plan your-plan.json
# forward trigger should read "... (tgenabled=O)"
```

If `tgenabled` is anything but `O` or `A`, the trigger is installed but disabled
and the shadow is **not** tracking writes. The tool checks this itself and
refuses to proceed, but if you see it, something outside pgshift disabled the
trigger (`ALTER TABLE ... DISABLE TRIGGER`, or a session with
`session_replication_role = replica`).

**Rollback:** free. `./bin/pgshift rollback -plan your-plan.json` drops both.
Nothing read the shadow column, so nothing is lost.

---

## 3. Backfill

```bash
./bin/pgshift backfill -plan your-plan.json
```

Copies pre-existing rows into the shadow column in throttled batches. Resumable:
if it dies or you `^C` it, run it again and it continues from a persisted cursor
(and re-scans for anything missed — a chunk is re-doable for free because the
predicate is `shadow IS NULL`).

**Watch replication lag.** With a standby configured and `target_lag_ms` set, the
backfill slows itself when the standby falls behind. Watch it:

```sql
SELECT application_name, state, replay_lag FROM pg_stat_replication;
```

**Watch production latency.** With `target_latency_ms` set and a latency signal
wired (the benchmark does this; a production integration would feed it your
APM's write p99), the backfill also backs off when writes slow.

**Tuning knobs, and what moving them costs:**

- `chunk_size` too large → each chunk is a long transaction holding row locks;
  writers touching those rows wait longer. Smaller is safer, slower.
- `sleep_ms` / `max_sleep_ms` → the floor and ceiling on inter-chunk pauses.
- If the backfill logs *"all candidates locked; backing off"*, a long-running
  transaction is holding rows. Find it: `SELECT * FROM pg_stat_activity WHERE
  state <> 'idle' ORDER BY xact_start;` — the backfill is correct to wait.

**Rollback:** still free. The shadow column is a copy nobody reads.

---

## 4. Verify — the gate that matters

```bash
./bin/pgshift verify -plan your-plan.json -json
```

Proves the shadow equals the cast of the source for every row. **Cutover refuses
to run until this has passed.**

**Cross-node (with a replica):** the verifier compares the primary's source
against the replica's shadow, fencing on `xmin` so replication lag is recognised
as lag rather than reported as corruption. Read the JSON:

- `mismatches > 0` → **a genuine dual-write defect.** The same tuple version
  disagrees on both nodes, which lag cannot explain. **Do not cut over.** Inspect
  `mismatch_samples`, roll back, and work out why the trigger diverged.
- `unresolved > 0` → the replica never caught up within `max_recheck_rounds`. Not
  proven either way. Raise `max_recheck_rounds`, or wait for the standby to catch
  up, and re-run.
- `transient_diffs` large, `mismatches == 0`, `equal == true` → healthy. The
  number is how many lagging rows the fence correctly tolerated.

**Single-node (no replica):** `mode: "intra-row"`. Correct and complete for one
node, but a weaker guarantee — it cannot exercise the lag path. The tool records
`mode` so a single-node "verified" is never mistaken for the cross-node one.

**Rollback:** free. Verification changes no data.

---

## 5. Cutover — the only application-visible step

```bash
./bin/pgshift cutover -plan your-plan.json
```

Swaps the column names inside one transaction, so the application's existing SQL
reads the new type without a deploy. Installs the reverse dual-write trigger so
the old column keeps receiving writes — which is what keeps rollback free.

**The lock.** The rename needs `ACCESS EXCLUSIVE` briefly (a few catalog
updates, ~3 ms held in our measurements). The danger is the **wait**: once the
DDL's lock request queues, every later query on the table queues behind it. So
the cutover sets a short `lock_timeout` (`cutover.lock_timeout_ms`) and retries:
each attempt blocks writers for at most that long, then yields.

If cutover logs repeated *"could not get the lock ... yielded ... retrying"*, a
long-running transaction holds a conflicting lock. This is the tool working as
designed — it is refusing to queue behind that transaction and block everyone
else. Find and end the long transaction, or wait; do not raise `lock_timeout`
into the seconds, which is exactly the outage you are avoiding.

**Rollback after cutover:** still safe, and this is the phase where that is a
real guarantee rather than a free one. Because the reverse trigger kept the old
column current, `rollback -confirm` renames the columns back and every write made
since cutover is preserved. It requires `-confirm` because the application will
immediately see the pre-migration type again.

```bash
./bin/pgshift rollback -plan your-plan.json -confirm
```

---

## 6. Contract — irreversible

```bash
./bin/pgshift contract -plan your-plan.json -confirm
```

Drops the old column and both triggers. **This is the point of no return** — the
pre-migration data is gone, and recovering it needs a restore, not a rollback.
Requires `-confirm`.

**Wait before you contract.** There is no cost to leaving the old column in place
for a day or a week. Let the new type run in production long enough to be sure.
Contract only when you would be comfortable with a restore being the only way
back.

**A caveat contract will tell you:** `DROP COLUMN` is catalog-only. The disk
space the old column used is **not** returned until a `VACUUM FULL` or
`pg_repack`, both of which rewrite the table under `ACCESS EXCLUSIVE`. Contract
does not do that for you, and it says so rather than claiming the space back.

---

## 7. When the state row and the schema disagree

`status` reports two phases: the **recorded** phase (the state row) and the
**observed** phase (inferred from `pg_catalog`). If they disagree, a process died
between a schema change and its state save.

**The catalog is the truth.** `rollback` acts on catalog evidence, not the state
row, precisely for this case — it will, for example, correctly reverse a cut-over
schema even if the state row still says `verified`. Run `status`, read both, and
if the observed phase is ahead, trust it.

---

## Emergency: "the migration is hurting production right now"

1. **During backfill:** `^C` it. It stops at a chunk boundary, holding no locks.
   The shadow column and trigger stay; production is unaffected. Investigate,
   then resume or roll back.
2. **A backfill chunk is stuck behind a lock:** it is waiting, not blocking. The
   thing to end is the *other* transaction (`pg_terminate_backend(pid)` on the
   holder), not pgshift.
3. **Cutover keeps failing to get its lock:** correct behaviour — it is refusing
   to block writers. End the long transaction holding the conflicting lock.
4. **You cut over and the new type is wrong for the application:**
   `rollback -confirm`. Post-cutover writes are preserved by the reverse trigger.
5. **You already contracted and need the old data:** restore from backup. This is
   why contract requires `-confirm` and why waiting before contracting matters.
