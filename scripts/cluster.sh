#!/usr/bin/env bash
# Bring up a throwaway Postgres primary with a streaming replica, entirely under
# this repo's run/ directory.
#
# The replica is not decoration. This tool throttles its backfill on replication
# lag, and that is the one signal you cannot fake: a mock lag number would make
# the throttle look correct while it responded to nothing. `pg_stat_replication`
# on a real streaming standby is the actual production input, so the replica
# exists so the adaptive throttle can be measured rather than described.
#
# Everything is local: a fresh initdb in run/, trust-free SCRAM auth on
# loopback, no system cluster touched, no data directory outside this repo.
set -euo pipefail

cd "$(dirname "$0")/.."

RUN="${PGSHIFT_RUN:-run}"
PRIMARY_DIR="$RUN/primary"
REPLICA_DIR="$RUN/replica"
PRIMARY_PORT="${PGSHIFT_PRIMARY_PORT:-5514}"
REPLICA_PORT="${PGSHIFT_REPLICA_PORT:-5515}"
DB="${PGSHIFT_DB:-pgshift}"
USER="${PGSHIFT_USER:-pgshift}"
PASSWORD="${PGSHIFT_PASSWORD:-pgshift}"
REPL_USER="${PGSHIFT_REPL_USER:-pgshift_repl}"

# Homebrew keeps postgresql@16 off the default PATH.
for d in /opt/homebrew/opt/postgresql@16/bin /usr/lib/postgresql/16/bin /usr/local/opt/postgresql@16/bin; do
  [ -d "$d" ] && PATH="$d:$PATH"
done
export PATH

need() { command -v "$1" >/dev/null || { echo "pgshift: $1 not on PATH" >&2; exit 1; }; }

# Unix sockets are disabled entirely and everything speaks TCP on loopback.
#
# Not a style choice: a socket path is capped at 103 bytes, and a data directory
# inside a repo whose own path is 91 characters blows that cap — the cluster
# starts, fails to create the socket, and dies with an error about a path length
# rather than anything to do with Postgres. Since the path depends on where the
# repo is checked out, a socket-based script works on one machine and fails on
# the next. TCP-only also means there is exactly one auth path (SCRAM-SHA-256)
# and the Go client's implementation of it is exercised by every connection,
# including the ones this script makes.
su_psql() {
  local port="$1"; shift
  PGPASSWORD="$(cat "$RUN/.superpass")" \
    psql -h 127.0.0.1 -p "$port" -U "$(whoami)" -d postgres -v ON_ERROR_STOP=1 "$@"
}

# As su_psql, but against a named database. Needed because some privileges —
# function EXECUTE among them — are stored in per-database catalogs, so granting
# them from `postgres` has no effect in the database the tool actually uses.
su_psql_db() {
  local port="$1" db="$2"; shift 2
  PGPASSWORD="$(cat "$RUN/.superpass")" \
    psql -h 127.0.0.1 -p "$port" -U "$(whoami)" -d "$db" -v ON_ERROR_STOP=1 "$@"
}

wait_ready() {
  local dir="$1" port="$2" tries=0
  until pg_isready -h 127.0.0.1 -p "$port" -q 2>/dev/null; do
    tries=$((tries + 1))
    if [ "$tries" -gt 150 ]; then
      echo "pgshift: cluster on port $port did not become ready" >&2
      tail -n 40 "$dir/server.log" >&2 || true
      exit 1
    fi
    sleep 0.2
  done
}

# initdb refuses a non-empty directory, so a half-created cluster from a failed
# run has to be removed rather than reused. Guarded by the run/ prefix: this
# only ever deletes inside this repo's ignored scratch directory.
scrub() {
  local dir="$1"
  case "$dir" in
    "$RUN"/*) rm -rf "$dir" ;;
    *) echo "pgshift: refusing to remove '$dir' outside $RUN/" >&2; exit 1 ;;
  esac
}

up() {
  need initdb; need pg_ctl; need psql; need pg_basebackup; need pg_isready

  mkdir -p "$RUN"

  if [ -f "$PRIMARY_DIR/postmaster.pid" ] && pg_isready -h 127.0.0.1 -p "$PRIMARY_PORT" -q 2>/dev/null; then
    echo "pgshift: primary already up on $PRIMARY_PORT"
  else
    scrub "$PRIMARY_DIR"
    echo "pgshift: initdb primary -> $PRIMARY_DIR"
    # A password for the bootstrap superuser, generated here and left in run/
    # (which is gitignored) so `cluster.sh status` can reconnect. This is a
    # throwaway local cluster on loopback; the point of giving it a password at
    # all is that -A scram-sha-256 requires one, and requiring one is what keeps
    # every connection on the SCRAM path.
    umask 077
    if [ ! -f "$RUN/.superpass" ]; then
      head -c 18 /dev/urandom | od -An -tx1 | tr -d ' \n' > "$RUN/.superpass"
    fi
    PWFILE="$RUN/.superpass"
    initdb -D "$PRIMARY_DIR" -A scram-sha-256 --pwfile="$PWFILE" \
      -U "$(whoami)" -E UTF8 --no-locale >/dev/null

    # wal_level=replica + slots for the standby. max_wal_senders is low because
    # there is exactly one standby. fsync stays ON: this project measures write
    # latency, and fsync=off would flatter every number in the README by
    # removing the disk from the critical path.
    cat >> "$PRIMARY_DIR/postgresql.conf" <<CONF

# --- pgshift test cluster ---
port = $PRIMARY_PORT
# No unix sockets: the path would exceed the 103-byte cap for any repo checked
# out under a long-ish directory, which fails as an unrelated-looking error.
unix_socket_directories = ''
listen_addresses = '127.0.0.1'
wal_level = replica
# Stated explicitly rather than relying on the 16 default: password_encryption
# is read when a password is SET, so if this were md5 the roles below would get
# md5 verifiers and the client's SCRAM implementation would never run.
password_encryption = scram-sha-256
max_wal_senders = 4
max_replication_slots = 4
hot_standby = on
# Deliberately NOT fsync=off. The headline claims are write-latency numbers;
# removing the disk would make them true of a machine nobody runs.
fsync = on
synchronous_commit = on
# Asynchronous replication, which is what makes the lag signal meaningful:
# under synchronous_commit=remote_apply the primary would block until the
# standby applied, so lag could never grow and the throttle would never fire.
synchronous_standby_names = ''
log_min_duration_statement = 1000
log_lock_waits = on
log_line_prefix = '%m [%p] %q%u@%d '
# Autovacuum stays on. A backfill that rewrites every row of a large table
# generates dead tuples at a rate autovacuum has to keep up with, and turning
# it off would hide the interaction this tool has to survive.
autovacuum = on
CONF

    cat >> "$PRIMARY_DIR/pg_hba.conf" <<CONF
host    replication     $REPL_USER      127.0.0.1/32            scram-sha-256
host    all             all             127.0.0.1/32            scram-sha-256
CONF

    pg_ctl -D "$PRIMARY_DIR" -l "$PRIMARY_DIR/server.log" -w start >/dev/null
    wait_ready "$PRIMARY_DIR" "$PRIMARY_PORT"

    su_psql "$PRIMARY_PORT" -q <<SQL
CREATE ROLE $USER LOGIN PASSWORD '$PASSWORD';
CREATE ROLE $REPL_USER LOGIN REPLICATION PASSWORD '$PASSWORD';
CREATE DATABASE $DB OWNER $USER;
SQL
    # pg_stat_replication is superuser-or-pg_monitor. The migrator reads it for
    # the lag signal, so grant the role that exact predefined role rather than
    # running the tool as a superuser. Role membership is cluster-wide, so this one
    # is correct from any database.
    su_psql "$PRIMARY_PORT" -q -c "GRANT pg_monitor TO $USER;"

    # Replay pause/resume so the verification experiment can induce a
    # deterministic amount of replication lag rather than hoping to catch some.
    #
    # These are granted IN THE TARGET DATABASE ($DB), not in postgres, and that is
    # the whole point of the -d flag here: function privileges live in
    # pg_proc.proacl, which is a per-database catalog. Granting EXECUTE while
    # connected to `postgres` leaves the privilege invisible in `$DB`, so the tool
    # connecting to $DB still gets "42501 permission denied for function
    # pg_wal_replay_pause". That is a bug this script had, and it stayed hidden
    # locally because the grant had once been applied to $DB by hand — CI on a
    # clean machine is what caught it.
    #
    # Granting on the primary reaches the standby because the privilege change is a
    # catalog write carried in WAL, which is why the standby honours
    # pg_wal_replay_pause() called as this unprivileged role.
    for fn in "pg_wal_replay_pause()" "pg_wal_replay_resume()" "pg_is_wal_replay_paused()"; do
      su_psql_db "$PRIMARY_PORT" "$DB" -q -c "GRANT EXECUTE ON FUNCTION $fn TO $USER;"
    done
    echo "pgshift: primary up on $PRIMARY_PORT (db=$DB user=$USER)"
  fi

  if [ -f "$REPLICA_DIR/postmaster.pid" ] && pg_isready -h 127.0.0.1 -p "$REPLICA_PORT" -q 2>/dev/null; then
    echo "pgshift: replica already up on $REPLICA_PORT"
    return
  fi

  scrub "$REPLICA_DIR"
  echo "pgshift: pg_basebackup replica -> $REPLICA_DIR"
  PGPASSWORD="$PASSWORD" pg_basebackup -h 127.0.0.1 -p "$PRIMARY_PORT" -U "$REPL_USER" \
    -D "$REPLICA_DIR" -R -X stream -C -S pgshift_standby -c fast >/dev/null

  # pg_basebackup copies the primary's postgresql.conf verbatim, so the replica
  # would try to bind the primary's port and its socket directory. Overriding
  # after the copy (the file is read last-wins) is why these are appended.
  cat >> "$REPLICA_DIR/postgresql.conf" <<CONF

# --- pgshift replica overrides ---
port = $REPLICA_PORT
unix_socket_directories = ''
hot_standby = on
# A replica that pauses replay would show as unbounded lag and stall the
# backfill throttle forever, so conflicts resolve by cancelling the standby's
# own queries rather than by holding replay back.
max_standby_streaming_delay = 30s
hot_standby_feedback = off
CONF

  pg_ctl -D "$REPLICA_DIR" -l "$REPLICA_DIR/server.log" -w start >/dev/null
  wait_ready "$REPLICA_DIR" "$REPLICA_PORT"
  echo "pgshift: replica up on $REPLICA_PORT (streaming from $PRIMARY_PORT)"
}

down() {
  for d in "$REPLICA_DIR" "$PRIMARY_DIR"; do
    if [ -f "$d/postmaster.pid" ]; then
      pg_ctl -D "$d" -m immediate -w stop >/dev/null 2>&1 || true
    fi
  done
  echo "pgshift: clusters stopped (data left in $RUN/ — 'cluster.sh destroy' to remove)"
}

destroy() {
  down
  scrub "$PRIMARY_DIR"; scrub "$REPLICA_DIR"
  rm -f "$RUN/.superpass" 2>/dev/null || true
  echo "pgshift: $RUN/ cleaned"
}

status() {
  for pair in "primary:$PRIMARY_PORT" "replica:$REPLICA_PORT"; do
    name="${pair%%:*}"; port="${pair##*:}"
    if pg_isready -h 127.0.0.1 -p "$port" -q 2>/dev/null; then
      echo "$name: up on $port"
    else
      echo "$name: down"
    fi
  done
  if pg_isready -h 127.0.0.1 -p "$PRIMARY_PORT" -q 2>/dev/null; then
    su_psql "$PRIMARY_PORT" -x -c \
      "SELECT application_name, state, sync_state, write_lag, replay_lag FROM pg_stat_replication;" || true
  fi
}

case "${1:-up}" in
  up) up ;;
  down) down ;;
  destroy) destroy ;;
  status) status ;;
  *) echo "usage: cluster.sh {up|down|destroy|status}" >&2; exit 2 ;;
esac
