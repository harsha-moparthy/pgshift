// Package config loads connection settings for the CLI and the benchmark.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// DB describes how to reach a cluster.
type DB struct {
	Host     string
	Port     int
	User     string
	Database string
	// PasswordEnv is the NAME of the environment variable holding the password,
	// never the password itself.
	//
	// A config file gets committed, pasted into a ticket and shown in a screen
	// share. Holding the variable name means the file is safe to do all three
	// with, and the tool's error message when the variable is unset names exactly
	// what to export.
	PasswordEnv string
}

// Env reads a DB from environment variables with the given prefix.
func Env(prefix string) DB {
	port := 5432
	if v := os.Getenv(prefix + "PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			port = n
		}
	}
	return DB{
		Host:        envOr(prefix+"HOST", "127.0.0.1"),
		Port:        port,
		User:        envOr(prefix+"USER", "pgshift"),
		Database:    envOr(prefix+"DATABASE", "pgshift"),
		PasswordEnv: envOr(prefix+"PASSWORD_ENV", prefix+"PASSWORD"),
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// EnvReplica reads the replica connection from PGSHIFT_REPLICA_* variables, if a
// port is configured. The second return is false when no replica is configured,
// which the caller reports rather than treating as an error — cross-node
// verification is an enhancement over the single-node path, not a requirement.
//
// The replica reuses the primary's user, database and password-env by default
// (a streaming standby shares the primary's roles), overridable per variable.
func EnvReplica() (DB, bool) {
	portStr := os.Getenv("PGSHIFT_REPLICA_PORT")
	if portStr == "" {
		return DB{}, false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return DB{}, false
	}
	return DB{
		Host:        envOr("PGSHIFT_REPLICA_HOST", envOr("PGSHIFT_HOST", "127.0.0.1")),
		Port:        port,
		User:        envOr("PGSHIFT_REPLICA_USER", envOr("PGSHIFT_USER", "pgshift")),
		Database:    envOr("PGSHIFT_REPLICA_DATABASE", envOr("PGSHIFT_DATABASE", "pgshift")),
		PasswordEnv: envOr("PGSHIFT_REPLICA_PASSWORD_ENV", envOr("PGSHIFT_PASSWORD_ENV", "PGSHIFT_PASSWORD")),
	}, true
}

// Timeouts bundles the session GUCs applied to every connection.
type Timeouts struct {
	Connect                  time.Duration
	Statement                time.Duration
	Lock                     time.Duration
	IdleInTransactionSession time.Duration
}

// DefaultTimeouts are conservative values suitable for running against a live
// system.
//
// The lock timeout is short for a reason explained at length in
// [migrate.Migrator.Cutover]: an unbounded DDL lock wait makes every subsequent
// query on the table queue behind the waiting DDL. 3 seconds is generous for the
// non-cutover DDL (which runs when the table is not necessarily quiet) while
// remaining far below anything an application would notice as an outage.
//
// idle_in_transaction_session_timeout guards against this tool's own bugs: a code
// path that opens a transaction and returns without committing would otherwise
// hold its locks and its snapshot until the process exits, blocking vacuum from
// reclaiming the dead tuples the backfill is generating.
var DefaultTimeouts = Timeouts{
	Connect:                  10 * time.Second,
	Statement:                0, // no global statement timeout: a backfill chunk is legitimately long
	Lock:                     3 * time.Second,
	IdleInTransactionSession: 60 * time.Second,
}

// PgwireConfig builds a connection config, resolving the password from the
// environment.
func (d DB) PgwireConfig(appName string, t Timeouts) (pgwire.Config, error) {
	if d.PasswordEnv == "" {
		return pgwire.Config{}, errors.New("config: PasswordEnv is required (the name of the variable, " +
			"not the password)")
	}
	pw, ok := os.LookupEnv(d.PasswordEnv)
	if !ok {
		return pgwire.Config{}, fmt.Errorf("config: environment variable %s is not set; export it with the "+
			"password for user %q", d.PasswordEnv, d.User)
	}
	return pgwire.Config{
		Host:                     d.Host,
		Port:                     d.Port,
		User:                     d.User,
		Password:                 pw,
		Database:                 d.Database,
		AppName:                  appName,
		SSLMode:                  "disable",
		ConnectTimeout:           t.Connect,
		StatementTimeout:         t.Statement,
		LockTimeout:              t.Lock,
		IdleInTransactionTimeout: t.IdleInTransactionSession,
	}, nil
}

// String renders the DB for logs, without the password (which it never holds).
func (d DB) String() string {
	return fmt.Sprintf("%s@%s:%d/%s", d.User, d.Host, d.Port, d.Database)
}
