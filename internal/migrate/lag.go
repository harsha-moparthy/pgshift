package migrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// ErrNoReplica reports that the primary has no connected standby.
//
// Distinct from "lag is zero" and from a probe error, because the three demand
// different responses: no replica means the lag signal is inapplicable (a
// single-node deployment), zero lag means proceed at full speed, and a probe
// error means slow down because the standby's health is unknown.
var ErrNoReplica = errors.New("pgshift: no streaming standby connected")

// LagProbe reads replication lag from the primary.
type LagProbe struct {
	conn *pgwire.Conn
	// requireReplica turns "no standby connected" into an error rather than a
	// zero reading. Set when the operator has declared that this deployment has a
	// standby: a standby that has DISCONNECTED during the migration is exactly the
	// event the throttle exists for, and reading its absence as "lag is fine" is
	// the inversion that accelerates into the incident.
	requireReplica bool
}

// NewLagProbe returns a probe reading pg_stat_replication on conn.
//
// conn must be the PRIMARY. Reading pg_stat_replication on a standby returns an
// empty set (a standby has no walsenders of its own unless it is cascading),
// which would look like "no replica" forever.
func NewLagProbe(conn *pgwire.Conn, requireReplica bool) *LagProbe {
	return &LagProbe{conn: conn, requireReplica: requireReplica}
}

// Lag returns the worst replay lag across connected standbys.
//
// # Which of the four lag columns, and why
//
// pg_stat_replication offers write_lag, flush_lag and replay_lag, plus the raw
// LSN positions. This uses replay_lag, and takes the maximum across standbys.
//
// replay_lag is the one that matters for the two things a standby is for. A
// standby serving read queries is only as current as what it has REPLAYED —
// write_lag says the WAL arrived, which does not make it visible to a reader. And
// a standby being kept as a failover candidate is only as good as its replay
// position too, since promoting it makes the replayed state the new truth.
//
// The maximum, not the average: an average across three standbys hides one badly
// lagging standby behind two healthy ones, and the badly lagging one is the one
// that will fail to be a failover candidate.
//
// # The subtlety that makes a naive implementation report zero forever
//
// These *_lag columns are NULL on an idle primary — they are computed from the
// round trip of a WAL record, so with no WAL being generated there is nothing to
// measure. A probe that coalesces NULL to zero reports "no lag" precisely when it
// has no information. Here NULL is treated as zero only when the LSN positions
// confirm the standby is fully caught up, and otherwise as unknown, which the
// throttle treats as pressure.
func (p *LagProbe) Lag(ctx context.Context) (time.Duration, error) {
	const q = `
SELECT coalesce(max(extract(epoch FROM replay_lag) * 1000)::bigint, -1) AS worst_lag_ms,
       count(*)                                                        AS standbys,
       count(*) FILTER (WHERE replay_lag IS NULL AND replay_lsn >= sent_lsn) AS caught_up,
       count(*) FILTER (WHERE state <> 'streaming')                    AS not_streaming
  FROM pg_stat_replication`
	res, err := p.conn.Query(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("pgshift: reading pg_stat_replication: %w", err)
	}
	if len(res.Rows) == 0 {
		return 0, ErrNoReplica
	}
	row := res.Rows[0]
	var worstMS, standbys, caughtUp, notStreaming int64
	if _, err := fmt.Sscanf(string(row[0]), "%d", &worstMS); err != nil {
		return 0, fmt.Errorf("pgshift: unparseable replay_lag %q", row[0])
	}
	fmt.Sscanf(string(row[1]), "%d", &standbys)
	fmt.Sscanf(string(row[2]), "%d", &caughtUp)
	fmt.Sscanf(string(row[3]), "%d", &notStreaming)

	if standbys == 0 {
		if p.requireReplica {
			return 0, fmt.Errorf("%w: the plan requires a standby, so its absence is treated as pressure "+
				"rather than as zero lag", ErrNoReplica)
		}
		return 0, ErrNoReplica
	}
	// A standby in 'catchup' or 'backup' state is not streaming, so its lag
	// number describes a relationship that is not currently what the throttle is
	// protecting. Treated as unknown.
	if notStreaming > 0 {
		return 0, fmt.Errorf("pgshift: %d of %d standbys are not in 'streaming' state; lag is unknown",
			notStreaming, standbys)
	}
	if worstMS < 0 {
		// Every standby had a NULL replay_lag. Zero only if every one of them is
		// also confirmed caught up by LSN; otherwise unknown.
		if caughtUp == standbys {
			return 0, nil
		}
		return 0, errors.New("pgshift: replay_lag is NULL and the standby is not confirmed caught up by " +
			"LSN; lag is unknown (NULL means 'not measured', not 'zero')")
	}
	return time.Duration(worstMS) * time.Millisecond, nil
}

// PauseReplay pauses WAL replay on the standby this connection is attached to.
//
// Used only by the verification experiment, to induce a deterministic amount of
// replication lag rather than hoping the workload happens to create some — which
// is what makes the cross-node re-check machinery observably exercised. It must
// be called on a REPLICA connection; on a primary it errors.
//
// Pausing replay does NOT stop the standby serving reads; it keeps serving the
// data it has already replayed, which is exactly the stale-read condition the
// verifier's xmin fence is built to tolerate.
func PauseReplay(ctx context.Context, replica *pgwire.Conn) error {
	_, err := replica.Exec(ctx, "SELECT pg_wal_replay_pause()")
	return err
}

// ResumeReplay resumes WAL replay on the standby.
func ResumeReplay(ctx context.Context, replica *pgwire.Conn) error {
	_, err := replica.Exec(ctx, "SELECT pg_wal_replay_resume()")
	return err
}

// LagBytes returns how many WAL bytes the worst standby is behind.
//
// Reported alongside the time-based lag because they answer different questions
// and can disagree dramatically. A standby replaying slowly under load shows
// growing time lag with modest byte lag; a standby whose network is saturated
// shows the reverse. For the backfill's purposes the time lag is the control
// signal, but the byte number is what an operator needs to judge whether the WAL
// is going to fill the primary's disk.
func (p *LagProbe) LagBytes(ctx context.Context) (int64, error) {
	const q = `
SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn))::bigint, 0)
  FROM pg_stat_replication`
	res, err := p.conn.Query(ctx, q)
	if err != nil {
		return 0, err
	}
	if len(res.Rows) == 0 {
		return 0, ErrNoReplica
	}
	return res.ScanOneInt64()
}

// ReplicationStatus is a snapshot for the status command and the run artifacts.
type ReplicationStatus struct {
	Standbys    int    `json:"standbys"`
	State       string `json:"state,omitempty"`
	SyncState   string `json:"sync_state,omitempty"`
	ReplayLagMS int64  `json:"replay_lag_ms"`
	LagBytes    int64  `json:"lag_bytes"`
	// LagKnown distinguishes a measured zero from an unmeasurable one. A report
	// with lag 0 and LagKnown false is a report of ignorance, and folding the two
	// together is how a throttle claims to be responding to a signal it never read.
	LagKnown bool `json:"lag_known"`
}

// Status reads a full replication snapshot.
func (p *LagProbe) Status(ctx context.Context) (ReplicationStatus, error) {
	var s ReplicationStatus
	const q = `
SELECT count(*)::int,
       coalesce(max(state), ''),
       coalesce(max(sync_state), '')
  FROM pg_stat_replication`
	res, err := p.conn.Query(ctx, q)
	if err != nil {
		return s, err
	}
	if len(res.Rows) > 0 {
		fmt.Sscanf(string(res.Rows[0][0]), "%d", &s.Standbys)
		s.State = string(res.Rows[0][1])
		s.SyncState = string(res.Rows[0][2])
	}
	if s.Standbys == 0 {
		return s, nil
	}
	lag, err := p.Lag(ctx)
	if err == nil {
		s.ReplayLagMS = lag.Milliseconds()
		s.LagKnown = true
	}
	if b, err := p.LagBytes(ctx); err == nil {
		s.LagBytes = b
	}
	return s, nil
}
