// Package store keeps schedules and Runs in Postgres. Several schedulers may share
// one database: whoever claims a Run holds a lease on it, and every change of a
// running Run needs that lease.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/config"
)

// Schema is where every table is, apart from those of the API.
const Schema = "scheduler"

// Advisory locks, which are shared by everything in the database.
const (
	lockMigrate = 7_226_011_001
	lockSync    = 7_226_011_002
)

// States of a Run.
const (
	Waiting   = "waiting"
	Running   = "running"
	Succeeded = "succeeded"
	Failure   = "failed"
	Canceled  = "canceled"
)

// Kinds of Runs: what created them.
const (
	KindCron     = "cron"
	KindQueue    = "queue"
	KindWebhook  = "webhook"
	KindFunction = "function" // a destination, or someone who runs a function now
	KindStep     = "step"     // a workflow
)

// Run is one piece of queued work.
type Run struct {
	ID          uuid.UUID       `json:"id"`
	Project     uuid.UUID       `json:"project"`
	Environment string          `json:"environment"`
	Kind        string          `json:"kind"`
	Function    string          `json:"function,omitempty"`
	Queue       string          `json:"queue,omitempty"`
	Trigger     string          `json:"trigger,omitempty"`
	ScheduledAt *time.Time      `json:"scheduled_at,omitempty"`
	State       string          `json:"state"`
	Input       json.RawMessage `json:"input,omitempty"`
	Result      json.RawMessage `json:"result,omitempty"`
	ErrorCode   string          `json:"error_code,omitempty"`
	Error       string          `json:"error,omitempty"`
	Policy      cactus.Policy   `json:"policy"`
	Creator     string          `json:"creator,omitempty"`
	Parent      *uuid.UUID      `json:"parent,omitempty"`
	Root        uuid.UUID       `json:"root"`
	Depth       int             `json:"depth"`
	Since       time.Time       `json:"since"`
	Attempts    int             `json:"attempts"`
	Tries       int             `json:"tries"`
	Unknowns    int             `json:"-"`
	Waits       int             `json:"-"`
	DueAt       time.Time       `json:"due_at"`
	Lease       *uuid.UUID      `json:"-"`
	Canceling   bool            `json:"canceling,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	StartedAt   *time.Time      `json:"started_at,omitempty"`
	FinishedAt  *time.Time      `json:"finished_at,omitempty"`
	// Workflow is the Run that this one is a step of, and Step its name there.
	Workflow *uuid.UUID `json:"workflow,omitempty"`
	Step     string     `json:"step,omitempty"`
	// These are set once a workflow has begun. It keeps the release that it began with.
	Release  string     `json:"release,omitempty"`
	Plan     *Plan      `json:"-"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

// Plan is what a workflow goes through, and its limits.
type Plan struct {
	Workflow cactus.Workflow `json:"workflow"`
	Limits   cactus.Limits   `json:"limits"`
}

// columns are in the order of Run's fields, which pgx fills in by position.
const columns = `id, project, environment, kind, function, queue, trigger, scheduled_at, state, input, result, error_code, error, policy,
	creator, parent, root, depth, since, attempts, tries, unknowns, waits, due_at, lease, canceling, created_at, started_at, finished_at,
	workflow, step, release, plan, deadline`

// Attempt is one try at a Run.
type Attempt struct {
	Number     int        `json:"number"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Outcome    string     `json:"outcome,omitempty"` // done, failed, busy, never, unknown, canceled; empty while it runs
	Status     int        `json:"status,omitempty"`
	ErrorCode  string     `json:"error_code,omitempty"`
	Error      string     `json:"error,omitempty"`
	Invocation string     `json:"invocation,omitempty"`
}

// Errors.
var (
	ErrNotFound = errors.New("store: no such run")
	ErrLost     = errors.New("store: the lease is lost")
	ErrFinished = errors.New("store: the run is over")
	ErrOpen     = errors.New("store: the run is not over")
	ErrTotal    = errors.New("store: too many runs led to one another")
	ErrStep     = errors.New("store: the run is a step of a workflow")
	ErrPlain    = errors.New("store: the run is no workflow")
	ErrEvents   = errors.New("store: too many events wait")
)

// Store is the database.
type Store struct {
	Pool *pgxpool.Pool
	Now  func() time.Time // time.Now when nil
}

// Open connects to the database.
func Open(ctx context.Context, c config.SQL, conns int) (*Store, error) {
	cfg, err := pgxpool.ParseConfig("")
	if err != nil {
		return nil, err
	}
	cc := cfg.ConnConfig
	cc.Host, cc.Port, cc.User, cc.Password, cc.Database = c.Host, uint16(c.Port), c.User, c.Password, c.Database
	cc.Fallbacks, cc.TLSConfig = nil, nil
	cc.RuntimeParams["search_path"] = Schema
	cc.RuntimeParams["application_name"] = "cactus-scheduler"
	cfg.MaxConns = int32(conns)
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func many(ctx context.Context, q querier, sql string, args ...any) ([]Run, error) {
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Run])
}

func one(ctx context.Context, q querier, sql string, args ...any) (Run, error) {
	found, err := many(ctx, q, sql, args...)
	if err != nil {
		return Run{}, err
	}
	if len(found) == 0 {
		return Run{}, ErrNotFound
	}
	return found[0], nil
}

// Create adds a Run that waits. The caller chooses its id, so that doing it twice
// changes nothing. total is the most Runs that may lead to one another, 0 for no limit.
func (s *Store) Create(ctx context.Context, r Run, total int) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error { return s.create(ctx, tx, r, total) })
}

func (s *Store) create(ctx context.Context, tx pgx.Tx, r Run, total int) error {
	now := s.now()
	if r.Root == uuid.Nil {
		r.Root = r.ID
	}
	if r.Since.IsZero() {
		r.Since = now
	}
	if r.DueAt.IsZero() {
		r.DueAt = now
	}
	if r.State == "" {
		r.State = Waiting
	}
	if total > 0 && r.Root != r.ID {
		// Two at once must not both be the last one.
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", r.Root.String()); err != nil {
			return err
		}
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM runs WHERE root = $1 AND id <> $2 AND workflow IS NULL", r.Root, r.ID).Scan(&n); err != nil {
			return err
		}
		if n >= total {
			if r.State == Waiting {
				return ErrTotal
			}
			return nil // it would only say that there are too many
		}
	}
	policy, err := json.Marshal(r.Policy)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO runs (id, project, environment, kind, function, queue, trigger, scheduled_at, state, input, policy, creator, parent, root,
			depth, since, due_at, created_at, error_code, error, finished_at, workflow, step, release)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24) ON CONFLICT DO NOTHING`,
		r.ID, r.Project, r.Environment, r.Kind, r.Function, r.Queue, r.Trigger, r.ScheduledAt, r.State, r.Input, policy, r.Creator, r.Parent, r.Root,
		r.Depth, r.Since, r.DueAt, now, r.ErrorCode, r.Error, r.FinishedAt, r.Workflow, r.Step, r.Release)
	return err
}

// Claim takes up to n Runs that are due, for as long as lease. A project never has
// more than perProject running, so that one cannot keep the others from starting.
func (s *Store) Claim(ctx context.Context, n, perProject int, lease time.Duration) ([]Run, error) {
	var out []Run
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		now := s.now()
		var err error
		out, err = many(ctx, tx, `
			WITH open AS (SELECT DISTINCT project FROM runs WHERE lease IS NULL AND state IN ('waiting', 'running') AND due_at <= $1),
			picked AS (
				SELECT d.id, d.due_at FROM open, LATERAL (
					SELECT id, due_at FROM runs WHERE project = open.project AND lease IS NULL AND state IN ('waiting', 'running') AND due_at <= $1
					ORDER BY due_at LIMIT greatest(0, $3 - (SELECT count(*) FROM runs b WHERE b.project = open.project AND b.state = 'running' AND b.lease IS NOT NULL))
				) d ORDER BY d.due_at LIMIT $2
			),
			mine AS (SELECT id FROM runs WHERE id IN (SELECT id FROM picked) AND lease IS NULL AND state IN ('waiting', 'running') FOR UPDATE SKIP LOCKED)
			UPDATE runs SET state = 'running', lease = gen_random_uuid(), lease_until = $4, tries = tries + 1, started_at = coalesce(started_at, $1)
			WHERE id IN (SELECT id FROM mine) RETURNING `+columns, now, n, perProject, now.Add(lease))
		if err != nil {
			return err
		}
		for _, r := range out {
			if _, err := tx.Exec(ctx, "INSERT INTO attempts (run, number, started_at) VALUES ($1, $2, $3)", r.ID, r.Tries, now); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// Renew keeps the lease of a Run for longer. It says whether someone wants the Run
// to stop.
func (s *Store) Renew(ctx context.Context, r Run, lease time.Duration) (canceling bool, err error) {
	err = s.Pool.QueryRow(ctx, "UPDATE runs SET lease_until = $3 WHERE id = $1 AND lease = $2 AND state = 'running' RETURNING canceling",
		r.ID, r.Lease, s.now().Add(lease)).Scan(&canceling)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrLost
	}
	return canceling, err
}

// Expire takes back the Runs whose scheduler is gone. What became of them is not
// known, so they wait again, and count it.
func (s *Store) Expire(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		now := s.now()
		lost, err := many(ctx, tx, `
			WITH lost AS (SELECT id FROM runs WHERE state = 'running' AND lease_until < $1 LIMIT 100 FOR UPDATE SKIP LOCKED)
			UPDATE runs SET state = CASE WHEN canceling THEN 'canceled' ELSE 'waiting' END, finished_at = CASE WHEN canceling THEN $1 END,
				lease = NULL, lease_until = NULL, unknowns = unknowns + 1, due_at = $1
			WHERE id IN (SELECT id FROM lost) RETURNING `+columns, now)
		if err != nil {
			return err
		}
		for _, r := range lost {
			if r.State == Canceled && r.Workflow == nil { // else its workflow was over before
				if err := s.over(ctx, tx, r, Change{State: Canceled}); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, "UPDATE attempts SET finished_at = $3, outcome = 'unknown' WHERE run = $1 AND number = $2 AND finished_at IS NULL", r.ID, r.Tries, now); err != nil {
				return err
			}
		}
		return nil
	})
}

// Change is what became of a running Run.
type Change struct {
	Attempt Attempt
	State   string // Waiting to try again
	DueAt   time.Time
	// Which counter goes up: only one of them.
	Used, Unknown, Waited bool
	Quiet                 bool // nothing ran, so there is no attempt to remember
	Result                json.RawMessage
	ErrorCode, Error      string
	Policy                *cactus.Policy
	Function              string // that a queue led to
	// Next are Runs that begin because this one is over, and Total their limit.
	Next  []Run
	Total int
}

// Finish records how an attempt went, with everything that follows from it: either
// all of it happens or nothing. ErrLost means that somebody else has the Run now.
func (s *Store) Finish(ctx context.Context, r Run, c Change) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error { return s.finish(ctx, tx, r, c) })
}

func (s *Store) finish(ctx context.Context, tx pgx.Tx, r Run, c Change) error {
	if r.Workflow != nil { // always the workflow first, or two that end at once would wait for each other
		if _, err := tx.Exec(ctx, "SELECT FROM runs WHERE id = $1 FOR UPDATE", r.Workflow); err != nil {
			return err
		}
	}
	now := s.now()
	var policy []byte
	if c.Policy != nil {
		var err error
		if policy, err = json.Marshal(c.Policy); err != nil {
			return err
		}
	}
	var finished *time.Time
	if c.State != Waiting {
		finished = &now
		c.DueAt = r.DueAt
	}
	count := func(yes bool) int {
		if yes {
			return 1
		}
		return 0
	}
	err := tx.QueryRow(ctx, `UPDATE runs SET state = CASE WHEN canceling AND $3 = 'waiting' THEN 'canceled' ELSE $3 END,
				finished_at = CASE WHEN canceling THEN $4 ELSE $5::timestamptz END,
				lease = NULL, lease_until = NULL, due_at = $6, attempts = attempts + $7, unknowns = unknowns + $8,
				waits = CASE WHEN $9 THEN waits + 1 ELSE 0 END, result = $10, error_code = $11, error = $12,
				policy = coalesce($13, policy), function = CASE WHEN $14 = '' THEN function ELSE $14 END
			WHERE id = $1 AND lease = $2 AND state = 'running' RETURNING state`,
		r.ID, r.Lease, c.State, now, finished, c.DueAt, count(c.Used), count(c.Unknown), c.Waited, c.Result, c.ErrorCode, c.Error, policy, c.Function).Scan(&c.State)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLost
	}
	if err != nil {
		return err
	}
	if c.State != Waiting {
		if err := s.over(ctx, tx, r, c); err != nil {
			return err
		}
	}
	a := c.Attempt
	if c.Waited || c.Quiet { // nothing ran, and it can happen any number of times
		if _, err = tx.Exec(ctx, "DELETE FROM attempts WHERE run = $1 AND number = $2", r.ID, r.Tries); err != nil {
			return err
		}
	} else if _, err := tx.Exec(ctx, "UPDATE attempts SET finished_at = $3, outcome = $4, status = $5, error_code = $6, error = $7, invocation = $8 WHERE run = $1 AND number = $2",
		r.ID, r.Tries, now, a.Outcome, a.Status, a.ErrorCode, a.Error, a.Invocation); err != nil {
		return err
	}
	for _, next := range c.Next {
		err := s.create(ctx, tx, next, c.Total)
		if errors.Is(err, ErrTotal) {
			continue // there are enough Runs already that say so
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Query selects Runs. Empty fields select all.
type Query struct {
	Project     uuid.UUID
	Environment string
	Function    string
	State       string
	Before      *uuid.UUID // only older ones than this
	Limit       int
}

// List returns the newest first, without their inputs and results. The steps of workflows
// are only among them when someone asks for their function.
func (s *Store) List(ctx context.Context, q Query) ([]Run, error) {
	list, err := many(ctx, s.Pool, `SELECT `+columns+` FROM runs WHERE project = $1 AND ($2 = '' OR environment = $2) AND (CASE WHEN $3 = '' THEN workflow IS NULL ELSE function = $3 END)
			AND ($4 = '' OR state = $4) AND ($5::uuid IS NULL OR (created_at, id) < (SELECT created_at, id FROM runs WHERE id = $5))
		ORDER BY created_at DESC, id DESC LIMIT $6`, q.Project, q.Environment, q.Function, q.State, q.Before, q.Limit)
	for i := range list {
		list[i].Input, list[i].Result = nil, nil
	}
	return list, err
}

// Get returns a Run of a project and its attempts.
func (s *Store) Get(ctx context.Context, project, id uuid.UUID) (Run, []Attempt, error) {
	r, err := one(ctx, s.Pool, "SELECT "+columns+" FROM runs WHERE project = $1 AND id = $2", project, id)
	if err != nil {
		return r, nil, err
	}
	rows, err := s.Pool.Query(ctx, "SELECT number, started_at, finished_at, outcome, status, error_code, error, invocation FROM attempts WHERE run = $1 ORDER BY number DESC LIMIT 100", id)
	if err != nil {
		return r, nil, err
	}
	attempts, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Attempt])
	return r, attempts, err
}

// Cancel ends a Run that waits, and asks for a running one to stop.
func (s *Store) Cancel(ctx context.Context, project, id uuid.UUID) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		r, err := one(ctx, tx, "SELECT "+columns+" FROM runs WHERE project = $1 AND id = $2 FOR UPDATE", project, id)
		switch {
		case err != nil:
			return err
		case r.FinishedAt != nil:
			return ErrFinished
		case r.Workflow != nil:
			return ErrStep
		case r.Lease != nil:
			_, err = tx.Exec(ctx, "UPDATE runs SET canceling = true WHERE id = $1", id)
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE runs SET canceling = true, state = 'canceled', finished_at = $2 WHERE id = $1", id, s.now()); err != nil {
			return err
		}
		return s.over(ctx, tx, r, Change{State: Canceled})
	})
}

// Restart begins a Run that is over again, as a new one with the same input. The
// limits count from here: a person looked at it.
func (s *Store) Restart(ctx context.Context, project, id, as uuid.UUID) error {
	r, err := one(ctx, s.Pool, "SELECT "+columns+" FROM runs WHERE project = $1 AND id = $2", project, id)
	if err != nil {
		return err
	}
	if r.FinishedAt == nil {
		return ErrOpen
	}
	if r.Workflow != nil {
		return ErrStep
	}
	return s.Create(ctx, Run{
		ID: as, Project: r.Project, Environment: r.Environment, Kind: r.Kind, Function: r.Function, Queue: r.Queue, Trigger: r.Trigger,
		Input: r.Input, Policy: r.Policy, Creator: r.Creator, Parent: &r.ID,
	}, 0)
}

// Forget removes everything about a project.
func (s *Store) Forget(ctx context.Context, project uuid.UUID) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		for _, table := range []string{"schedules", "runs"} {
			if _, err := tx.Exec(ctx, "DELETE FROM "+table+" WHERE project = $1", project); err != nil {
				return err
			}
		}
		return nil
	})
}

// Clean removes Runs that ended before keep ago. Steps go with their workflow.
func (s *Store) Clean(ctx context.Context, keep time.Duration) error {
	for {
		tag, err := s.Pool.Exec(ctx, "DELETE FROM runs WHERE id IN (SELECT id FROM runs WHERE finished_at < $1 AND workflow IS NULL LIMIT 1000)", s.now().Add(-keep))
		if err != nil {
			return fmt.Errorf("removing old runs: %w", err)
		}
		if tag.RowsAffected() < 1000 {
			return nil
		}
	}
}
