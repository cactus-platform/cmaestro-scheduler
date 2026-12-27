package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Skipped is the state of a step whose condition was false. The others are those of Runs.
const Skipped = "skipped"

// Kinds of steps.
const (
	StepCall  = "call"
	StepWait  = "wait"
	StepSleep = "sleep"
)

// maxEvents is how many events of a Run may wait for a step.
const maxEvents = 1000

// Step is one call or wait of a workflow, as far as it got.
type Step struct {
	Number     int             `json:"number"`
	Name       string          `json:"name"`
	Kind       string          `json:"kind"`
	State      string          `json:"state"`
	Function   string          `json:"function,omitempty"`
	Event      string          `json:"event,omitempty"`
	Child      *uuid.UUID      `json:"run,omitempty"` // that makes the call
	Result     json.RawMessage `json:"result,omitempty"`
	ErrorCode  string          `json:"error_code,omitempty"`
	Error      string          `json:"error,omitempty"`
	Until      *time.Time      `json:"until,omitempty"` // when a wait ends
	StartedAt  time.Time       `json:"started_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

const stepColumns = "number, name, kind, state, function, event, child, result, error_code, error, until, started_at, finished_at"

// Begin keeps what a workflow goes through. Nothing about that changes later, whatever
// is deployed in the meantime.
func (s *Store) Begin(ctx context.Context, r Run) error {
	plan, err := json.Marshal(r.Plan)
	if err != nil {
		return err
	}
	policy, err := json.Marshal(r.Policy)
	if err != nil {
		return err
	}
	tag, err := s.Pool.Exec(ctx, "UPDATE runs SET plan = $3, release = $4, deadline = $5, policy = $6, function = $7 WHERE id = $1 AND lease = $2 AND state = 'running'",
		r.ID, r.Lease, plan, r.Release, r.Deadline, policy, r.Function)
	if err == nil && tag.RowsAffected() == 0 {
		err = ErrLost
	}
	return err
}

// Progress is what a workflow does next.
type Progress struct {
	Steps []Step // new ones, and those that changed
	Calls []Run  // the Runs of new steps
	End   *Change
}

// History returns the steps of a workflow that is code, for its next run. Waits that are
// over are among them as such.
func (s *Store) History(ctx context.Context, r Run) ([]Step, error) {
	var out []Step
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := lock(ctx, tx, &r); err != nil {
			return err
		}
		l, err := s.load(ctx, tx, r.ID)
		if err != nil {
			return err
		}
		l.settle(s.now())
		out = l.steps
		return l.save(ctx, tx, s)
	})
	return out, err
}

// lock takes the row of a Run, if its lease is still good.
func lock(ctx context.Context, tx pgx.Tx, r *Run) error {
	err := tx.QueryRow(ctx, "SELECT canceling FROM runs WHERE id = $1 AND lease = $2 AND state = 'running' FOR UPDATE", r.ID, r.Lease).Scan(&r.Canceling)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrLost
	}
	return err
}

// Finished counts the steps that are over.
func Finished(steps []Step) (n int) {
	for _, x := range steps {
		if x.FinishedAt != nil {
			n++
		}
	}
	return n
}

// Advance goes on with a workflow. next gets the steps so far, and is asked again as long
// as something can follow right away, such as when an event had come before its wait.
// Everything that it says is saved at once, or nothing. Then the workflow waits, without
// a lease, until a step ends.
//
// seen is how many finished steps the decision of a workflow that is code was about: when
// there are more by now, it runs again at once.
func (s *Store) Advance(ctx context.Context, r Run, seen int, next func(steps []Step) (Progress, error)) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if err := lock(ctx, tx, &r); err != nil {
			return err
		}
		if r.Canceling {
			return s.finish(ctx, tx, r, Change{State: Canceled, Quiet: true})
		}
		l, err := s.load(ctx, tx, r.ID)
		if err != nil {
			return err
		}
		l.settle(s.now())
		for {
			p, err := next(slices.Clone(l.steps))
			if err != nil {
				return err
			}
			for _, x := range p.Steps {
				l.set(x)
			}
			for _, c := range p.Calls {
				l.calls = append(l.calls, c)
			}
			if p.End != nil {
				if err := l.save(ctx, tx, s); err != nil {
					return err
				}
				p.End.Quiet = true
				return s.finish(ctx, tx, r, *p.End)
			}
			if !l.settle(s.now()) {
				break
			}
		}
		if err := l.save(ctx, tx, s); err != nil {
			return err
		}
		due := l.due(r)
		if r.Plan.Workflow.Code && Finished(l.steps) > seen {
			due = s.now()
		}
		return suspend(ctx, tx, r, due)
	})
}

// suspend gives the lease back. What ran so far went well, so nothing was lost.
func suspend(ctx context.Context, tx pgx.Tx, r Run, due time.Time) error {
	if _, err := tx.Exec(ctx, "DELETE FROM attempts WHERE run = $1 AND number = $2", r.ID, r.Tries); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "UPDATE runs SET lease = NULL, lease_until = NULL, due_at = $2, tries = tries - 1, attempts = 0, unknowns = 0, waits = 0 WHERE id = $1", r.ID, due)
	return err
}

// ledger is a workflow in memory, while its row is locked.
type ledger struct {
	run     uuid.UUID
	steps   []Step
	events  []event
	used    []int64 // events
	changed map[int]bool
	calls   []Run
}

type event struct {
	ID   int64
	Name string
	Data json.RawMessage
}

func (s *Store) load(ctx context.Context, tx pgx.Tx, run uuid.UUID) (*ledger, error) {
	l := &ledger{run: run, changed: map[int]bool{}}
	var err error
	if l.steps, err = steps(ctx, tx, run); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, "SELECT id, name, data FROM events WHERE run = $1 ORDER BY id", run)
	if err != nil {
		return nil, err
	}
	l.events, err = pgx.CollectRows(rows, pgx.RowToStructByPos[event])
	return l, err
}

func steps(ctx context.Context, q querier, run uuid.UUID) ([]Step, error) {
	rows, err := q.Query(ctx, "SELECT "+stepColumns+" FROM steps WHERE run = $1 ORDER BY number", run)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Step])
}

// set adds a step, or replaces it.
func (l *ledger) set(x Step) {
	i := slices.IndexFunc(l.steps, func(o Step) bool { return o.Name == x.Name })
	if i < 0 {
		i = len(l.steps)
		l.steps = append(l.steps, x)
	}
	x.Number = i + 1
	l.steps[i] = x
	l.changed[i] = true
}

// settle ends the waits whose event has come, and those whose time is over. An event that
// came in time counts, even if nobody looked before the time was over.
func (l *ledger) settle(now time.Time) bool {
	any := false
	for i := range l.steps {
		x := &l.steps[i]
		if x.State != Running || x.Kind == StepCall {
			continue
		}
		at := -1
		if x.Kind == StepWait {
			at = slices.IndexFunc(l.events, func(e event) bool { return e.Name == x.Event })
		}
		switch {
		case at >= 0:
			x.State, x.Result = Succeeded, l.events[at].Data
			l.used = append(l.used, l.events[at].ID)
			l.events = slices.Delete(l.events, at, at+1)
		case x.Until == nil || now.Before(*x.Until):
			continue
		case x.Kind == StepSleep:
			x.State = Succeeded
		default:
			x.State, x.ErrorCode, x.Error = Failure, "wait_timeout", "the event "+x.Event+" did not come in time"
		}
		x.FinishedAt, l.changed[i], any = &now, true, true
	}
	return any
}

// due is when something happens by itself.
func (l *ledger) due(r Run) time.Time {
	due := time.Now().AddDate(100, 0, 0)
	if r.Deadline != nil {
		due = *r.Deadline
	}
	for _, x := range l.steps {
		if x.State == Running && x.Until != nil && x.Until.Before(due) {
			due = *x.Until
		}
	}
	return due
}

func (l *ledger) save(ctx context.Context, tx pgx.Tx, s *Store) error {
	for i, x := range l.steps {
		if !l.changed[i] {
			continue
		}
		if _, err := tx.Exec(ctx, `INSERT INTO steps (run, `+stepColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (run, number) DO UPDATE SET state = $5, result = $9, error_code = $10, error = $11, finished_at = $14`,
			l.run, x.Number, x.Name, x.Kind, x.State, x.Function, x.Event, x.Child, x.Result, x.ErrorCode, x.Error, x.Until, x.StartedAt, x.FinishedAt); err != nil {
			return err
		}
	}
	if len(l.used) > 0 {
		if _, err := tx.Exec(ctx, "DELETE FROM events WHERE id = ANY($1)", l.used); err != nil {
			return err
		}
	}
	for _, c := range l.calls {
		if err := s.create(ctx, tx, c, 0); err != nil {
			return err
		}
	}
	return nil
}

// over does what the end of a Run means for the workflow around it, and for its steps.
func (s *Store) over(ctx context.Context, tx pgx.Tx, r Run, c Change) error {
	now := s.now()
	if r.Workflow != nil {
		if _, err := tx.Exec(ctx, "UPDATE steps SET state = $3, result = $4, error_code = $5, error = $6, finished_at = $7 WHERE run = $1 AND name = $2 AND state = 'running'",
			r.Workflow, r.Step, c.State, c.Result, c.ErrorCode, c.Error, now); err != nil {
			return err
		}
		return wake(ctx, tx, *r.Workflow, now)
	}
	if r.Plan == nil {
		return nil
	}
	// Nothing goes on once the workflow is over.
	if _, err := tx.Exec(ctx, "UPDATE steps SET state = 'canceled', finished_at = $2 WHERE run = $1 AND state = 'running'", r.ID, now); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE runs SET canceling = true, state = CASE WHEN lease IS NULL THEN 'canceled' ELSE state END,
		finished_at = CASE WHEN lease IS NULL THEN $2::timestamptz END WHERE workflow = $1 AND finished_at IS NULL`, r.ID, now)
	return err
}

// wake has a workflow looked at now. One that a scheduler is busy with sees the news itself.
func wake(ctx context.Context, tx pgx.Tx, run uuid.UUID, now time.Time) error {
	_, err := tx.Exec(ctx, "UPDATE runs SET due_at = $2 WHERE id = $1 AND state = 'running' AND lease IS NULL", run, now)
	return err
}

// Send keeps an event for the next step that waits for it.
func (s *Store) Send(ctx context.Context, project, id uuid.UUID, name string, data json.RawMessage) error {
	return pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		r, err := one(ctx, tx, "SELECT "+columns+" FROM runs WHERE project = $1 AND id = $2 FOR UPDATE", project, id)
		switch {
		case err != nil:
			return err
		case r.FinishedAt != nil:
			return ErrFinished
		case r.Workflow != nil:
			return ErrStep
		case r.Plan == nil && r.Attempts > 0: // before its first attempt nobody knows
			return ErrPlain
		}
		var n int
		if err := tx.QueryRow(ctx, "SELECT count(*) FROM events WHERE run = $1", id).Scan(&n); err != nil {
			return err
		}
		if n >= maxEvents {
			return ErrEvents
		}
		if _, err := tx.Exec(ctx, "INSERT INTO events (run, name, data) VALUES ($1, $2, $3)", id, name, data); err != nil {
			return err
		}
		return wake(ctx, tx, id, s.now())
	})
}

// Steps returns those of a workflow, in the order they began.
func (s *Store) Steps(ctx context.Context, run uuid.UUID) ([]Step, error) {
	return steps(ctx, s.Pool, run)
}
