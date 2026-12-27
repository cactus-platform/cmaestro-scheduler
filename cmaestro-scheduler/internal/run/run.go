// Package run executes Runs, and decides what follows from the result.
package run

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
	"github.com/cactus-platform/cmaestro-scheduler/internal/workflow"
)

const (
	// MaxUnknown is how often a Run is tried again when nobody knows how it went.
	MaxUnknown = 3

	firstRetry = 10 * time.Second
	lastRetry  = time.Hour
	firstWait  = time.Second
	lastWait   = time.Minute
	// maxWaits is how often a Run may find everything busy in a row: about a day.
	maxWaits = 24 * 60
)

// Runner claims Runs that are due and has the API execute them.
type Runner struct {
	Store *store.Store
	API   interface {
		Execute(ctx context.Context, call cactus.Call) (cactus.Outcome, error)
	}
	Workers, PerProject int
	Keep                time.Duration
	// Lease is how long a Run stays with a scheduler that does not answer any more.
	// It is renewed all the time. One minute when zero.
	Lease time.Duration
	// Idle is how long to wait when nothing is due. One second when zero.
	Idle time.Duration

	// again tells that a workflow may go on, which need not wait for Idle.
	again chan struct{}
}

// Run works until ctx ends. Then it lets the calls that run go on for grace, and
// leaves the others to be tried again.
func (r *Runner) Run(ctx context.Context, grace time.Duration) {
	if r.Lease == 0 {
		r.Lease = time.Minute
	}
	if r.Idle == 0 {
		r.Idle = time.Second
	}
	r.again = make(chan struct{}, 1)
	calls, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	go r.clean(ctx)

	var wg sync.WaitGroup
	free := make(chan struct{}, r.Workers)
	for ctx.Err() == nil {
		if err := r.Store.Expire(ctx); err != nil && ctx.Err() == nil {
			log.Printf("run: taking back lost runs: %v", err)
		}
		n := 0
		if room := cap(free) - len(free); room > 0 {
			claimed, err := r.Store.Claim(ctx, room, r.PerProject, r.Lease)
			if err != nil && ctx.Err() == nil {
				log.Printf("run: claiming: %v", err)
			}
			n = len(claimed)
			for _, c := range claimed {
				free <- struct{}{}
				wg.Go(func() {
					defer func() { <-free }()
					r.one(calls, c)
				})
			}
		}
		if n == 0 {
			select {
			case <-ctx.Done():
			case <-r.again:
			case <-time.After(r.Idle):
			}
		}
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(grace):
		stop()
		<-done
	}
}

func (r *Runner) clean(ctx context.Context) {
	for {
		if err := r.Store.Clean(ctx, r.Keep); err != nil && ctx.Err() == nil {
			log.Printf("run: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Hour):
		}
	}
}

var errCanceled = errors.New("run: canceled")

// one executes a Run once.
func (r *Runner) one(ctx context.Context, run store.Run) {
	call, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	go func() {
		for {
			select {
			case <-call.Done():
				return
			case <-time.After(r.Lease / 4):
			}
			canceling, err := r.Store.Renew(call, run, r.Lease)
			if errors.Is(err, store.ErrLost) {
				stop(store.ErrLost)
			} else if canceling {
				stop(errCanceled)
			}
		}
	}()

	var c store.Change
	switch {
	case run.Deadline != nil && !r.now().Before(*run.Deadline):
		c = r.finish(run, store.Failure, store.Change{ErrorCode: "workflow_timeout", Quiet: true,
			Error: fmt.Sprintf("the workflow took more than %s (workflow.timeout)", run.Plan.Limits.WorkflowTimeout)}, nil)
	case run.Unknowns > MaxUnknown:
		c = r.finish(run, store.Failure, store.Change{ErrorCode: "result_unknown", Error: fmt.Sprintf("the result was lost %d times", run.Unknowns)}, nil)
		c.Attempt = store.Attempt{Outcome: cactus.Never, ErrorCode: c.ErrorCode, Error: c.Error}
	case run.Plan != nil && !run.Plan.Workflow.Code:
		r.save(ctx, run, func(ctx context.Context) error { return r.advance(ctx, run) })
		return
	default:
		request, past, ok := r.request(call, run)
		if !ok {
			return // it is tried again when its lease ends
		}
		if request == nil {
			c = r.finish(run, store.Failure, store.Change{ErrorCode: "workflow_too_large", Quiet: true,
				Error: fmt.Sprintf("the results of the steps have more than %d MiB together", maxHistory>>20)}, nil)
			break
		}
		out, err := r.API.Execute(call, *request)
		cause := context.Cause(call)
		switch {
		case errors.Is(cause, store.ErrLost):
			log.Printf("run: %s was taken over by another scheduler", run.ID)
			return
		case err != nil && errors.Is(cause, errCanceled):
			c = store.Change{State: store.Canceled, Attempt: store.Attempt{Outcome: "canceled"}}
		case err == nil && out.Outcome == cactus.Begins && out.Workflow != nil && run.Workflow == nil:
			run = r.begin(run, out)
			r.save(ctx, run, func(ctx context.Context) error {
				if err := r.Store.Begin(ctx, run); err != nil {
					return err
				}
				return r.advance(ctx, run)
			})
			return
		case err == nil && out.Workflow != nil && out.Workflow.Code && out.Outcome != cactus.Busy && run.Workflow == nil:
			fresh := run.Plan == nil
			if fresh {
				run = r.begin(run, out)
			}
			r.save(ctx, run, func(ctx context.Context) error {
				if fresh {
					if err := r.Store.Begin(ctx, run); err != nil {
						return err
					}
				}
				if out.Outcome == cactus.Suspended {
					return r.suspend(ctx, run, past, out.Steps)
				}
				return r.Store.Finish(ctx, run, r.decide(run, out, nil))
			})
			return
		default:
			c = r.decide(run, out, err)
		}
	}
	r.save(ctx, run, func(ctx context.Context) error { return r.Store.Finish(ctx, run, c) })
}

// begin makes a workflow of a Run: from now on it has the plan, the release and the
// limits of this moment.
func (r *Runner) begin(run store.Run, out cactus.Outcome) store.Run {
	run.Plan, run.Release = &store.Plan{Workflow: *out.Workflow}, out.Release
	if out.Function != "" {
		run.Function = out.Function // that a queue led to
	}
	if out.Policy != nil {
		run.Policy = *out.Policy
	}
	if out.Limits != nil {
		run.Plan.Limits = *out.Limits
	}
	if d := run.Plan.Limits.WorkflowTimeout; d > 0 {
		end := r.now().Add(d)
		run.Deadline = &end
	}
	return run
}

// maxHistory is how large the results of a workflow that is code may be together: it gets
// all of them every time.
const maxHistory = 16 << 20

// request is the call of a Run, with what a workflow that is code did so far. It is nil
// when that is too much.
func (r *Runner) request(ctx context.Context, run store.Run) (c *cactus.Call, past []store.Step, ok bool) {
	call := callOf(run)
	if run.Plan == nil {
		return &call, nil, true
	}
	past, err := r.Store.History(ctx, run)
	if err != nil {
		log.Printf("run: %s: reading its steps: %v", run.ID, err)
		return nil, nil, false
	}
	size := 0
	for _, s := range past {
		size += len(s.Result)
		p := cactus.PastStep{Name: s.Name, Kind: s.Kind, Target: cmp.Or(s.Function, s.Event), State: s.State, Result: s.Result}
		if s.State == store.Failure {
			p.Error = &cactus.Error{Code: s.ErrorCode, Message: s.Error}
		}
		call.Steps = append(call.Steps, p)
	}
	if size > maxHistory {
		return nil, past, true
	}
	return &call, past, true
}

// suspend begins the steps that a workflow asks for, and lets it wait for them.
func (r *Runner) suspend(ctx context.Context, run store.Run, past []store.Step, asked []cactus.NewStep) error {
	return r.Store.Advance(ctx, run, store.Finished(past), func(steps []store.Step) (store.Progress, error) {
		p := workflow.Ask(run, past, steps, asked, r.now())
		asked = nil // once
		if p.End != nil {
			end := r.finish(run, p.End.State, *p.End, nil)
			p.End = &end
		}
		return p, nil
	})
}

// advance goes on with the steps of a workflow.
func (r *Runner) advance(ctx context.Context, run store.Run) error {
	return r.Store.Advance(ctx, run, 0, func(steps []store.Step) (store.Progress, error) {
		p, err := workflow.Next(run, steps, r.now())
		if err == nil && p.End != nil {
			end := r.finish(run, p.End.State, *p.End, nil)
			p.End = &end
		}
		return p, err
	})
}

// save keeps the result of a Run, even while this scheduler stops.
func (r *Runner) save(ctx context.Context, run store.Run, do func(ctx context.Context) error) {
	defer func() {
		if run.Workflow == nil && run.Plan == nil {
			return
		}
		select {
		case r.again <- struct{}{}:
		default:
		}
	}()
	for wait := 100 * time.Millisecond; ; wait *= 2 {
		save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		err := do(save)
		cancel()
		if err == nil {
			return
		}
		log.Printf("run: %s: keeping its result: %v", run.ID, err)
		if errors.Is(err, store.ErrLost) || wait > 10*time.Second || ctx.Err() != nil {
			return // it is tried again when its lease ends
		}
		time.Sleep(wait)
	}
}

func callOf(r store.Run) cactus.Call {
	return cactus.Call{
		Run: r.ID, Project: r.Project, Environment: r.Environment, Kind: r.Kind, Function: r.Function, Queue: r.Queue, Trigger: r.Trigger, Creator: r.Creator,
		Input: r.Input, Attempt: r.Tries, ScheduledAt: r.ScheduledAt, Root: r.Root, Depth: r.Depth, Since: r.Since, Release: r.Release,
	}
}

// decide says what follows from an answer.
func (r *Runner) decide(run store.Run, out cactus.Outcome, err error) store.Change {
	now := r.now()
	if err != nil {
		if run.Unknowns >= MaxUnknown {
			c := r.finish(run, store.Failure, store.Change{ErrorCode: "result_unknown", Error: fmt.Sprintf("the result was lost %d times", run.Unknowns+1), Unknown: true}, nil)
			c.Attempt = store.Attempt{Outcome: "unknown", Error: err.Error()}
			return c
		}
		return store.Change{State: store.Waiting, Unknown: true, DueAt: now.Add(wait(firstWait, lastWait, run.Unknowns)), Attempt: store.Attempt{Outcome: "unknown", Error: err.Error()}}
	}
	if run.Workflow != nil { // the workflow says how often to try, and what follows
		if out.Policy != nil && run.Policy.Retries == workflow.AsDeclared {
			out.Policy = &cactus.Policy{Retries: out.Policy.Retries}
		} else {
			out.Policy = nil
		}
		if out.Outcome == cactus.Begins {
			out.Outcome, out.Error = cactus.Never, &cactus.Error{Code: "workflow_as_step", Message: "a workflow cannot be a step of another one"}
		}
	}
	c := store.Change{Attempt: store.Attempt{Outcome: out.Outcome, Status: out.Status, Invocation: out.Invocation}, Policy: out.Policy, Function: out.Function}
	if out.Error != nil {
		c.ErrorCode, c.Error = out.Error.Code, out.Error.Message
		c.Attempt.ErrorCode, c.Attempt.Error = c.ErrorCode, c.Error
	}
	policy := run.Policy
	if out.Policy != nil {
		policy = *out.Policy
	}
	switch out.Outcome {
	case cactus.Done:
		c.Used, c.Result = true, out.Result
		return r.finish(run, store.Succeeded, c, out.Limits)
	case cactus.Busy:
		if run.Waits >= maxWaits {
			break // the last reason says why
		}
		c.Waited, c.State, c.DueAt = true, store.Waiting, now.Add(wait(firstWait, lastWait, run.Waits))
		return c
	case cactus.Failed:
		c.Used = true
		if run.Attempts < policy.Retries {
			c.State, c.DueAt = store.Waiting, now.Add(wait(firstRetry, lastRetry, run.Attempts))
			return c
		}
	}
	return r.finish(run, store.Failure, c, out.Limits)
}

func (r *Runner) now() time.Time {
	if r.Store != nil && r.Store.Now != nil {
		return r.Store.Now()
	}
	return time.Now()
}

// wait doubles with every try. A bit of chance keeps many Runs that failed together
// from coming back together.
func wait(first, last time.Duration, tries int) time.Duration {
	d := min(last, first<<min(tries, 20))
	return d*9/10 + rand.N(d/5+1)
}

// finish ends a Run and begins those that its destinations ask for.
func (r *Runner) finish(run store.Run, state string, c store.Change, limits *cactus.Limits) store.Change {
	c.State = state
	policy := run.Policy
	if c.Policy != nil {
		policy = *c.Policy
	}
	function := run.Function
	if c.Function != "" {
		function = c.Function
	}
	to, input := policy.OnSuccess, workflow.Input(c.Result)
	if state == store.Failure {
		to, input = policy.OnError, onError(run, function, c)
	}
	if limits != nil {
		c.Total = limits.Total
	}
	now, since := r.now(), run.Since
	if run.Plan != nil {
		limits, c.Total = &run.Plan.Limits, run.Plan.Limits.Total
		since = now // a workflow may wait for days, which is not going on and on
	}
	for i, d := range to {
		next := store.Run{
			// The same id whenever this is decided again.
			ID: uuid.NewSHA1(run.ID, fmt.Appendf(nil, "%s %d", state, i)), Project: run.Project, Environment: run.Environment,
			Kind: store.KindFunction, Function: d.Function, Queue: d.Queue, Input: input,
			Creator: fmt.Sprintf("%s/%s/%s", run.Project, run.Environment, function),
			Parent:  &run.ID, Root: run.Root, Depth: run.Depth + 1, Since: since,
		}
		if d.Queue != "" {
			next.Kind = store.KindQueue
		}
		if limits != nil {
			// It fails without calling anything else, or this would never end.
			switch {
			case limits.Depth > 0 && next.Depth > limits.Depth:
				next.State, next.ErrorCode, next.Error = store.Failure, "runs_max_depth", fmt.Sprintf("more than %d runs led to one another (runs.max_depth)", limits.Depth)
			case limits.Timeout > 0 && now.Sub(since) > limits.Timeout:
				next.State, next.ErrorCode, next.Error = store.Failure, "runs_timeout", fmt.Sprintf("the runs that led to this one took more than %s (runs.timeout)", limits.Timeout)
			}
			if next.State == store.Failure {
				next.FinishedAt = &now
			}
		}
		c.Next = append(c.Next, next)
	}
	return c
}

func onError(run store.Run, function string, c store.Change) json.RawMessage {
	input := run.Input
	if len(input) == 0 {
		input = json.RawMessage("{}")
	}
	return object(map[string]any{
		"function": function, "run": run.ID, "input": input,
		"error": cactus.Error{Code: c.ErrorCode, Message: c.Error},
	})
}

func object(v map[string]any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil { // made of valid JSON
		panic(err)
	}
	return b
}
