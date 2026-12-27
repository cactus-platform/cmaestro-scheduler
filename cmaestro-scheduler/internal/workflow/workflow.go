// Package workflow decides what a workflow without code does next. It is a function of
// the steps so far, so any scheduler can go on with one, at any time.
package workflow

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

// maxData is the largest input of a step, as of any other Run, and the largest output.
const maxData = 1 << 20

// Input makes the input of a function from a result: its fields, or else the value as "result".
func Input(result json.RawMessage) json.RawMessage {
	if len(result) == 0 {
		return json.RawMessage("{}")
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(result, &fields) == nil {
		if fields == nil {
			return json.RawMessage("{}")
		}
		return result
	}
	b, err := json.Marshal(map[string]json.RawMessage{"result": result})
	if err != nil { // made of valid JSON
		panic(err)
	}
	return b
}

// What became of a step, besides the states that are stored.
const (
	ready     = "ready"
	pending   = "pending"
	unreached = "unreached" // it never runs: another branch was taken
)

// walk is one look at a workflow.
type walk struct {
	run      store.Run
	now      time.Time
	plan     []cactus.Step
	have     map[string]store.Step
	handles  map[string][]string // step -> those whose errors it handles
	fate     map[string]string
	vars     map[string]any
	progress store.Progress
}

// Next says what follows from the steps so far.
func Next(run store.Run, steps []store.Step, now time.Time) (store.Progress, error) {
	w := &walk{run: run, now: now, plan: run.Plan.Workflow.Steps, have: map[string]store.Step{}, handles: map[string][]string{}}
	for _, s := range steps {
		w.have[s.Name] = s
	}
	for _, s := range w.plan {
		if s.OnError != "" {
			w.handles[s.OnError] = append(w.handles[s.OnError], s.Name)
		}
	}
	if err := w.values(steps); err != nil {
		return store.Progress{}, err
	}
	for w.once() {
	}
	return w.progress, nil
}

func (w *walk) values(steps []store.Step) error {
	input, err := decode(w.run.Input)
	if err != nil {
		return err
	}
	results := map[string]any{}
	for _, s := range w.plan {
		results[s.Name] = nil // that did not run
	}
	for _, s := range steps {
		if results[s.Name], err = decode(s.Result); err != nil {
			return err
		}
	}
	w.vars = map[string]any{varInput: input, varSteps: results, varRun: map[string]any{"id": w.run.ID.String()}}
	return nil
}

// once starts what is ready. It says whether that can lead to more right away.
func (w *walk) once() bool {
	w.fate = map[string]string{}
	open := false
	var failed []store.Step
	for _, s := range w.plan {
		switch w.of(s.Name) {
		case store.Running, pending, ready:
			open = true
		case store.Failure:
			if s.OnError == "" {
				failed = append(failed, w.have[s.Name])
			}
		}
	}
	if len(failed) > 0 {
		for _, s := range w.have { // calls go on to their end, but no wait is worth it any more
			if s.State == store.Running && s.Kind == store.StepCall {
				return false
			}
		}
		slices.SortFunc(failed, func(a, b store.Step) int { return a.FinishedAt.Compare(*b.FinishedAt) })
		w.fail(failed[0].ErrorCode, fmt.Sprintf("step %s: %s", failed[0].Name, failed[0].Error))
		return false
	}
	if !open {
		w.succeed()
		return false
	}
	more := false
	for _, s := range w.plan {
		if w.of(s.Name) != ready {
			continue
		}
		if most := w.run.Plan.Limits.Steps; most > 0 && len(w.have) >= most {
			w.fail("workflow_max_steps", fmt.Sprintf("the workflow has more than %d steps (workflow.max_steps)", most))
			return false
		}
		x := w.start(s)
		w.have[s.Name] = x
		w.progress.Steps = append(w.progress.Steps, x)
		more = more || x.State != store.Running
	}
	return more
}

// of returns what became of a step.
func (w *walk) of(name string) string {
	if f := w.fate[name]; f != "" {
		return f
	}
	f := w.think(name)
	w.fate[name] = f
	return f
}

func (w *walk) think(name string) string {
	if s, ok := w.have[name]; ok {
		return s.State
	}
	if from := w.handles[name]; len(from) > 0 {
		f := unreached
		for _, x := range from {
			switch w.of(x) {
			case store.Failure:
				return ready
			case pending, ready, store.Running:
				f = pending
			}
		}
		return f
	}
	at := slices.IndexFunc(w.plan, func(s cactus.Step) bool { return s.Name == name })
	f := ready
	for _, x := range w.plan[at].After {
		switch w.of(x) {
		case unreached, store.Failure, store.Canceled:
			return unreached
		case pending, ready, store.Running:
			f = pending
		}
	}
	return f
}

// start begins a step, or ends it at once.
func (w *walk) start(s cactus.Step) store.Step {
	x := store.Step{Name: s.Name, Kind: store.StepCall, State: store.Running, Function: s.Call, StartedAt: w.now}
	end := func(state, code string, err error) store.Step {
		x.State, x.FinishedAt = state, &w.now
		if err != nil {
			x.ErrorCode, x.Error = code, err.Error()
		}
		return x
	}
	if s.WaitFor != nil {
		x.Kind, x.Event = store.StepWait, s.WaitFor.Event
	}

	delete(w.vars, varError)
	for _, from := range w.handles[s.Name] {
		if f, ok := w.have[from]; ok && f.State == store.Failure {
			w.vars[varError] = map[string]any{"code": f.ErrorCode, "message": f.Error, "step": f.Name}
			break
		}
	}
	if s.If != "" {
		v, err := evaluate(s.If, w.vars)
		yes, ok := v.(bool)
		if err == nil && !ok {
			err = fmt.Errorf("%s is not true or false", s.If)
		}
		if err != nil {
			return end(store.Failure, "expression_error", fmt.Errorf("if: %w", err))
		}
		if !yes {
			return end(store.Skipped, "", nil)
		}
	}
	if s.WaitFor != nil {
		if s.WaitFor.Timeout != "" {
			d, err := time.ParseDuration(s.WaitFor.Timeout)
			if err != nil {
				return end(store.Failure, "invalid_workflow", err)
			}
			until := w.now.Add(d)
			x.Until = &until
		}
		return x
	}

	input := w.run.Input
	if s.Input != nil {
		var err error
		if input, err = w.filled(s.Input); err != nil {
			return end(store.Failure, "expression_error", fmt.Errorf("input: %w", err))
		}
	}
	input = Input(input)
	if len(input) > maxData {
		return end(store.Failure, "input_too_large", fmt.Errorf("the input is larger than %d bytes", maxData))
	}
	retries := 0
	if s.Retries != nil {
		retries = *s.Retries
	}
	call := Call(w.run, s.Name, s.Call, input, retries, w.now)
	x.Child = &call.ID
	w.progress.Calls = append(w.progress.Calls, call)
	return x
}

// Call is the Run of a step. It acts as the workflow, in the release that it began with.
func Call(run store.Run, step, function string, input json.RawMessage, retries int, now time.Time) store.Run {
	return store.Run{
		ID:      uuid.NewSHA1(run.ID, []byte("step "+step)), // the same whenever this is decided again
		Project: run.Project, Environment: run.Environment, Kind: store.KindStep, Function: function, Input: input,
		Policy: cactus.Policy{Retries: retries}, Creator: fmt.Sprintf("%s/%s/%s", run.Project, run.Environment, run.Function),
		Parent: &run.ID, Root: run.Root, Depth: run.Depth, Since: now, Workflow: &run.ID, Step: step, Release: run.Release,
	}
}

func (w *walk) filled(raw json.RawMessage) (json.RawMessage, error) {
	v, err := decode(raw)
	if err != nil {
		return nil, err
	}
	if v, err = fill(v, w.vars); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func (w *walk) succeed() {
	var out json.RawMessage
	if raw := w.run.Plan.Workflow.Output; len(raw) > 0 {
		delete(w.vars, varError)
		var err error
		if out, err = w.filled(raw); err != nil {
			w.fail("expression_error", "output: "+err.Error())
			return
		}
		if len(out) > maxData {
			w.fail("output_too_large", fmt.Sprintf("the output is larger than %d bytes", maxData))
			return
		}
	}
	w.progress.End = &store.Change{State: store.Succeeded, Result: out}
}

func (w *walk) fail(code, message string) {
	w.progress.End = &store.Change{State: store.Failure, ErrorCode: code, Error: message}
}
