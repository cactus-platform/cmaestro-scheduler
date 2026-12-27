package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

func yaml(t *testing.T, s string) *cactus.Workflow {
	t.Helper()
	var w cactus.Workflow
	if err := json.Unmarshal([]byte(s), &w); err != nil {
		t.Fatal(err)
	}
	return &w
}

// serving answers for one workflow, "order", and for functions by name. One that is not
// among them returns its input.
func serving(w *cactus.Workflow, limits cactus.Limits, functions map[string]cactus.Outcome) *api {
	return &api{do: func(_ context.Context, c cactus.Call) (cactus.Outcome, error) {
		if c.Function == "order" {
			return cactus.Outcome{Outcome: cactus.Begins, Function: "order", Workflow: w, Release: "r1", Limits: &limits,
				Policy: &cactus.Policy{OnSuccess: []cactus.Destination{{Function: "after"}}, OnError: []cactus.Destination{{Function: "alert"}}}}, nil
		}
		if out, ok := functions[c.Function]; ok {
			return out, nil
		}
		if c.Kind != store.KindStep {
			return cactus.Outcome{Outcome: cactus.Done}, nil
		}
		return cactus.Outcome{Outcome: cactus.Done, Status: 200, Result: c.Input, Policy: &cactus.Policy{Retries: 9, OnSuccess: []cactus.Destination{{Function: "not this"}}}}, nil
	}}
}

// settle works until nothing is due.
func (w *world) settle(a *api) {
	w.Helper()
	for range 50 {
		if w.step(a) == 0 {
			return
		}
	}
	w.Fatal("it never ends")
}

func (a *api) names() string {
	var out []string
	for _, c := range a.calls {
		out = append(out, c.Function)
	}
	return strings.Join(out, " ")
}

func (w *world) states(id uuid.UUID) string {
	w.Helper()
	steps, err := w.store.Steps(context.Background(), id)
	if err != nil {
		w.Fatal(err)
	}
	var out []string
	for _, s := range steps {
		out = append(out, s.Name+":"+s.State)
	}
	return strings.Join(out, " ")
}

const order = `{"steps": [
	{"name": "charge", "call": "charge", "input": {"id": "${input.id}"}, "retries": 1},
	{"name": "approval", "after": ["charge"], "if": "input.amount > 1000", "wait_for": {"event": "approval", "timeout": "72h"}},
	{"name": "ship", "after": ["approval"], "call": "ship", "input": {"to": "${steps.charge.id}", "by": "${steps.approval == null ? 'nobody' : steps.approval.by}"}, "on_error": "refund"},
	{"name": "refund", "call": "refund", "input": {"why": "${error.message}", "step": "${error.step}"}},
	{"name": "mail", "after": ["ship"], "call": "mail"}
], "output": {"shipped": "${steps.ship}"}}`

func TestWorkflow(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	a := serving(yaml(t, order), cactus.Limits{WorkflowTimeout: 30 * 24 * time.Hour, Steps: 100}, nil)
	id := w.add(store.Run{Function: "order", Input: json.RawMessage(`{"id":"o1","amount":2000}`)})
	w.settle(a)
	r, history := w.get(id)
	if r.State != store.Running || r.Release != "r1" || len(history) != 0 || r.Tries != 0 || w.states(id) != "charge:succeeded approval:running" {
		t.Fatalf("%+v %v %s", r, history, w.states(id))
	}
	if c := a.calls[1]; c.Kind != store.KindStep || c.Release != "r1" || c.Root != id || c.Depth != 0 || c.Creator != fmt.Sprintf("%s/prod/order", w.project) || string(c.Input) != `{"id": "o1"}` {
		t.Fatalf("%+v %s", c, c.Input)
	}
	// Nothing holds it while it waits: neither a lease nor room of the project.
	w.later(48 * time.Hour)
	if n := w.step(a); n != 0 {
		t.Fatalf("%d runs were due", n)
	}
	other := w.add(store.Run{})
	if got, _ := w.store.Claim(ctx, 10, 1, time.Minute); len(got) != 1 || got[0].ID != other {
		t.Fatal(got)
	}
	if err := w.store.Send(ctx, w.project, id, "other", nil); err != nil {
		t.Fatal(err)
	}
	w.step(a)
	if err := w.store.Send(ctx, w.project, id, "approval", json.RawMessage(`{"by":"ada"}`)); err != nil {
		t.Fatal(err)
	}
	w.settle(a)
	r, _ = w.get(id)
	if r.State != store.Succeeded || string(r.Result) != `{"shipped": {"by": "ada", "to": "o1"}}` || w.states(id) != "charge:succeeded approval:succeeded ship:succeeded mail:succeeded" {
		t.Fatalf("%+v %s %s", r, r.Result, w.states(id))
	}
	last := a.calls[len(a.calls)-1]
	if last.Function != "after" || last.Depth != 1 || !strings.Contains(string(last.Input), "shipped") || !last.Since.Equal(w.now()) {
		t.Fatalf("%+v", last)
	}
	if err := w.store.Send(ctx, w.project, id, "approval", nil); err != store.ErrFinished {
		t.Fatal(err)
	}

	list, _ := w.store.List(ctx, store.Query{Project: w.project, Limit: 100})
	ships, _ := w.store.List(ctx, store.Query{Project: w.project, Function: "ship", Limit: 100})
	if len(list) != 3 || len(ships) != 1 {
		t.Fatalf("steps are listed for their function only: %d %d", len(list), len(ships))
	}
	if err := w.store.Restart(ctx, w.project, ships[0].ID, uuid.New()); err != store.ErrStep {
		t.Fatal(err)
	}
	again := uuid.New()
	if err := w.store.Restart(ctx, w.project, id, again); err != nil {
		t.Fatal(err)
	}
	if r, _ := w.get(again); r.Release != "" || r.Plan != nil {
		t.Fatalf("it begins anew, with the release of today: %+v", r)
	}
	w.later(31 * 24 * time.Hour)
	if err := w.store.Clean(ctx, 30*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.store.Get(ctx, w.project, ships[0].ID); err != store.ErrNotFound {
		t.Fatal("steps go with their workflow", err)
	}
}

func TestWorkflowSkipsAndHandlesErrors(t *testing.T) {
	w := newWorld(t)
	a := serving(yaml(t, order), cactus.Limits{}, map[string]cactus.Outcome{"ship": broken})
	id := w.add(store.Run{Function: "order", Input: json.RawMessage(`{"id":"o1","amount":5}`)})
	w.settle(a)
	r, _ := w.get(id)
	if r.State != store.Succeeded || w.states(id) != "charge:succeeded approval:skipped ship:failed refund:succeeded" || string(r.Result) != `{"shipped": null}` {
		t.Fatalf("%+v %s", r, w.states(id))
	}
	if c := a.calls[3]; c.Function != "refund" || string(c.Input) != `{"why": "no", "step": "ship"}` {
		t.Fatalf("%s %s", c.Function, c.Input)
	}
}

func TestWorkflowFails(t *testing.T) {
	w := newWorld(t)
	two := `{"steps": [{"name": "a", "call": "a", "retries": 1}, {"name": "b", "call": "b"}, {"name": "c", "after": ["b"], "call": "c"}, {"name": "d", "wait_for": {"event": "x"}}]}`
	a := serving(yaml(t, two), cactus.Limits{}, map[string]cactus.Outcome{"b": broken})
	id := w.add(store.Run{Function: "order"})
	w.step(a) // begins
	claimed, _ := w.store.Claim(context.Background(), 1, 10, time.Minute)
	r := &Runner{Store: w.store, API: serving(nil, cactus.Limits{}, map[string]cactus.Outcome{"a": broken, "b": broken}), Lease: time.Minute}
	if claimed[0].Function != "a" {
		claimed2, _ := w.store.Claim(context.Background(), 1, 10, time.Minute)
		r.one(context.Background(), claimed[0])
		claimed = claimed2
	} else {
		w.step(a)
	}
	w.step(a)
	if run, _ := w.get(id); run.State != store.Running {
		t.Fatal("a call that runs may end first", w.states(id))
	}
	r.one(context.Background(), claimed[0])
	if run, _ := w.get(id); run.State != store.Running {
		t.Fatal("and be tried again")
	}
	w.later(time.Minute)
	w.settle(a)
	run, _ := w.get(id)
	if run.State != store.Failure || run.ErrorCode != "handler_error" || run.Error != "step b: no" || w.states(id) != "a:succeeded b:failed d:canceled" {
		t.Fatalf("%+v %s", run, w.states(id))
	}
	if last := a.calls[len(a.calls)-1]; last.Function != "alert" || !strings.Contains(string(last.Input), `"function": "order"`) {
		t.Fatalf("%+v %s", last, last.Input)
	}
}

func TestWorkflowTimes(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	wait := func(step string) *cactus.Workflow {
		return yaml(t, `{"steps": [{"name": "a", "call": "a"}, {"name": "w", "after": ["a"], "wait_for": {"event": "x"`+step+`}}]}`)
	}
	id := w.add(store.Run{Function: "order"})
	early := w.add(store.Run{Function: "order"})
	for range 2 { // before anything ran; one of them is for nobody
		if err := w.store.Send(ctx, w.project, early, "x", json.RawMessage(`1`)); err != nil {
			t.Fatal(err)
		}
	}
	a := serving(wait(`, "timeout": "1h"`), cactus.Limits{}, nil)
	w.settle(a)
	if r, _ := w.get(early); r.State != store.Succeeded || r.Result != nil {
		t.Fatalf("an early event is kept: %+v %s", r, w.states(early))
	}
	w.later(59 * time.Minute)
	w.settle(a)
	if r, _ := w.get(id); r.State != store.Running {
		t.Fatalf("%+v", r)
	}
	w.later(2 * time.Minute)
	w.settle(a)
	if r, _ := w.get(id); r.State != store.Failure || r.ErrorCode != "wait_timeout" {
		t.Fatalf("%+v", r)
	}

	id = w.add(store.Run{Function: "order"})
	a = serving(wait(""), cactus.Limits{WorkflowTimeout: 48 * time.Hour}, nil)
	w.settle(a)
	w.later(47 * time.Hour)
	w.settle(a)
	if r, _ := w.get(id); r.State != store.Running {
		t.Fatalf("%+v", r)
	}
	w.later(2 * time.Hour)
	w.settle(a)
	if r, h := w.get(id); r.State != store.Failure || r.ErrorCode != "workflow_timeout" || len(h) != 0 || w.states(id) != "a:succeeded w:canceled" {
		t.Fatalf("%+v %v %s", r, h, w.states(id))
	}

	id = w.add(store.Run{Function: "order"})
	w.settle(serving(wait(""), cactus.Limits{Steps: 1}, nil))
	if r, _ := w.get(id); r.ErrorCode != "workflow_max_steps" {
		t.Fatalf("%+v", r)
	}
}

func TestWorkflowMistakes(t *testing.T) {
	w := newWorld(t)
	for want, plan := range map[string]string{
		"step a: if: ":    `{"steps": [{"name": "a", "call": "a", "if": "input.no"}]}`,
		"step a: input: ": `{"steps": [{"name": "a", "call": "a", "input": {"x": "${input.no}"}}]}`,
		"output: ":        `{"steps": [{"name": "a", "call": "a"}], "output": "${steps.a.no}"}`,
	} {
		id := w.add(store.Run{Function: "order"})
		w.settle(serving(yaml(t, plan), cactus.Limits{}, nil))
		if r, _ := w.get(id); r.State != store.Failure || r.ErrorCode != "expression_error" || !strings.HasPrefix(r.Error, want) {
			t.Errorf("%s: %+v", want, r)
		}
	}
	id := w.add(store.Run{Function: "order"})
	inner := serving(yaml(t, `{"steps": [{"name": "a", "call": "order"}]}`), cactus.Limits{}, nil)
	w.settle(inner)
	if r, _ := w.get(id); r.ErrorCode != "workflow_as_step" {
		t.Errorf("%+v", r)
	}
	// Every value is an input: those that are no object get a name.
	id = w.add(store.Run{Function: "order"})
	a := serving(yaml(t, `{"steps": [{"name": "a", "call": "a"}, {"name": "b", "after": ["a"], "call": "b", "input": "${steps.a}"}]}`), cactus.Limits{},
		map[string]cactus.Outcome{"a": {Outcome: cactus.Done, Result: json.RawMessage(`[1]`)}})
	w.settle(a)
	if c := a.calls[2]; string(c.Input) != `{"result": [1]}` {
		t.Errorf("%s", c.Input)
	}
}

func TestWorkflowCancel(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	a := serving(yaml(t, `{"steps": [{"name": "a", "call": "a"}, {"name": "b", "call": "b"}, {"name": "w", "wait_for": {"event": "x"}}]}`), cactus.Limits{}, nil)
	id := w.add(store.Run{Function: "order"})
	w.step(a)
	running, _ := w.store.Claim(ctx, 1, 10, time.Minute)
	if err := w.store.Cancel(ctx, w.project, running[0].ID); err != store.ErrStep {
		t.Fatal(err)
	}
	if err := w.store.Cancel(ctx, w.project, id); err != nil {
		t.Fatal(err)
	}
	if w.states(id) != "a:canceled b:canceled w:canceled" || w.step(a) != 0 {
		t.Fatal(w.states(id))
	}
	if canceling, err := w.store.Renew(ctx, running[0], time.Minute); err != nil || !canceling {
		t.Fatal("the one that runs is asked to stop", err)
	}
	if err := w.store.Finish(ctx, running[0], store.Change{State: store.Canceled}); err != nil {
		t.Fatal(err)
	}
	if r, _ := w.get(id); r.State != store.Canceled || w.step(a) != 0 {
		t.Fatalf("%+v", r)
	}
	// One whose scheduler looks at it right now.
	id = w.add(store.Run{Function: "order"})
	w.step(a)
	w.settle(a)
	w.store.Send(ctx, w.project, id, "y", nil)
	busy, _ := w.store.Claim(ctx, 1, 10, time.Minute)
	if err := w.store.Cancel(ctx, w.project, id); err != nil {
		t.Fatal(err)
	}
	(&Runner{Store: w.store, API: a, Lease: time.Minute}).one(ctx, busy[0])
	if r, h := w.get(id); r.State != store.Canceled || len(h) != 0 {
		t.Fatalf("%+v %v", r, h)
	}
}

// A scheduler that dies while it goes on with a workflow leaves nothing half done.
func TestWorkflowCrash(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	a := serving(yaml(t, order), cactus.Limits{}, nil)
	id := w.add(store.Run{Function: "order", Input: json.RawMessage(`{"id":"o1","amount":5}`)})
	for range 40 {
		dead, err := w.store.Claim(ctx, 100, 100, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range dead {
			if d.Plan != nil {
				err := w.store.Advance(ctx, d, 0, func([]store.Step) (store.Progress, error) {
					return store.Progress{}, errors.New("gone")
				})
				if err == nil {
					t.Fatal("that was the crash")
				}
			}
		}
		w.later(2 * time.Minute)
		if w.step(a) == 0 {
			break
		}
	}
	r, _ := w.get(id)
	if r.State != store.Succeeded || w.states(id) != "charge:succeeded approval:skipped ship:succeeded mail:succeeded" || a.names() != "order charge ship mail after" {
		t.Fatalf("%+v %s %s", r, w.states(id), a.names())
	}
	if n := len(a.calls); n != 5 {
		t.Fatal(n)
	}
}
