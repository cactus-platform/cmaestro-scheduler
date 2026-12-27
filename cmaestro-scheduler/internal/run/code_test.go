package run

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
	"github.com/cactus-platform/cmaestro-scheduler/internal/workflow"
)

// script is a workflow that asks for its steps in order, each after the one before.
// It is what a library does with a function.
func script(limits cactus.Limits, functions map[string]cactus.Outcome, steps ...cactus.NewStep) *api {
	a := serving(nil, limits, functions)
	others := a.do
	a.do = func(ctx context.Context, c cactus.Call) (cactus.Outcome, error) {
		if c.Function != "order" {
			return others(ctx, c)
		}
		out := cactus.Outcome{Outcome: cactus.Done, Status: 200, Function: "order", Workflow: &cactus.Workflow{Code: true}, Release: "r1", Limits: &limits,
			Policy: &cactus.Policy{Retries: 3, OnError: []cactus.Destination{{Function: "alert"}}}}
		for _, s := range steps {
			at := slices.IndexFunc(c.Steps, func(p cactus.PastStep) bool { return p.Name == s.Name })
			if at < 0 {
				out.Outcome, out.Steps = cactus.Suspended, []cactus.NewStep{s}
				return out, nil
			}
			if p := c.Steps[at]; p.State == store.Running {
				out.Outcome = cactus.Suspended
				return out, nil
			} else if p.State == store.Failure {
				out.Outcome, out.Status, out.Error = cactus.Never, 500, p.Error
				return out, nil
			}
		}
		out.Result = json.RawMessage(`"end"`)
		return out, nil
	}
	return a
}

func call(name string) cactus.NewStep {
	return cactus.NewStep{Name: name, Kind: "call", Target: name, Input: json.RawMessage(`{"for":"` + name + `"}`)}
}

func TestCode(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	a := script(cactus.Limits{WorkflowTimeout: 30 * 24 * time.Hour}, nil, call("charge"), cactus.NewStep{Name: "ok", Kind: "wait", Target: "approval", Timeout: 3600},
		cactus.NewStep{Name: "night", Kind: "sleep", Timeout: 36000}, call("ship"))
	id := w.add(store.Run{Function: "order", Input: json.RawMessage(`{"id":"o1"}`)})
	w.settle(a)
	r, h := w.get(id)
	if r.State != store.Running || r.Release != "r1" || len(h) != 0 || w.states(id) != "charge:succeeded ok:running" {
		t.Fatalf("%+v %v %s", r, h, w.states(id))
	}
	if err := w.store.Send(ctx, w.project, id, "approval", json.RawMessage(`{"by":"ada"}`)); err != nil {
		t.Fatal(err)
	}
	w.settle(a)
	w.later(11 * time.Hour)
	w.settle(a)
	r, h = w.get(id)
	if r.State != store.Succeeded || string(r.Result) != `"end"` || len(h) != 1 || h[0].Number != 1 || w.states(id) != "charge:succeeded ok:succeeded night:succeeded ship:succeeded" {
		t.Fatalf("%+v %v %s", r, h, w.states(id))
	}
	last := a.calls[len(a.calls)-1]
	if last.Release != "r1" || string(last.Input) != `{"id": "o1"}` || last.Attempt != 1 || len(last.Steps) != 4 || string(last.Steps[1].Result) != `{"by": "ada"}` || last.Steps[1].Target != "approval" {
		t.Fatalf("%+v", last)
	}
	if n := strings.Count(a.names(), "charge") + strings.Count(a.names(), "ship"); n != 2 {
		t.Fatal(a.names())
	}
}

func TestCodeFails(t *testing.T) {
	w := newWorld(t)
	a := script(cactus.Limits{}, map[string]cactus.Outcome{"ship": broken}, call("charge"), call("ship"))
	id := w.add(store.Run{Function: "order"})
	w.settle(a)
	if r, _ := w.get(id); r.State != store.Failure || r.ErrorCode != "handler_error" || a.calls[len(a.calls)-1].Function != "alert" {
		t.Fatalf("%+v", r)
	}

	// The retries of a step are those of its function, unless the workflow says otherwise.
	flaky := broken
	flaky.Policy = &cactus.Policy{Retries: 1, OnError: []cactus.Destination{{Function: "not this"}}}
	never := 0
	for want, step := range map[int]cactus.NewStep{2: call("ship"), 1: {Name: "ship", Kind: "call", Target: "ship", Retries: &never}} {
		a := script(cactus.Limits{}, map[string]cactus.Outcome{"ship": flaky}, step)
		w.add(store.Run{Function: "order"})
		w.settle(a)
		w.later(time.Minute)
		w.settle(a)
		if n := strings.Count(a.names(), "ship"); n != want || strings.Contains(a.names(), "not this") {
			t.Errorf("%d attempts, want %d: %s", n, want, a.names())
		}
	}

	for want, steps := range map[string][]cactus.NewStep{
		"replay_mismatch":    {{Name: "", Kind: "call", Target: "a"}},
		"invalid_step":       {{Name: "a", Kind: "dance"}},
		"workflow_max_steps": {call("a"), call("b"), call("c")},
	} {
		id := w.add(store.Run{Function: "order"})
		w.settle(script(cactus.Limits{Steps: 2}, nil, steps...))
		if r, _ := w.get(id); r.State != store.Failure || r.ErrorCode != want {
			t.Errorf("%s: %+v", want, r)
		}
	}
	stuck := workflow.Ask(store.Run{Plan: &store.Plan{}}, nil, nil, nil, w.now())
	if stuck.End == nil || stuck.End.ErrorCode != "replay_mismatch" {
		t.Error("one that waits for nothing would wait for ever")
	}
}

// Errors of the workflow itself use its retries, and it goes on after the last step.
func TestCodeIsTriedAgain(t *testing.T) {
	w := newWorld(t)
	a := script(cactus.Limits{}, nil, call("a"), call("b"))
	fine, n := a.do, 0
	a.do = func(ctx context.Context, c cactus.Call) (cactus.Outcome, error) {
		if n++; c.Function == "order" && n%2 == 0 {
			out := broken
			out.Workflow, out.Release, out.Policy = &cactus.Workflow{Code: true}, "r1", &cactus.Policy{Retries: 1}
			return out, nil
		}
		return fine(ctx, c)
	}
	id := w.add(store.Run{Function: "order"})
	for range 10 {
		w.settle(a)
		w.later(time.Minute)
	}
	if r, _ := w.get(id); r.State != store.Succeeded || strings.Count(a.names(), "a") != 1 || strings.Count(a.names(), "b") != 1 {
		t.Fatalf("%+v %s", r, a.names())
	}
}

// Whatever a crash interrupts, the workflow gets to the same end, and no step is asked
// for twice.
func TestCodeCrashes(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	for seed := range uint64(20) {
		rnd := rand.New(rand.NewPCG(seed, 1))
		a := script(cactus.Limits{}, nil, call("a"), cactus.NewStep{Name: "s", Kind: "sleep", Timeout: 1}, call("b"), call("c"))
		id := w.add(store.Run{Function: "order"})
		r := &Runner{Store: w.store, API: a, Lease: time.Minute}
		for i := 0; ; i++ {
			if run, _ := w.get(id); run.FinishedAt != nil {
				if run.State != store.Succeeded || w.states(id) != "a:succeeded s:succeeded b:succeeded c:succeeded" {
					t.Fatalf("seed %d: %+v %s", seed, run, w.states(id))
				}
				break
			}
			if i > 200 {
				t.Fatal("it never ends")
			}
			if err := w.store.Expire(ctx); err != nil {
				t.Fatal(err)
			}
			claimed, err := w.store.Claim(ctx, 100, 100, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range claimed {
				switch {
				case c.Unknowns >= MaxUnknown-1 || rnd.IntN(3) > 0:
					r.one(ctx, c)
				case rnd.IntN(2) == 0: // the function ran, and the answer was lost
					if call, _, ok := r.request(ctx, c); ok {
						_, _ = a.Execute(ctx, *call)
					}
				}
			}
			w.later(2 * time.Minute)
		}
		if list, _ := w.store.List(ctx, store.Query{Project: w.project, Function: "a", Limit: 100}); len(list) != int(seed)+1 {
			t.Fatalf("seed %d: %d runs of a", seed, len(list))
		}
	}
}

// A step can end while the function still runs, and decides without knowing.
func TestCodeMissesNothing(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	a := script(cactus.Limits{}, nil, cactus.NewStep{Name: "x", Kind: "wait", Target: "x"})
	id := w.add(store.Run{Function: "order"})
	w.settle(a)
	w.store.Send(ctx, w.project, id, "y", nil) // which only wakes it
	slow := a.do
	a.do = func(ctx context.Context, c cactus.Call) (cactus.Outcome, error) {
		if err := w.store.Send(ctx, w.project, id, "x", nil); err != nil && err != store.ErrFinished {
			t.Error(err)
		}
		return slow(ctx, c)
	}
	w.settle(a)
	if r, _ := w.get(id); r.State != store.Succeeded {
		t.Fatalf("%+v %s", r, w.states(id))
	}
}
