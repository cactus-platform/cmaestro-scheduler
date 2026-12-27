package run

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store/storetest"
	"github.com/cactus-platform/cmaestro-scheduler/internal/workflow"
)

// api answers with do, and remembers the calls.
type api struct {
	mu    sync.Mutex
	calls []cactus.Call
	do    func(ctx context.Context, c cactus.Call) (cactus.Outcome, error)
}

func (a *api) Execute(ctx context.Context, c cactus.Call) (cactus.Outcome, error) {
	a.mu.Lock()
	a.calls = append(a.calls, c)
	a.mu.Unlock()
	return a.do(ctx, c)
}

func (a *api) count() int { a.mu.Lock(); defer a.mu.Unlock(); return len(a.calls) }

type world struct {
	*testing.T
	store   *store.Store
	project uuid.UUID
	mu      sync.Mutex
	t       time.Time
}

func (w *world) now() time.Time { w.mu.Lock(); defer w.mu.Unlock(); return w.t }
func (w *world) later(d time.Duration) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.t = w.t.Add(d)
}

func newWorld(t *testing.T) *world {
	w := &world{T: t, project: uuid.New(), t: time.Now().Truncate(time.Millisecond)}
	w.store = storetest.Open(t, w.now)
	return w
}

func (w *world) add(r store.Run) uuid.UUID {
	w.Helper()
	r.ID, r.Project, r.Environment = uuid.New(), w.project, "prod"
	if r.Kind == "" {
		r.Kind = store.KindFunction
	}
	if r.Function == "" && r.Queue == "" {
		r.Function = "f"
	}
	if err := w.store.Create(context.Background(), r, 0); err != nil {
		w.Fatal(err)
	}
	return r.ID
}

func (w *world) get(id uuid.UUID) (store.Run, []store.Attempt) {
	w.Helper()
	r, history, err := w.store.Get(context.Background(), w.project, id)
	if err != nil {
		w.Fatal(err)
	}
	return r, history
}

// step executes everything that is due once.
func (w *world) step(a *api) int {
	w.Helper()
	r := &Runner{Store: w.store, API: a, Lease: time.Minute}
	ctx := context.Background()
	if err := w.store.Expire(ctx); err != nil {
		w.Fatal(err)
	}
	claimed, err := w.store.Claim(ctx, 100, 100, time.Minute)
	if err != nil {
		w.Fatal(err)
	}
	for _, c := range claimed {
		r.one(ctx, c)
	}
	return len(claimed)
}

func answers(o ...cactus.Outcome) *api {
	i := 0
	return &api{do: func(context.Context, cactus.Call) (cactus.Outcome, error) {
		out := o[min(i, len(o)-1)]
		i++
		return out, nil
	}}
}

var broken = cactus.Outcome{Outcome: cactus.Failed, Status: 500, Error: &cactus.Error{Code: "handler_error", Message: "no"}}

func TestRetriesAndDestinations(t *testing.T) {
	w := newWorld(t)
	id := w.add(store.Run{Queue: "mail", Kind: store.KindQueue, Input: json.RawMessage(`{"to":"ada"}`)})
	policy := &cactus.Policy{Retries: 2, OnError: []cactus.Destination{{Queue: "alerts"}}, OnSuccess: []cactus.Destination{{Function: "never"}}}
	fail := broken
	fail.Policy, fail.Function = policy, "send"
	busy := cactus.Outcome{Outcome: cactus.Busy, Status: 429, Error: &cactus.Error{Code: "too_many_requests"}}
	a := answers(fail, busy, fail, fail, cactus.Outcome{Outcome: cactus.Done, Status: 200})

	w.step(a)
	if r, _ := w.get(id); r.State != store.Waiting || r.Attempts != 1 || r.DueAt.Sub(w.now()) < 9*time.Second || r.DueAt.Sub(w.now()) > 11*time.Second {
		t.Fatalf("%+v", r)
	}
	if n := w.step(a); n != 0 {
		t.Fatal("it must wait first")
	}
	w.later(11 * time.Second)
	w.step(a)
	if r, history := w.get(id); r.Attempts != 1 || r.State != store.Waiting || r.ErrorCode != "too_many_requests" || len(history) != 1 {
		t.Fatalf("busy uses no attempt: %+v %+v", r, history)
	}
	w.later(2 * time.Second)
	w.step(a)
	if r, _ := w.get(id); r.Attempts != 2 || r.DueAt.Sub(w.now()) < 18*time.Second {
		t.Fatalf("each wait is longer: %+v", r)
	}
	w.later(time.Minute)
	w.step(a)
	r, history := w.get(id)
	if r.State != store.Failure || r.Attempts != 3 || r.Function != "send" || r.ErrorCode != "handler_error" || len(history) != 3 {
		t.Fatalf("%+v %+v", r, history)
	}
	w.step(a)
	last := a.calls[len(a.calls)-1]
	var in struct {
		Function string
		Run      uuid.UUID
		Input    map[string]string
		Error    cactus.Error
	}
	json.Unmarshal(last.Input, &in)
	if last.Queue != "alerts" || last.Depth != 1 || last.Root != id || last.Creator != fmt.Sprintf("%s/prod/send", w.project) ||
		in.Function != "send" || in.Run != id || in.Input["to"] != "ada" || in.Error.Message != "no" {
		t.Fatalf("%+v %s", last, last.Input)
	}
	for _, c := range a.calls[:len(a.calls)-1] {
		if c.Run != id {
			t.Error("the id of a run never changes")
		}
	}

	as := uuid.New()
	if err := w.store.Restart(context.Background(), w.project, id, as); err != nil {
		t.Fatal(err)
	}
	if r, _ := w.get(as); r.State != store.Waiting || string(r.Input) != `{"to": "ada"}` || r.Attempts != 0 || r.Depth != 0 || *r.Parent != id {
		t.Fatalf("%+v", r)
	}
}

func TestInputsOfOnSuccess(t *testing.T) {
	for result, want := range map[string]string{`{"a":1}`: `{"a":1}`, `[1]`: `{"result":[1]}`, `"x"`: `{"result":"x"}`, `null`: `{}`, ``: `{}`} {
		if got := string(workflow.Input(json.RawMessage(result))); got != want {
			t.Errorf("%s: %s", result, got)
		}
	}
}

func TestSomeErrorsAreFinal(t *testing.T) {
	w := newWorld(t)
	id := w.add(store.Run{Policy: cactus.Policy{Retries: 5}})
	w.step(answers(cactus.Outcome{Outcome: cactus.Never, Error: &cactus.Error{Code: "function_gone"}}))
	if r, _ := w.get(id); r.State != store.Failure || r.ErrorCode != "function_gone" || r.Attempts != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestBusyIsNotForever(t *testing.T) {
	r := &Runner{}
	busy := cactus.Outcome{Outcome: cactus.Busy, Error: &cactus.Error{Code: "too_many_requests"}}
	if c := r.decide(store.Run{Waits: maxWaits - 1}, busy, nil); c.State != store.Waiting || !c.Waited {
		t.Fatalf("%+v", c)
	}
	if c := r.decide(store.Run{Waits: maxWaits}, busy, nil); c.State != store.Failure || c.Waited || c.ErrorCode != "too_many_requests" {
		t.Fatalf("%+v", c)
	}
}

func TestLimits(t *testing.T) {
	w := newWorld(t)
	again := cactus.Outcome{Outcome: cactus.Done, Policy: &cactus.Policy{OnSuccess: []cactus.Destination{{Function: "f"}}, OnError: []cactus.Destination{{Function: "f"}}}, Limits: &cactus.Limits{Depth: 3}}
	w.add(store.Run{})
	a := answers(again)
	for w.step(a) > 0 {
	}
	list, _ := w.store.List(context.Background(), store.Query{Project: w.project, Limit: 100})
	if a.count() != 4 || len(list) != 5 || list[0].ErrorCode+list[1].ErrorCode+list[2].ErrorCode+list[3].ErrorCode+list[4].ErrorCode != "runs_max_depth" {
		t.Fatalf("%d calls, %d runs", a.count(), len(list))
	}

	w = newWorld(t)
	again.Limits = &cactus.Limits{Total: 7}
	again.Policy.OnSuccess = []cactus.Destination{{Function: "a"}, {Function: "b"}}
	w.add(store.Run{})
	a = answers(again)
	for w.step(a) > 0 {
	}
	if a.count() != 7 {
		t.Fatalf("%d runs came from one", a.count())
	}

	w = newWorld(t)
	again.Limits = &cactus.Limits{Timeout: time.Minute}
	w.add(store.Run{Since: w.now().Add(-time.Hour)})
	a = answers(again)
	for w.step(a) > 0 {
	}
	if a.count() != 1 {
		t.Fatalf("%d calls after the time was over", a.count())
	}
}

func TestLostResults(t *testing.T) {
	w := newWorld(t)
	id := w.add(store.Run{Policy: cactus.Policy{OnError: []cactus.Destination{{Function: "alert"}}}})
	a := &api{do: func(_ context.Context, c cactus.Call) (cactus.Outcome, error) {
		if c.Function == "alert" {
			return cactus.Outcome{Outcome: cactus.Done}, nil
		}
		return cactus.Outcome{}, cactus.ErrUnknown
	}}
	for range 20 {
		w.step(a)
		w.later(time.Minute)
	}
	r, history := w.get(id)
	if r.State != store.Failure || r.ErrorCode != "result_unknown" || len(history) != 1+MaxUnknown || a.count() != 1+MaxUnknown+1 {
		t.Fatalf("%+v %d %d", r, len(history), a.count())
	}
}

// A scheduler that dies leaves its Runs to the others.
func TestCrash(t *testing.T) {
	w := newWorld(t)
	ctx, id := context.Background(), w.add(store.Run{})
	dead, err := w.store.Claim(ctx, 1, 10, time.Minute)
	if err != nil || len(dead) != 1 {
		t.Fatal(err)
	}
	a := answers(cactus.Outcome{Outcome: cactus.Done, Status: 200})
	if w.step(a) != 0 {
		t.Fatal("it still has its lease")
	}
	w.later(2 * time.Minute)
	if w.step(a) != 1 {
		t.Fatal("the lease is over")
	}
	if r, _ := w.get(id); r.State != store.Succeeded || r.Tries != 2 || r.Unknowns != 1 {
		t.Fatalf("%+v", r)
	}
	if err := w.store.Finish(ctx, dead[0], store.Change{State: store.Failure}); err != store.ErrLost {
		t.Fatalf("the first one comes back: %v", err)
	}
	if _, err := w.store.Renew(ctx, dead[0], time.Minute); err != store.ErrLost {
		t.Fatal(err)
	}
}

func TestTwoReplicasRunEachOnce(t *testing.T) {
	w := newWorld(t)
	for range 200 {
		w.add(store.Run{})
	}
	w.later(time.Second)
	a := &api{do: func(context.Context, cactus.Call) (cactus.Outcome, error) {
		return cactus.Outcome{Outcome: cactus.Done}, nil
	}}
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	defer stop()
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			(&Runner{Store: w.store, API: a, Workers: 20, PerProject: 30, Keep: time.Hour, Idle: 10 * time.Millisecond}).Run(ctx, time.Second)
		})
	}
	for ctx.Err() == nil {
		list, err := w.store.List(context.Background(), store.Query{Project: w.project, State: store.Succeeded, Limit: 500})
		if err != nil {
			t.Fatal(err)
		}
		if len(list) == 200 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stop()
	wg.Wait()
	seen := map[uuid.UUID]bool{}
	for _, c := range a.calls {
		seen[c.Run] = true
	}
	if len(seen) != 200 || len(a.calls) != 200 {
		t.Fatalf("%d calls for %d runs", len(a.calls), len(seen))
	}
}

func TestOneProjectLeavesRoomForOthers(t *testing.T) {
	w := newWorld(t)
	for range 20 {
		w.add(store.Run{})
	}
	first := w.project
	w.project = uuid.New()
	w.add(store.Run{DueAt: w.now().Add(time.Second)})
	w.later(time.Minute)
	got, err := w.store.Claim(context.Background(), 10, 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	n := map[uuid.UUID]int{}
	for _, r := range got {
		n[r.Project]++
	}
	if n[first] != 3 || n[w.project] != 1 {
		t.Fatal(n)
	}
	if got, _ = w.store.Claim(context.Background(), 10, 3, time.Minute); len(got) != 0 {
		t.Fatal("the limit is about all that run")
	}
}

func TestCancel(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	waiting := w.add(store.Run{DueAt: w.now().Add(time.Hour)})
	if err := w.store.Cancel(ctx, w.project, waiting); err != nil {
		t.Fatal(err)
	}
	if r, _ := w.get(waiting); r.State != store.Canceled || r.FinishedAt == nil {
		t.Fatalf("%+v", r)
	}
	if err := w.store.Cancel(ctx, w.project, waiting); err != store.ErrFinished {
		t.Fatal(err)
	}
	if err := w.store.Cancel(ctx, uuid.New(), waiting); err != store.ErrNotFound {
		t.Fatal("of another project:", err)
	}

	running := w.add(store.Run{Policy: cactus.Policy{OnError: []cactus.Destination{{Function: "x"}}}})
	claimed, _ := w.store.Claim(ctx, 1, 10, time.Minute)
	a := &api{do: func(ctx context.Context, _ cactus.Call) (cactus.Outcome, error) {
		if err := w.store.Cancel(context.Background(), w.project, running); err != nil {
			t.Error(err)
		}
		<-ctx.Done()
		return cactus.Outcome{}, cactus.ErrUnknown
	}}
	(&Runner{Store: w.store, API: a, Lease: 100 * time.Millisecond}).one(ctx, claimed[0])
	if r, _ := w.get(running); r.State != store.Canceled {
		t.Fatalf("%+v", r)
	}
	list, _ := w.store.List(ctx, store.Query{Project: w.project, Limit: 10})
	if len(list) != 2 {
		t.Fatal("canceling is no error: nothing follows from it")
	}
}

func TestListAndClean(t *testing.T) {
	w := newWorld(t)
	ctx := context.Background()
	var ids []uuid.UUID
	for i := range 5 {
		ids = append(ids, w.add(store.Run{Function: fmt.Sprint("f", i%2)}))
		w.later(time.Second)
	}
	page, _ := w.store.List(ctx, store.Query{Project: w.project, Limit: 2})
	rest, _ := w.store.List(ctx, store.Query{Project: w.project, Limit: 10, Before: &page[1].ID})
	var got []uuid.UUID
	for _, r := range append(page, rest...) {
		got = append(got, r.ID)
	}
	slices.Reverse(got)
	if !slices.Equal(got, ids) {
		t.Fatal(got, ids)
	}
	if only, _ := w.store.List(ctx, store.Query{Project: w.project, Function: "f1", Limit: 10}); len(only) != 2 {
		t.Fatal(len(only))
	}
	w.step(answers(cactus.Outcome{Outcome: cactus.Done}))
	open := w.add(store.Run{DueAt: w.now().Add(100 * 24 * time.Hour)})
	w.later(31 * 24 * time.Hour)
	if err := w.store.Clean(ctx, 30*24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if left, _ := w.store.List(ctx, store.Query{Project: w.project, Limit: 10}); len(left) != 1 || left[0].ID != open {
		t.Fatal("only what is over goes")
	}
	if err := w.store.Forget(ctx, w.project); err != nil {
		t.Fatal(err)
	}
	if err := w.store.Migrate(ctx); err != nil {
		t.Fatal("again:", err)
	}
}

func TestWait(t *testing.T) {
	for tries, want := range map[int]time.Duration{0: 10 * time.Second, 3: 80 * time.Second, 50: time.Hour} {
		if got := wait(firstRetry, lastRetry, tries); got < want*9/10 || got > want*11/10+1 {
			t.Errorf("%d: %s", tries, got)
		}
	}
}
