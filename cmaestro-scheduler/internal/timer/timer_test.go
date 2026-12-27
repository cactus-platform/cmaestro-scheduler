package timer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store/storetest"
)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestNext(t *testing.T) {
	for _, c := range []struct{ schedule, zone, after, want string }{
		{"0 3 * * *", "", "2026-06-01T03:00:00Z", "2026-06-02T03:00:00Z"},
		{"*/5 * * * *", "", "2026-06-01T03:01:30Z", "2026-06-01T03:05:00Z"},
		{"@daily", "", "2026-06-01T03:00:00Z", "2026-06-02T00:00:00Z"},
		{"0 3 * * *", "Europe/Paris", "2026-06-01T03:00:00Z", "2026-06-02T01:00:00Z"},
		{"0 3 * * *", "Europe/Paris", "2026-01-01T03:00:00Z", "2026-01-02T02:00:00Z"},
		// 02:30 happens twice when the clocks go back, and not at all when they go forward.
		{"30 2 * * *", "Europe/Paris", "2026-10-24T12:00:00Z", "2026-10-25T00:30:00Z"},
		{"30 2 * * *", "Europe/Paris", "2026-10-25T00:30:00Z", "2026-10-26T01:30:00Z"},
		{"30 * * * *", "Europe/Paris", "2026-10-25T00:30:00Z", "2026-10-25T01:30:00Z"},
		{"30 2 * * *", "Europe/Paris", "2026-03-28T12:00:00Z", "2026-03-30T00:30:00Z"},
	} {
		got, err := Next(c.schedule, c.zone, at(c.after))
		if err != nil || !got.Equal(at(c.want)) {
			t.Errorf("%s %s after %s: %s %v, want %s", c.schedule, c.zone, c.after, got.UTC(), err, c.want)
		}
	}
	for _, bad := range [][2]string{{"", ""}, {"* * * *", ""}, {"* * * * * *", ""}, {"@every 1s", ""}, {"TZ=UTC 0 3 * * *", ""}, {"0 3 * * *", "Mars/Base"}} {
		if _, err := Next(bad[0], bad[1], time.Now()); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
	if got, err := Next("0 0 30 2 *", "", at("2026-01-01T00:00:00Z")); err != nil || !got.IsZero() {
		t.Errorf("30 February never comes: %v %v", got, err)
	}
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) set(s string)   { c.mu.Lock(); defer c.mu.Unlock(); c.t = at(s) }

func TestTicks(t *testing.T) {
	c := &clock{t: at("2026-06-01T00:00:30Z")}
	a := storetest.Open(t, c.now)
	b := &store.Store{Pool: a.Pool, Now: c.now}
	ctx, project := context.Background(), uuid.New()
	list := []cactus.Trigger{{ID: "t1", Project: project, Environment: "prod", Function: "clean", Schedule: "* * * * *"}}
	var skipped []uuid.UUID
	sync1 := func(err error) {
		t.Helper()
		if _, got := a.Sync(ctx, func(context.Context) ([]cactus.Trigger, []uuid.UUID, error) { return list, skipped, err }, Next); !errors.Is(got, err) {
			t.Fatal(got)
		}
	}
	both := func() {
		t.Helper()
		var wg sync.WaitGroup
		for range 5 {
			for _, s := range []*store.Store{a, b} {
				wg.Go(func() {
					if err := s.Fire(ctx, Next); err != nil {
						t.Error(err)
					}
				})
			}
		}
		wg.Wait()
	}
	ticks := func() []string {
		t.Helper()
		runs, err := a.List(ctx, store.Query{Project: project, Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, r := range runs {
			out = append(out, r.ScheduledAt.UTC().Format("15:04"))
		}
		return out
	}
	finish := func() {
		t.Helper()
		claimed, err := a.Claim(ctx, 10, 10, time.Minute)
		if err != nil || len(claimed) != 1 {
			t.Fatal(len(claimed), err)
		}
		if err := a.Finish(ctx, claimed[0], store.Change{State: store.Succeeded, Used: true}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(why string, want ...string) {
		t.Helper()
		got := ticks()
		if len(got) != len(want) {
			t.Fatalf("%s: %v, want %v", why, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: %v, want %v", why, got, want)
			}
		}
	}

	sync1(nil)
	both()
	expect("nothing is due yet")
	c.set("2026-06-01T00:01:00Z")
	both()
	expect("two schedulers, one tick, one run", "00:01")
	c.set("2026-06-01T00:02:10Z")
	both()
	expect("no overlap while the first one waits", "00:01")
	finish()
	both()
	expect("a tick left out does not come later", "00:01")
	c.set("2026-06-01T00:03:00Z")
	sync1(errors.New("the API is down"))
	both()
	expect("the schedules stay without the API", "00:03", "00:01")
	finish()
	c.set("2026-06-01T05:10:20Z")
	both()
	expect("once after a downtime, for the last tick", "05:10", "00:03", "00:01")
	finish()

	list, skipped = nil, []uuid.UUID{project}
	sync1(nil)
	c.set("2026-06-01T05:11:00Z")
	both()
	expect("the API could not read the project", "05:11", "05:10", "00:03", "00:01")
	finish()
	skipped = nil

	list = nil // a rollback to a release without it
	c.set("2026-06-01T05:11:50Z")
	sync1(nil)
	c.set("2026-06-01T06:00:00Z")
	both()
	expect("the trigger is gone", "05:11", "05:10", "00:03", "00:01")
	list = []cactus.Trigger{{ID: "t1", Project: project, Environment: "prod", Function: "clean", Schedule: "* * * * *"}, {ID: "bad", Schedule: "nonsense"}}
	sync1(nil)
	both()
	expect("what happened before it was back is not its business", "05:11", "05:10", "00:03", "00:01")
	c.set("2026-06-01T06:01:00Z")
	both()
	expect("and it goes on", "06:01", "05:11", "05:10", "00:03", "00:01")
}
