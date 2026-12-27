// Package timer creates the Runs of cron triggers.
package timer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
	_ "time/tzdata" // the image has no time zones of its own

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

// The deploy checks schedules with the same options: see build/trigger/cron.go in cactus.
var parser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// Next returns when a schedule fires after a time, in UTC unless it says otherwise.
func Next(schedule, timezone string, after time.Time) (time.Time, error) {
	if strings.HasPrefix(schedule, "@every") || strings.Contains(schedule, "TZ=") {
		return time.Time{}, errors.New("not supported")
	}
	zone, err := time.LoadLocation(timezone) // "" is UTC
	if err != nil {
		return time.Time{}, err
	}
	s, err := parser.Parse(schedule)
	if err != nil {
		return time.Time{}, err
	}
	at := s.Next(after.In(zone))
	// When the clocks go back, an hour comes twice. "Every hour" means both, and a
	// certain hour only the first one.
	if fields := strings.Fields(schedule); len(fields) == 5 && !strings.HasPrefix(fields[1], "*") {
		for !at.IsZero() && again(at) {
			at = s.Next(at)
		}
	}
	return at, nil
}

// again tells whether the clock showed the same time before.
func again(t time.Time) bool {
	for _, d := range []time.Duration{30 * time.Minute, time.Hour} { // Lord Howe Island moves by half an hour
		if before := t.Add(-d); before.Format(time.DateTime) == t.Format(time.DateTime) {
			return true
		}
	}
	return false
}

// Timer keeps the schedules up to date, and fires them.
type Timer struct {
	Store *store.Store
	API   interface {
		Triggers(ctx context.Context) ([]cactus.Trigger, []uuid.UUID, error)
	}
	Poll time.Duration
}

// Run works until ctx ends.
func (t *Timer) Run(ctx context.Context) {
	go every(ctx, t.Poll, "reading the triggers", func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, max(t.Poll, 10*time.Second))
		defer cancel()
		warnings, err := t.Store.Sync(ctx, t.API.Triggers, Next)
		for _, w := range warnings {
			log.Printf("timer: %v", w)
		}
		return err
	})
	every(ctx, time.Second, "firing", func(ctx context.Context) error { return t.Store.Fire(ctx, Next) })
}

// every calls do now and then again, and logs a failure once, until it is over.
func every(ctx context.Context, wait time.Duration, what string, do func(context.Context) error) {
	failing := false
	for {
		err := do(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !failing {
			log.Printf("timer: %s: %v", what, err)
		} else if err == nil && failing {
			log.Print(fmt.Sprintf("timer: %s works again", what))
		}
		failing = err != nil
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}
