package workflow

import (
	"fmt"
	"slices"
	"time"

	"github.com/cactus-platform/cmaestro-scheduler/internal/cactus"
	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

// AsDeclared stands for the retries that a function says itself. The API tells them with
// the first answer.
const AsDeclared = -1

// Ask begins the steps that a workflow which is code asks for. past is what the function
// knew when it asked, and steps is how things are now.
func Ask(run store.Run, past, steps []store.Step, asked []cactus.NewStep, now time.Time) (p store.Progress) {
	fail := func(code, format string, args ...any) store.Progress {
		return store.Progress{End: &store.Change{State: store.Failure, ErrorCode: code, Error: fmt.Sprintf(format, args...)}}
	}
	if most := run.Plan.Limits.Steps; most > 0 && len(steps)+len(asked) > most {
		return fail("workflow_max_steps", "the workflow has more than %d steps (workflow.max_steps)", most)
	}
	for _, a := range asked {
		known := func(s store.Step) bool { return s.Name == a.Name }
		if a.Name == "" || slices.ContainsFunc(steps, known) || slices.ContainsFunc(p.Steps, known) {
			return fail("replay_mismatch", "the workflow asked twice for step %q", a.Name)
		}
		x := store.Step{Name: a.Name, Kind: a.Kind, State: store.Running, StartedAt: now}
		if a.Timeout > 0 {
			until := now.Add(time.Duration(a.Timeout * float64(time.Second)))
			x.Until = &until
		}
		switch {
		case a.Kind == store.StepCall && a.Target != "":
			x.Function = a.Target
			input := Input(a.Input)
			if len(input) > maxData {
				x.State, x.FinishedAt, x.ErrorCode, x.Error = store.Failure, &now, "input_too_large", fmt.Sprintf("the input is larger than %d bytes", maxData)
				break
			}
			retries := AsDeclared
			if a.Retries != nil {
				retries = max(0, *a.Retries)
			}
			call := Call(run, a.Name, a.Target, input, retries, now)
			x.Child = &call.ID
			p.Calls = append(p.Calls, call)
		case a.Kind == store.StepWait && a.Target != "":
			x.Event = a.Target
		case a.Kind == store.StepSleep && x.Until != nil:
		default:
			return fail("invalid_step", "step %s is a %q of %q, which does not exist", a.Name, a.Kind, a.Target)
		}
		p.Steps = append(p.Steps, x)
	}
	running := func(s store.Step) bool { return s.State == store.Running }
	if len(p.Steps) == 0 && !slices.ContainsFunc(steps, running) && store.Finished(steps) == store.Finished(past) {
		return fail("replay_mismatch", "the workflow waits, and none of its steps is running")
	}
	return p
}
