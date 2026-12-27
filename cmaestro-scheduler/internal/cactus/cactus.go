// Package cactus asks the Cactus API what to run, and to run it. The scheduler
// decides when. Whether and how is up to the API: it knows the releases, the access
// rules and the instances.
package cactus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/google/uuid"
)

// Destination is where the result of a Run goes: a queue, or a function by its name.
type Destination struct {
	Queue    string `json:"queue,omitempty"`
	Function string `json:"function,omitempty"`
}

// Policy is what a function declares about its Runs.
type Policy struct {
	Retries   int           `json:"retries"` // attempts after the first one
	OnSuccess []Destination `json:"on_success,omitempty"`
	OnError   []Destination `json:"on_error,omitempty"`
}

// Limits hold for Runs that lead to one another.
type Limits struct {
	Depth   int           `json:"depth"`
	Total   int           `json:"total"`
	Timeout time.Duration `json:"timeout"` // in nanoseconds
	// These are of one workflow.
	WorkflowTimeout time.Duration `json:"workflow_timeout"`
	Steps           int           `json:"steps"`
}

// Workflow is several calls whose progress is saved. The API checked it at deploy.
type Workflow struct {
	// Code says that a function decides about the steps while it runs.
	Code   bool            `json:"code,omitempty"`
	Steps  []Step          `json:"steps,omitempty"`
	Output json.RawMessage `json:"output,omitempty"` // a value with ${expressions}
}

// Step is one call or wait of a workflow.
type Step struct {
	Name    string          `json:"name"`
	After   []string        `json:"after,omitempty"`
	If      string          `json:"if,omitempty"` // an expression
	Call    string          `json:"call,omitempty"`
	Input   json.RawMessage `json:"input,omitempty"` // a value with ${expressions}; the input of the workflow when empty
	Retries *int            `json:"retries,omitempty"`
	WaitFor *WaitFor        `json:"wait_for,omitempty"`
	OnError string          `json:"on_error,omitempty"` // the step that runs when this one fails
}

// WaitFor is an event that someone sends to the Run of the workflow.
type WaitFor struct {
	Event   string `json:"event"`
	Timeout string `json:"timeout,omitempty"`
}

// Trigger is a cron trigger that an environment serves now. Its id changes with
// anything that it says, except the policy.
type Trigger struct {
	ID          string    `json:"id"`
	Project     uuid.UUID `json:"project"`
	Environment string    `json:"environment"`
	Function    string    `json:"function"`
	Schedule    string    `json:"schedule"`
	Timezone    string    `json:"timezone,omitempty"` // UTC when empty
	Policy      Policy    `json:"policy"`
}

// Call is a Run to execute.
type Call struct {
	Run         uuid.UUID       `json:"run"`
	Project     uuid.UUID       `json:"project"`
	Environment string          `json:"environment"`
	Kind        string          `json:"kind"`
	Function    string          `json:"function,omitempty"`
	Queue       string          `json:"queue,omitempty"`
	Trigger     string          `json:"trigger,omitempty"`
	Creator     string          `json:"creator,omitempty"` // the function that created it
	Input       json.RawMessage `json:"input,omitempty"`
	Attempt     int             `json:"attempt"` // from 1, however the earlier ones went
	ScheduledAt *time.Time      `json:"scheduled_at,omitempty"`
	Root        uuid.UUID       `json:"root"`
	Depth       int             `json:"depth"`
	Since       time.Time       `json:"since"`
	// Release is set for a step: the one that its workflow began with.
	Release string `json:"release,omitempty"`
	// Steps are what became of those that a workflow asked for so far, if it is code.
	Steps []PastStep `json:"steps,omitempty"`
}

// PastStep is a step that a workflow asked for before.
type PastStep struct {
	Name   string          `json:"name"`
	Kind   string          `json:"kind"`
	Target string          `json:"target,omitempty"` // the function or the event
	State  string          `json:"state"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *Error          `json:"error,omitempty"`
}

// NewStep is one that it asks for now.
type NewStep struct {
	Name    string          `json:"name"`
	Kind    string          `json:"kind"`
	Target  string          `json:"target,omitempty"`
	Input   json.RawMessage `json:"input,omitempty"`
	Retries *int            `json:"retries,omitempty"`
	Timeout float64         `json:"timeout,omitempty"` // in seconds
}

// How a call went.
const (
	Done   = "done"
	Failed = "failed" // the function failed; it can be tried again
	Busy   = "busy"   // nothing ran: it is not an attempt
	Never  = "never"  // it cannot work, whatever the number of attempts
	// Begins means that nothing ran: it is a workflow, whose steps are up to the scheduler.
	Begins = "workflow"
	// Suspended means that a workflow stopped until one of its steps is done.
	Suspended = "suspended"
)

// Error is why a call did not succeed.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Outcome is the answer to a Call.
type Outcome struct {
	Outcome    string          `json:"outcome"`
	Function   string          `json:"function,omitempty"` // that ran
	Status     int             `json:"status,omitempty"`
	Result     json.RawMessage `json:"result,omitempty"`
	Error      *Error          `json:"error,omitempty"`
	Invocation string          `json:"invocation,omitempty"`
	Policy     *Policy         `json:"policy,omitempty"` // of the release that ran
	Limits     *Limits         `json:"limits,omitempty"`
	// Workflow and Release are those of a workflow that begins.
	Workflow *Workflow `json:"workflow,omitempty"`
	Release  string    `json:"release,omitempty"`
	Steps    []NewStep `json:"steps,omitempty"` // of a workflow that is code
}

// ErrUnknown means that the call may have run, or not.
var ErrUnknown = errors.New("cactus: the result is not known")

// Client talks to the API.
type Client struct {
	URL, Token string
	HTTP       *http.Client // http.DefaultClient when nil
}

func (c *Client) send(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.URL+"/internal/v1"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("Content-Type", "application/json")
	// Without this, the client may send a request again that was already received.
	req.GetBody = nil
	h := c.HTTP
	if h == nil {
		h = http.DefaultClient
	}
	res, err := h.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(io.LimitReader(res.Body, 500))
		return &StatusError{Status: res.StatusCode, Text: string(text)}
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// StatusError is an answer that is not a 200.
type StatusError struct {
	Status int
	Text   string
}

func (e *StatusError) Error() string { return fmt.Sprintf("cactus: status %d: %s", e.Status, e.Text) }

// Triggers returns every cron trigger that has to fire. Skipped are the projects that
// the API could not read: it says nothing about them.
func (c *Client) Triggers(ctx context.Context) (list []Trigger, skipped []uuid.UUID, err error) {
	var out struct {
		Triggers *[]Trigger  `json:"triggers"`
		Skipped  []uuid.UUID `json:"skipped"`
	}
	if err := c.send(ctx, http.MethodGet, "/triggers", nil, &out); err != nil {
		return nil, nil, err
	}
	if out.Triggers == nil { // else an odd answer would remove every schedule
		return nil, nil, errors.New("cactus: the answer has no triggers")
	}
	return *out.Triggers, out.Skipped, nil
}

// Execute has the API run a function and waits for it. ErrUnknown means that the API
// got the call, and that how it went is lost.
func (c *Client) Execute(ctx context.Context, call Call) (Outcome, error) {
	var out Outcome
	err := c.send(ctx, http.MethodPost, "/execute", call, &out)
	var status *StatusError
	var dial *net.OpError
	switch {
	case err == nil:
		return out, nil
	case errors.As(err, &dial) && dial.Op == "dial":
		return Outcome{Outcome: Busy, Error: &Error{Code: "unavailable", Message: "the API cannot be reached"}}, nil
	case errors.As(err, &status) && status.Status != http.StatusBadGateway && status.Status != http.StatusGatewayTimeout && status.Status != http.StatusInternalServerError:
		// It was refused before anything ran, such as a wrong token or a proxy without a backend.
		return Outcome{Outcome: Busy, Error: &Error{Code: "unavailable", Message: fmt.Sprintf("the API answered %d", status.Status)}}, nil
	}
	return out, fmt.Errorf("%w: %v", ErrUnknown, err)
}
