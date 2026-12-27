// Package server answers the Cactus API, and nobody else: users reach Runs through
// it, because it knows who may see what.
package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/store"
)

// Server is the HTTP side of the scheduler.
type Server struct {
	Store *store.Store
	Token string
}

// maxBody has room for an input of 1 MiB and what is around it.
const maxBody = 2 << 20

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Store.Pool.Ping(r.Context()); err != nil {
			fail(w, http.StatusServiceUnavailable, "unavailable", "the database cannot be reached")
			return
		}
		reply(w, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/runs", s.ours(s.create))
	mux.HandleFunc("GET /v1/projects/{project}/runs", s.ours(s.list))
	mux.HandleFunc("GET /v1/projects/{project}/runs/{id}", s.ours(s.get))
	mux.HandleFunc("POST /v1/projects/{project}/runs/{id}/cancel", s.ours(s.cancel))
	mux.HandleFunc("POST /v1/projects/{project}/runs/{id}/restart", s.ours(s.restart))
	mux.HandleFunc("POST /v1/projects/{project}/runs/{id}/events", s.ours(s.send))
	mux.HandleFunc("DELETE /v1/projects/{project}", s.ours(s.forget))
	return mux
}

func (s *Server) ours(next http.HandlerFunc) http.HandlerFunc {
	want := sha256.Sum256([]byte("Bearer " + s.Token))
	return func(w http.ResponseWriter, r *http.Request) {
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if s.Token == "" || subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			fail(w, http.StatusUnauthorized, "unauthorized", "only the Cactus API may ask")
			return
		}
		next(w, r)
	}
}

func reply(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func fail(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

func (s *Server) failed(w http.ResponseWriter, what string, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		fail(w, http.StatusNotFound, "run_not_found", "there is no such run")
	case errors.Is(err, store.ErrFinished):
		fail(w, http.StatusConflict, "run_finished", "the run is over already")
	case errors.Is(err, store.ErrOpen):
		fail(w, http.StatusConflict, "run_not_finished", "the run is not over yet")
	case errors.Is(err, store.ErrTotal):
		fail(w, http.StatusConflict, "runs_max_total", "too many runs led to one another (runs.max_total)")
	case errors.Is(err, store.ErrStep):
		fail(w, http.StatusConflict, "run_is_step", "the run is a step: ask for its workflow instead")
	case errors.Is(err, store.ErrPlain):
		fail(w, http.StatusConflict, "run_not_workflow", "the run is no workflow, so nothing in it waits for an event")
	case errors.Is(err, store.ErrEvents):
		fail(w, http.StatusTooManyRequests, "too_many_events", "too many events wait for a step of this run")
	default:
		log.Printf("server: %s: %v", what, err)
		fail(w, http.StatusInternalServerError, "internal_error", "the scheduler failed")
	}
}

// ids reads the ids of the path. An answer was sent when it returns false.
func ids(w http.ResponseWriter, r *http.Request) (project, id uuid.UUID, ok bool) {
	project, err := uuid.Parse(r.PathValue("project"))
	if err == nil && r.PathValue("id") != "" {
		id, err = uuid.Parse(r.PathValue("id"))
	}
	if err != nil {
		fail(w, http.StatusNotFound, "run_not_found", "there is no such run")
	}
	return project, id, err == nil
}

func (s *Server) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		store.Run
		Total int `json:"max_total"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&in); err != nil {
		fail(w, http.StatusBadRequest, "invalid_body", err.Error())
		return
	}
	run := in.Run
	if run.ID == uuid.Nil || run.Project == uuid.Nil || run.Environment == "" || (run.Function == "") == (run.Queue == "") {
		fail(w, http.StatusBadRequest, "invalid_run", "a run has an id, a project, an environment, and a function or a queue")
		return
	}
	switch {
	case run.Queue != "":
		run.Kind = store.KindQueue
	case run.Kind != store.KindWebhook: // the only other one that the API may say
		run.Kind = store.KindFunction
	}
	// Only the scheduler itself says how a Run goes.
	run.State, run.FinishedAt, run.ScheduledAt, run.ErrorCode, run.Error = "", nil, nil, "", ""
	run.Workflow, run.Step, run.Release = nil, "", ""
	if err := s.Store.Create(r.Context(), run, in.Total); err != nil {
		s.failed(w, "creating a run", err)
		return
	}
	reply(w, map[string]any{"id": run.ID})
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	project, _, ok := ids(w, r)
	if !ok {
		return
	}
	v := r.URL.Query()
	q := store.Query{Project: project, Environment: v.Get("environment"), Function: v.Get("function"), State: v.Get("state"), Limit: 50}
	if n, err := strconv.Atoi(v.Get("limit")); err == nil && n > 0 {
		q.Limit = min(n, 500)
	}
	if b := v.Get("before"); b != "" {
		id, err := uuid.Parse(b)
		if err != nil {
			fail(w, http.StatusBadRequest, "invalid_request", "before is the id of a run")
			return
		}
		q.Before = &id
	}
	list, err := s.Store.List(r.Context(), q)
	if err != nil {
		s.failed(w, "listing runs", err)
		return
	}
	reply(w, map[string]any{"runs": append([]store.Run{}, list...)})
}

// Detail is a Run with its attempts, the newest first, and its steps, the oldest first.
type Detail struct {
	store.Run
	History []store.Attempt `json:"history"`
	Steps   []store.Step    `json:"steps,omitempty"`
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	project, id, ok := ids(w, r)
	if !ok {
		return
	}
	run, attempts, err := s.Store.Get(r.Context(), project, id)
	if err != nil {
		s.failed(w, "reading a run", err)
		return
	}
	var steps []store.Step
	if run.Plan != nil {
		if steps, err = s.Store.Steps(r.Context(), id); err != nil {
			s.failed(w, "reading the steps of a run", err)
			return
		}
	}
	reply(w, Detail{run, append([]store.Attempt{}, attempts...), steps})
}

func (s *Server) cancel(w http.ResponseWriter, r *http.Request) {
	project, id, ok := ids(w, r)
	if !ok {
		return
	}
	if err := s.Store.Cancel(r.Context(), project, id); err != nil {
		s.failed(w, "canceling a run", err)
		return
	}
	reply(w, map[string]any{"id": id})
}

// send keeps an event for a workflow.
func (s *Server) send(w http.ResponseWriter, r *http.Request) {
	project, id, ok := ids(w, r)
	if !ok {
		return
	}
	var in struct {
		Name string          `json:"name"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&in); err != nil || in.Name == "" {
		fail(w, http.StatusBadRequest, "invalid_body", "an event has a name, and data")
		return
	}
	if err := s.Store.Send(r.Context(), project, id, in.Name, in.Data); err != nil {
		s.failed(w, "sending an event", err)
		return
	}
	reply(w, map[string]any{"id": id})
}

func (s *Server) restart(w http.ResponseWriter, r *http.Request) {
	project, id, ok := ids(w, r)
	if !ok {
		return
	}
	as, err := uuid.NewV7()
	if err == nil {
		err = s.Store.Restart(r.Context(), project, id, as)
	}
	if err != nil {
		s.failed(w, "restarting a run", err)
		return
	}
	reply(w, map[string]any{"id": as})
}

func (s *Server) forget(w http.ResponseWriter, r *http.Request) {
	project, _, ok := ids(w, r)
	if !ok {
		return
	}
	if err := s.Store.Forget(r.Context(), project); err != nil {
		s.failed(w, "forgetting a project", err)
		return
	}
	reply(w, map[string]any{"id": project})
}

// New prepares an http.Server.
func (s *Server) New(addr string) *http.Server {
	return &http.Server{Addr: addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: time.Minute}
}
