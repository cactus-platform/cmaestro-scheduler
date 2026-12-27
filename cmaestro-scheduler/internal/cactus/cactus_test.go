package cactus

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestExecute(t *testing.T) {
	for _, c := range []struct {
		name string
		do   http.HandlerFunc
		want string // an outcome, or "?" for an unknown result
	}{
		{"an answer", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, `{"outcome":"done"}`) }, Done},
		{"refused", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(401) }, Busy},
		{"no backend", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }, Busy},
		{"a proxy lost it", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(502) }, "?"},
		{"a crash", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, "?"},
		{"half an answer", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, `{"outcome":`) }, "?"},
	} {
		srv := httptest.NewServer(c.do)
		out, err := (&Client{URL: srv.URL}).Execute(context.Background(), Call{})
		srv.Close()
		if got := out.Outcome; errors.Is(err, ErrUnknown) != (c.want == "?") || c.want != "?" && got != c.want {
			t.Errorf("%s: %q %v", c.name, got, err)
		}
		if out, err = (&Client{URL: srv.URL}).Execute(context.Background(), Call{}); err != nil || out.Outcome != Busy {
			t.Errorf("nobody listens: %v %v", out, err)
		}
	}
}

func TestTriggers(t *testing.T) {
	body := `{"triggers":[]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" || r.URL.Path != "/internal/v1/triggers" {
			w.WriteHeader(401)
			return
		}
		io.WriteString(w, body)
	}))
	defer srv.Close()
	c := &Client{URL: srv.URL, Token: "secret"}
	if list, _, err := c.Triggers(context.Background()); err != nil || len(list) != 0 {
		t.Fatal(list, err)
	}
	for _, body = range []string{`{}`, `{"triggers":null}`, `<html>`} {
		if _, _, err := c.Triggers(context.Background()); err == nil {
			t.Errorf("%s would remove every schedule", body)
		}
	}
}
