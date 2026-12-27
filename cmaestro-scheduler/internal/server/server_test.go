package server

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/cactus-platform/cmaestro-scheduler/internal/store/storetest"
)

func TestServer(t *testing.T) {
	h := (&Server{Store: storetest.Open(t, nil), Token: "secret"}).Handler()
	project, id, hook := uuid.NewString(), uuid.NewString(), uuid.NewString()
	runs := "/v1/projects/" + project + "/runs"
	run := `{"id":"` + id + `","project":"` + project + `","environment":"prod","queue":"mail","input":{"a":1},"state":"succeeded"}`
	do := func(token, method, path, body string) (int, string) {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	if code, _ := do("", "GET", "/healthz", ""); code != 200 {
		t.Error("health needs no token")
	}
	for _, token := range []string{"", "wrong"} {
		for _, path := range []string{runs, runs + "/" + id} {
			if code, _ := do(token, "GET", path, ""); code != 401 {
				t.Errorf("%s with %q: %d", path, token, code)
			}
		}
	}
	for _, c := range []struct {
		method, path, body string
		code               int
		answer             string
	}{
		{"POST", "/v1/runs", run, 200, id},
		{"POST", "/v1/runs", run, 200, id}, // the API asks again after a lost answer
		{"POST", "/v1/runs", `{"id":"` + id + `"}`, 400, "invalid_run"},
		{"POST", "/v1/runs", `{"id":"` + hook + `","project":"` + project + `","environment":"prod","function":"f","kind":"webhook"}`, 200, hook},
		{"GET", runs + "/" + hook, "", 200, `"kind":"webhook"`},
		{"GET", runs, "", 200, `"state":"waiting"`},
		{"GET", runs + "?state=failed", "", 200, `"runs":[]`},
		{"GET", runs + "/" + id, "", 200, `"history":[]`},
		{"GET", runs + "/" + uuid.NewString(), "", 404, "run_not_found"},
		{"GET", runs + "/x", "", 404, "run_not_found"},
		{"POST", runs + "/" + id + "/restart", "", 409, "run_not_finished"},
		{"POST", runs + "/" + id + "/cancel", "", 200, id},
		{"POST", runs + "/" + id + "/cancel", "", 409, "run_finished"},
		{"POST", runs + "/" + id + "/restart", "", 200, `"id"`},
		{"DELETE", "/v1/projects/" + project, "", 200, project},
		{"GET", runs, "", 200, `"runs":[]`},
	} {
		if code, body := do("secret", c.method, c.path, c.body); code != c.code || !strings.Contains(body, c.answer) {
			t.Errorf("%s %s: %d %s", c.method, c.path, code, body)
		}
	}
	h = (&Server{}).Handler()
	if code, _ := do("", "GET", runs, ""); code != 401 {
		t.Error("without a token nobody gets in")
	}
}
