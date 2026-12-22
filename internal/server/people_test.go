package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
)

// People's programs get their own person's stores and nothing else, and do
// not learn of anyone else's.
func TestPeopleStores(t *testing.T) {
	names := map[int]string{1000: "kyle", 1001: "lain", 1002: "mallory", 1003: "kyle2"}
	people := map[int]string{1001: "lain"} // Sporeprint's answer
	oldUnit, oldLogin, oldPerson, oldReach := unitOf, loginName, personOf, canReach
	unitOf = func(int) string { return "" }
	loginName = func(uid int) string { return names[uid] }
	personOf = func(uid int) (string, error) { return people[uid], nil }
	canReach = func(string, int) error { return nil }
	defer func() { unitOf, loginName, personOf, canReach = oldUnit, oldLogin, oldPerson, oldReach }()

	cfg := testConfig(t)
	serve := func(c *config.Config) *Server {
		s, err := New(c, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	call := func(s *Server, uid int, method, path string, body any) (int, string) {
		b, _ := json.Marshal(body)
		r := httptest.NewRequest(method, path, bytes.NewReader(b))
		r = r.WithContext(context.WithValue(context.WithValue(r.Context(), peerUIDKey{}, uid), peerPIDKey{}, 42))
		w := httptest.NewRecorder()
		s.handler().ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	ask := func(s *Server, uid int, p RequestStoreParams) int {
		code, _ := call(s, uid, "POST", "/v1/stores", p)
		return code
	}

	off := serve(cfg)
	if c := ask(off, 1001, RequestStoreParams{Name: "user.lain.calendar"}); c != http.StatusForbidden {
		t.Fatalf("people off: %d", c)
	}
	off.Close()

	cfg.People = &config.People{Group: "family", Logins: map[string]string{"kyle": "kyle", "kyle2": "kyle"}}
	s := serve(cfg)
	for _, bad := range []struct {
		uid  int
		p    RequestStoreParams
		want int
	}{
		{1002, RequestStoreParams{Name: "user.mallory.calendar"}, http.StatusForbidden}, // linked to nobody
		{1002, RequestStoreParams{Name: "user.lain.calendar"}, http.StatusForbidden},
		{1001, RequestStoreParams{Name: "user.kyle.calendar"}, http.StatusForbidden},
		{1001, RequestStoreParams{Name: "user.lain."}, http.StatusForbidden},
		{1001, RequestStoreParams{Name: "user.lain.../../etc"}, http.StatusForbidden},
		{1001, RequestStoreParams{Name: "photos"}, http.StatusForbidden},
		{1001, RequestStoreParams{Name: "user.lain.calendar", Permissions: &config.Permissions{User: "root"}}, http.StatusBadRequest},
		{1001, RequestStoreParams{Name: "user.lain.calendar", Group: "other"}, http.StatusBadRequest},
	} {
		if c := ask(s, bad.uid, bad.p); c != bad.want {
			t.Fatalf("uid %d asking %+v: %d, want %d", bad.uid, bad.p, c, bad.want)
		}
	}
	if c := ask(s, 1001, RequestStoreParams{Name: "user.lain.calendar"}); c != http.StatusCreated {
		t.Fatalf("lain's own: %d", c)
	}
	if c := ask(s, 1000, RequestStoreParams{Name: "user.kyle.calendar"}); c != http.StatusCreated {
		t.Fatalf("kyle's own: %d", c)
	}
	s.Close()

	req, err := config.LoadRequested(cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	merged, got := cfg.WithRequested(req)
	if len(got) != 2 {
		t.Fatalf("kept %v", got)
	}
	if p := merged.PermissionsFor("user.lain.calendar"); p.User != "1001" || p.Mode != "0700" {
		t.Fatalf("lain's permissions %+v", p)
	}
	// The daemon again, carrying them. Ownership is not this test's to set.
	s = serve(merged)
	defer s.Close()
	if c := ask(s, 1001, RequestStoreParams{Name: "user.lain.calendar"}); c != http.StatusOK {
		t.Fatalf("asking again: %d", c)
	}
	if c := ask(s, 1003, RequestStoreParams{Name: "user.kyle.calendar"}); c != http.StatusConflict {
		t.Fatalf("a second account of the same person: %d", c)
	}
	for _, path := range []string{"/v1/status", "/v1/space", "/v1/doctor", "/v1/offers"} {
		for uid, sees := range map[int][2]bool{0: {true, true}, 1000: {true, false}, 1001: {false, true}, 1002: {false, false}} {
			_, body := call(s, uid, "GET", path, nil)
			for i, name := range []string{"user.kyle.calendar", "user.lain.calendar"} {
				if strings.Contains(body, name) && !sees[i] {
					t.Fatalf("%s tells uid %d about %s", path, uid, name)
				}
				if path == "/v1/status" && sees[i] && !strings.Contains(body, name) {
					t.Fatalf("%s hides %s from uid %d", path, name, uid)
				}
			}
		}
	}
	if c, _ := call(s, 1002, "POST", "/v1/stores/user.kyle.calendar/scan", nil); c != http.StatusNotFound {
		t.Fatalf("a stranger's scan: %d", c)
	}
}

func TestReachable(t *testing.T) {
	home := filepath.Join(t.TempDir(), "home")
	if err := os.Mkdir(home, 0o700); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(home, "Storeboard") // not made yet
	if err := reachable(root, 54321); err == nil {
		t.Fatal("a root inside a private home is reachable by a stranger")
	}
	if err := reachable(root, os.Getuid()); err != nil {
		t.Fatalf("its owner cannot reach it: %v", err)
	}
}
