package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestByHandIsRootsAndRebuilds(t *testing.T) {
	cfg := testConfig(t)
	s, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	call := func(uid int, method string, body any) (int, string) {
		b, _ := json.Marshal(body)
		r := httptest.NewRequest(method, "/v1/byhand", bytes.NewReader(b))
		r = r.WithContext(context.WithValue(r.Context(), peerUIDKey{}, uid))
		w := httptest.NewRecorder()
		s.handler().ServeHTTP(w, r)
		return w.Code, w.Body.String()
	}
	store := map[string]any{"kind": "store", "name": "notes", "value": map[string]any{"group": "family"}}
	if c, _ := call(1000, "POST", store); c != http.StatusForbidden {
		t.Fatalf("anyone may add a store: %d", c)
	}
	for _, bad := range []map[string]any{
		{"kind": "store", "name": "user.lain.x", "value": map[string]any{"group": "family"}},
		{"kind": "store", "name": "n", "value": map[string]any{"group": "family", "typo": 1}},
		{"kind": "store", "name": "photos", "remove": true},
		{"kind": "thing", "name": "n"},
	} {
		if c, b := call(0, "POST", bad); c != http.StatusBadRequest {
			t.Errorf("%v: %d %s", bad, c, b)
		}
	}
	select {
	case <-s.Restart():
		t.Fatal("a refused change rebuilt the daemon")
	default:
	}
	if c, b := call(0, "POST", store); c != http.StatusOK {
		t.Fatal(c, b)
	}
	select {
	case <-s.Restart():
	default:
		t.Fatal("not rebuilt")
	}
	if c, b := call(1000, "GET", nil); c != http.StatusOK || !strings.Contains(b, `"left": {}`) && !strings.Contains(b, `"left":{}`) {
		t.Fatal(c, b)
	}
}
