package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// ByHandChange adds, changes or removes one thing (POST /v1/byhand). Value is
// the config's own shape for its kind: endpoints for a machine, a group, a
// store, or for "people" the name of the group (Name; empty turns it off).
type ByHandChange struct {
	Kind   string          `json:"kind"`
	Name   string          `json:"name"`
	Remove bool            `json:"remove,omitempty"`
	Value  json.RawMessage `json:"value,omitempty"`
}

// handleByHand is how a machine without a config for it gets its machines,
// groups and stores (DESIGN: by hand). It says who this machine syncs with,
// so only root may, and the daemon rebuilds itself to follow.
func (s *Server) handleByHand(w http.ResponseWriter, r *http.Request) {
	fail := func(code int, err error) { writeJSON(w, code, map[string]string{"error": err.Error()}) }
	if r.Method == http.MethodGet {
		h, err := config.LoadByHand(s.cfg.DataDir)
		if err != nil {
			fail(http.StatusInternalServerError, err)
			return
		}
		base := s.cfg
		if base.Base != nil {
			base = base.Base
		}
		_, left := base.WithByHand(h)
		out := api.ByHand{Left: left}
		if p := s.cfg.People; p != nil {
			out.People, out.PeopleSource = p.Group, "config"
			if s.cfg.ByHand[config.KindPeople+" "] {
				out.PeopleSource = "by hand"
			}
		}
		writeJSON(w, http.StatusOK, out)
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		fail(http.StatusMethodNotAllowed, fmt.Errorf("method not allowed"))
		return
	}
	if uid, ok := requestUID(r); !ok || uid != 0 {
		fail(http.StatusForbidden, fmt.Errorf("only root may choose who this machine syncs with, and what"))
		return
	}
	var p ByHandChange
	if !decodeBody(w, r, &p) {
		return
	}
	if err := s.cfg.ChangeByHand(func(h *config.ByHand) error { return applyByHand(h, p) }); err != nil {
		fail(http.StatusBadRequest, err)
		return
	}
	s.logger.Info("changed by hand", "kind", p.Kind, "name", p.Name, "remove", p.Remove)
	writeJSON(w, http.StatusOK, map[string]any{"kind": p.Kind, "name": p.Name, "restarting": true})
	s.restartOnce.Do(func() { close(s.restart) })
}

func applyByHand(h *config.ByHand, p ByHandChange) error {
	if p.Kind == config.KindPeople {
		h.People = p.Name
		if p.Remove {
			h.People = ""
		}
		return nil
	}
	if p.Name == "" {
		return fmt.Errorf("name: required")
	}
	switch p.Kind {
	case config.KindMachine:
		return change(h.Machines, p)
	case config.KindGroup:
		return change(h.Groups, p)
	case config.KindStore:
		if config.IsPersonal(p.Name) {
			return fmt.Errorf("%s* are people's own stores: their programs make them", config.PersonalPrefix)
		}
		return change(h.Stores, p)
	}
	return fmt.Errorf("kind %q: want machine, group, store or people", p.Kind)
}

// change sets or removes one entry. Unknown fields are refused, as in the
// config file.
func change[T any](m map[string]T, p ByHandChange) error {
	if p.Remove {
		if _, ok := m[p.Name]; !ok {
			return fmt.Errorf("%s %q was not added by hand here; if it is in the config, remove it there", p.Kind, p.Name)
		}
		delete(m, p.Name)
		return nil
	}
	var v T
	dec := json.NewDecoder(strings.NewReader(string(p.Value)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		return fmt.Errorf("value: %v", err)
	}
	m[p.Name] = v
	return nil
}
