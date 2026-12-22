package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// ByHand is what root added on this machine at runtime (DESIGN: by hand):
// the same machines, groups and stores a config declares, for a machine
// whose config does not. The config wins name by name, and nothing here is
// ever learned from another machine.
type ByHand struct {
	// Machines are peers, by name. This machine's own entry gives it the
	// addresses it serves on, where the config gives none.
	Machines map[string]Peer  `json:"machines,omitempty"`
	Groups   map[string]Group `json:"groups,omitempty"`
	Stores   map[string]Store `json:"stores,omitempty"`
	// People is the group people's own stores sync in, where the config
	// says nothing about people (People.Group).
	People string `json:"people,omitempty"`
}

// Kinds of things made by hand, as the API and marks name them.
const (
	KindMachine = "machine"
	KindGroup   = "group"
	KindStore   = "store"
	KindPeople  = "people"
)

// ByHandFile is where they are kept, in the data dir.
func ByHandFile(dataDir string) string { return filepath.Join(dataDir, "byhand.json") }

// byHandMu serializes changes to the file within the daemon.
var byHandMu sync.Mutex

// LoadByHand reads them; no file is nothing added.
func LoadByHand(dataDir string) (ByHand, error) {
	var h ByHand
	b, err := os.ReadFile(ByHandFile(dataDir))
	if errors.Is(err, fs.ErrNotExist) {
		return h, nil
	}
	if err != nil {
		return h, err
	}
	if err := json.Unmarshal(b, &h); err != nil {
		return h, fmt.Errorf("%s: %w", ByHandFile(dataDir), err)
	}
	return h, nil
}

// WithByHand returns a copy of the config with what was added by hand merged
// in, and why anything was left out, by "kind name". Each thing is tried on
// its own: one that the config has since taken over, or no longer allows,
// costs only itself.
func (c *Config) WithByHand(h ByHand) (*Config, map[string]string) {
	out := *c
	out.Base = c
	out.ByHand = map[string]bool{}
	out.Peers = maps.Clone(c.Peers)
	out.Groups = maps.Clone(c.Groups)
	out.StoreTree = maps.Clone(c.StoreTree)
	if out.Peers == nil {
		out.Peers = map[string]Peer{}
	}
	if out.Groups == nil {
		out.Groups = map[string]Group{}
	}
	if out.StoreTree == nil {
		out.StoreTree = map[string]Store{}
	}
	if out.Peer == "" {
		if host, err := os.Hostname(); err == nil {
			out.Peer = host
		}
	}
	if _, ok := out.Peers[out.Peer]; !ok && out.Peer != "" {
		out.Peers[out.Peer] = Peer{Endpoints: []string{}}
	}

	left := map[string]string{}
	// try keeps one addition if the config with it is one storeboard would
	// accept from a file; undo puts back what it changed.
	try := func(kind, name string, undo func()) {
		if err := out.Validate(); err != nil {
			undo()
			left[strings.TrimSpace(kind+" "+name)] = err.Error()
			return
		}
		out.ByHand[kind+" "+name] = true
	}
	const inConfig = "this machine's config has one of that name, which wins"

	for _, name := range slices.Sorted(maps.Keys(h.Machines)) {
		m := h.Machines[name]
		if m.Endpoints == nil {
			m.Endpoints = []string{}
		}
		have, taken := out.Peers[name]
		if taken && (name != out.Peer || len(have.Endpoints) > 0) {
			left[KindMachine+" "+name] = inConfig
			continue
		}
		out.Peers[name] = m
		try(KindMachine, name, func() {
			if taken {
				out.Peers[name] = have
			} else {
				delete(out.Peers, name)
			}
		})
	}
	for _, name := range slices.Sorted(maps.Keys(h.Groups)) {
		if _, taken := out.Groups[name]; taken {
			left[KindGroup+" "+name] = inConfig
			continue
		}
		out.Groups[name] = h.Groups[name]
		try(KindGroup, name, func() { delete(out.Groups, name) })
	}
	// Stores may link to each other, so one is tried again once the rest
	// are in: the order of names must not decide what is kept.
	todo := slices.Sorted(maps.Keys(h.Stores))
	for moved := true; moved; {
		moved = false
		var later []string
		for _, name := range todo {
			if _, taken := out.StoreTree[name]; taken {
				left[KindStore+" "+name] = inConfig
				continue
			}
			out.StoreTree[name] = h.Stores[name]
			try(KindStore, name, func() { delete(out.StoreTree, name) })
			if out.ByHand[KindStore+" "+name] {
				delete(left, KindStore+" "+name)
				moved = true
			} else {
				later = append(later, name)
			}
		}
		todo = later
	}
	if h.People != "" {
		if out.People != nil {
			left[KindPeople] = "this machine's config says where people's stores go"
		} else {
			out.People = &People{Group: h.People}
			try(KindPeople, "", func() { out.People = nil })
		}
	}
	return &out, left
}

// ChangeByHand applies change to what was added by hand, and keeps the
// result only if everything it names still fits together with the config.
// Nothing on disk but the list itself changes (invariant 1).
func (c *Config) ChangeByHand(change func(*ByHand) error) error {
	byHandMu.Lock()
	defer byHandMu.Unlock()
	base := c
	if c.Base != nil {
		base = c.Base
	}
	h, err := LoadByHand(c.DataDir)
	if err != nil {
		return err
	}
	_, before := base.WithByHand(h)
	if h.Machines == nil {
		h.Machines = map[string]Peer{}
	}
	if h.Groups == nil {
		h.Groups = map[string]Group{}
	}
	if h.Stores == nil {
		h.Stores = map[string]Store{}
	}
	if err := change(&h); err != nil {
		return err
	}
	_, after := base.WithByHand(h)
	for _, what := range slices.Sorted(maps.Keys(after)) {
		// What did not fit before is not this change's doing.
		if before[what] == "" {
			return fmt.Errorf("%s: %s", what, after[what])
		}
	}
	return saveJSON(c.DataDir, ByHandFile(c.DataDir), h)
}

// SourceOf says where a machine, group or store comes from: "config",
// "by hand", "requested" or "learned".
func (c *Config) SourceOf(kind, name string) string {
	switch {
	case c.ByHand[kind+" "+name]:
		return "by hand"
	case kind == KindStore && c.RequestedBy[name] != "":
		return "requested"
	case kind == KindStore && c.LearnedFrom[name] != nil, kind == KindGroup && c.LearnedGroups[name]:
		return "learned"
	}
	return "config"
}
