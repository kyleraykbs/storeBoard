package config

import (
	"strings"
	"testing"
)

func byHandBase(t *testing.T) *Config {
	t.Helper()
	c, err := Parse([]byte(`{"configVersion":2,"root":"` + t.TempDir() + `/sb","socket":"/run/x.sock","peer":"here",
	  "peers":{"here":{"endpoints":[]},"nas":{"endpoints":["nas:4242"]}},
	  "groups":{"home":{"peers":["here","nas"],"holders":["nas"]}},
	  "stores":{"photos":{"group":"home","sync":"stream"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestByHandAddsBesideTheConfig(t *testing.T) {
	c := byHandBase(t)
	do := func(f func(*ByHand)) error {
		return c.ChangeByHand(func(h *ByHand) error { f(h); return nil })
	}
	for _, step := range []func(*ByHand){
		func(h *ByHand) { h.Machines["here"] = Peer{Endpoints: []string{"here:4242"}} },
		func(h *ByHand) { h.Machines["laptop"] = Peer{Endpoints: []string{"laptop:4242"}} },
		func(h *ByHand) { h.Groups["work"] = Group{Peers: []string{"here", "laptop"}} },
		// a links to b, which is not in yet when a is tried first
		func(h *ByHand) {
			h.Stores["a"] = Store{Group: "work", Links: map[string]string{"b": "b"}}
			h.Stores["b"] = Store{Group: "work"}
		},
		func(h *ByHand) { h.People = "work" },
	} {
		if err := do(step); err != nil {
			t.Fatal(err)
		}
	}
	h, _ := LoadByHand(c.DataDir)
	m, left := c.WithByHand(h)
	if len(left) != 0 || m.Validate() != nil {
		t.Fatalf("left out: %v", left)
	}
	if m.Peers["here"].Endpoints[0] != "here:4242" || m.StoreTree["a"].Group != "work" || m.People.Group != "work" {
		t.Fatalf("not merged: %+v", m)
	}
	for what, want := range map[[2]string]string{
		{KindMachine, "nas"}: "config", {KindMachine, "laptop"}: "by hand", {KindGroup, "home"}: "config",
		{KindGroup, "work"}: "by hand", {KindStore, "photos"}: "config", {KindStore, "a"}: "by hand",
	} {
		if got := m.SourceOf(what[0], what[1]); got != want {
			t.Errorf("%v: %s, want %s", what, got, want)
		}
	}
	if _, touched := c.Peers["laptop"]; touched {
		t.Fatal("the config itself was changed")
	}

	// From the running (merged) config too, changes start at the declared one.
	if err := m.ChangeByHand(func(h *ByHand) error { delete(h.Machines, "laptop"); return nil }); err == nil || !strings.Contains(err.Error(), "laptop") {
		t.Fatalf("removing a machine its group needs: %v", err)
	}
	if err := m.ChangeByHand(func(h *ByHand) error { delete(h.Stores, "b"); delete(h.Stores, "a"); return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestTheConfigWinsOverByHand(t *testing.T) {
	c := byHandBase(t)
	for _, f := range []func(*ByHand){
		func(h *ByHand) { h.Machines["nas"] = Peer{Endpoints: []string{"evil:1"}} },
		func(h *ByHand) { h.Groups["home"] = Group{Peers: []string{"here"}} },
		func(h *ByHand) { h.Stores["photos"] = Store{Group: "home"} },
		func(h *ByHand) { h.Groups["x"] = Group{Peers: []string{"here", "nobody"}} },
		func(h *ByHand) { h.People = "nowhere" },
	} {
		if err := c.ChangeByHand(func(h *ByHand) error { f(h); return nil }); err == nil {
			t.Error("accepted what the config decides, or what does not fit")
		}
	}
	// The config takes over a store made by hand later: only that one stops.
	if err := c.ChangeByHand(func(h *ByHand) error {
		h.Stores["notes"], h.Stores["music"] = Store{Group: "home"}, Store{Group: "home"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	c.StoreTree["notes"] = Store{Group: "home", Sync: "stream"}
	h, _ := LoadByHand(c.DataDir)
	m, left := c.WithByHand(h)
	if m.StoreTree["notes"].Sync != "stream" || left["store notes"] == "" || m.SourceOf(KindStore, "music") != "by hand" {
		t.Fatalf("left %v, stores %+v", left, m.StoreTree)
	}
	// and nothing else is refused because of it
	if err := c.ChangeByHand(func(h *ByHand) error { h.Stores["more"] = Store{Group: "home"}; return nil }); err != nil {
		t.Fatal(err)
	}
}

// A machine with no config at all can be set up by hand.
func TestByHandFromNothing(t *testing.T) {
	c := Default()
	c.Root, c.DataDir, c.Socket = t.TempDir()+"/sb", t.TempDir(), "/run/x.sock"
	m, _ := c.WithByHand(ByHand{})
	me := m.Peer
	if err := c.ChangeByHand(func(h *ByHand) error {
		h.Machines["nas"] = Peer{Endpoints: []string{"nas:4242"}}
		h.Groups["home"] = Group{Peers: []string{me, "nas"}}
		h.Stores["notes"] = Store{Group: "home"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
