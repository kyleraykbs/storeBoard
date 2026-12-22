package config

import "testing"

// A copy nobody here owns is sealed; the policy for shared stores leaves
// people's alone, but a holder keeps them.
func TestPersonalStoresElsewhere(t *testing.T) {
	c := &Config{Peer: "amanita", Learn: &Learn{Subscribe: SyncLocal},
		Peers:     map[string]Peer{"amanita": {}, "laptop": {}},
		Groups:    map[string]Group{"home": {Peers: []string{"amanita", "laptop"}, Permissions: &Permissions{User: "kyle", Mode: "0755"}}},
		StoreTree: map[string]Store{}}
	offers := func(holder string) map[string]Offer {
		return map[string]Offer{"user.lain.calendar": {Group: "home", From: []string{"laptop"}, Holders: []string{holder}},
			"Photos": {Group: "home", From: []string{"laptop"}, Holders: []string{holder}}}
	}
	got, names := c.WithLearned(offers("laptop"), nil)
	if len(names) != 1 || !got.Declared("Photos") {
		t.Fatalf("learned %v, want only Photos", names)
	}
	got, _ = c.WithLearned(offers("amanita"), nil)
	if v := got.StoreTree["user.lain.calendar"]; v.Sync != SyncLocal {
		t.Fatalf("the holder carries it as %+v", v)
	}
	if p := got.PermissionsFor("user.lain.calendar"); *p != sealed {
		t.Fatalf("the holder's copy is %+v, not sealed", p)
	}
	if p := got.PermissionsFor("Photos"); p.User != "kyle" {
		t.Fatalf("a shared store changed: %+v", p)
	}
}

func TestPersonalNames(t *testing.T) {
	if n, err := PersonalStore("lain", "calendar"); err != nil || n != "user.lain.calendar" {
		t.Fatal(n, err)
	}
	for _, bad := range [][2]string{{"", "calendar"}, {"lain", ""}, {"lain.x", "calendar"}, {"lain", "../x"}, {"Lain", "calendar"}} {
		if n, err := PersonalStore(bad[0], bad[1]); err == nil {
			t.Fatalf("%v made %s", bad, n)
		}
	}
}
