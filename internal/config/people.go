package config

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// People lets a person's own programs ask for that person's stores, without
// root and without a declaration per app (DESIGN: people's stores).
type People struct {
	// Group is the declared group those stores sync in.
	Group string `json:"group"`
	// Logins says which person a Linux account of this machine is, for a
	// machine without Sporeprint. An account not named here is looked up
	// there; equal names alone never link one.
	Logins map[string]string `json:"logins,omitempty"`
}

// PersonalPrefix starts the name of every store that is one person's:
// user.<person>.<app>.
const PersonalPrefix = "user."

var personalPart = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)

// PersonalStore names person's store for app.
func PersonalStore(person, app string) (string, error) {
	if !personalPart.MatchString(person) || !personalPart.MatchString(app) {
		return "", fmt.Errorf("%q and %q: a person's store is %s<person>.<app>, in lowercase letters, digits, - and _", person, app, PersonalPrefix)
	}
	return PersonalPrefix + person + "." + app, nil
}

// IsPersonal reports whether a store is one person's: its very name says who
// uses what, so only they, root and whoever they share it with hear of it.
func IsPersonal(name string) bool { return strings.HasPrefix(name, PersonalPrefix) }

// sealed is what a personal store gets where nobody said whose it is on this
// machine, as on a holder its person has no account on: root's alone, never
// inherited from whoever owns the directory around it.
var sealed = Permissions{User: "0", Group: "0", Mode: "0700"}

func (c *Config) checkPeople() error {
	p := c.People
	if p == nil {
		return nil
	}
	g, ok := c.Groups[p.Group]
	if !ok || !slices.Contains(g.Peers, c.Peer) {
		return fmt.Errorf("people.group %q is not a declared group with this machine in it", p.Group)
	}
	for login, person := range p.Logins {
		if login == "root" || !personalPart.MatchString(person) {
			return fmt.Errorf("people.logins.%s = %q: links a person's own Linux account (never root) to a person", login, person)
		}
	}
	return nil
}
