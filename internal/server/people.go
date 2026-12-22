package server

import (
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/internal/sporeprint"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// People's own stores (DESIGN: people's stores): a program running as a
// person's Linux account gets that person's store for its app, with no token
// and no root. The account is the kernel's word; whose it is, the config's
// or Sporeprint's, never a matter of equal names.

// Variables so tests can say.
var (
	loginName = func(uid int) string {
		u, err := user.LookupId(strconv.Itoa(uid))
		if err != nil {
			return ""
		}
		return u.Username
	}
	personOf = func(uid int) (string, error) { return sporeprint.Who(sporeprint.Socket(), uid) }
	canReach = reachable
)

// personFor is the person uid's account belongs to, or "".
func (s *Server) personFor(uid int) (string, error) {
	name := loginName(uid)
	if name == "" {
		return "", nil
	}
	if p, ok := s.cfg.People.Logins[name]; ok {
		return p, nil
	}
	return personOf(uid)
}

// requestPersonal answers POST /v1/stores from a person's program: only
// user.<them>.<app>, in the group the config sets aside, readable by their
// account alone. What it may choose is the app's name and nothing else.
func (s *Server) requestPersonal(w http.ResponseWriter, uid int, p RequestStoreParams) {
	refuse := func(code int, format string, a ...any) {
		writeJSON(w, code, map[string]string{"error": fmt.Sprintf(format, a...)})
	}
	if s.cfg.People == nil {
		refuse(http.StatusForbidden, "people's own stores are off on this machine (people.group in the config); only a system service or root may request a store")
		return
	}
	person, err := s.personFor(uid)
	if err != nil {
		refuse(http.StatusServiceUnavailable, "cannot tell whose this account is: %v", err)
		return
	}
	if person == "" {
		refuse(http.StatusForbidden, "this Linux account is not linked to a person yet: run `sporeprint link`, or set people.logins")
		return
	}
	app, ok := strings.CutPrefix(p.Name, config.PersonalPrefix+person+".")
	if name, err := config.PersonalStore(person, app); !ok || err != nil || name != p.Name {
		refuse(http.StatusForbidden, "%s may only request stores named %s%s.<app>", person, config.PersonalPrefix, person)
		return
	}
	if (p.Group != "" && p.Group != s.cfg.People.Group) || p.Permissions != nil || p.Sync != "" {
		refuse(http.StatusBadRequest, "a person's store takes a name only: its group, sync and permissions are set for it")
		return
	}
	if _, ok := s.cfg.StoreTree[p.Name]; ok {
		if own := s.cfg.PermissionsFor(p.Name); own == nil || !isUID(own.User, uid) {
			refuse(http.StatusConflict, "this machine already keeps %s for another account or for safekeeping only, so it cannot be opened here", p.Name)
			return
		}
	}
	if err := canReach(s.cfg.Root, uid); err != nil {
		refuse(http.StatusConflict, "this account could not open its store: %v", err)
		return
	}
	p.Group = s.cfg.People.Group
	p.Sync = config.SyncLocal // a person's data works offline
	p.Permissions = &config.Permissions{User: strconv.Itoa(uid), Group: "0", Mode: "0700"}
	s.request(w, p, person)
}

// isUID reports whether a permission's user (a name or a number) is uid.
func isUID(name string, uid int) bool {
	return name == strconv.Itoa(uid) || (name != "" && name == loginName(uid))
}

// reachable reports whether uid may pass through every directory down to
// dir, by mode bits: a root inside one person's home keeps everybody else
// out. Directories not made yet are the daemon's to make.
func reachable(dir string, uid int) error {
	var gids []string
	if u, err := user.LookupId(strconv.Itoa(uid)); err == nil {
		gids, _ = u.GroupIds()
	}
	for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
		info, err := os.Stat(d)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		if err == nil {
			st, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return fmt.Errorf("cannot read who owns %s", d)
			}
			mode, bit := info.Mode().Perm(), os.FileMode(0o001)
			if int(st.Uid) == uid {
				bit = 0o100
			} else if slices.Contains(gids, strconv.Itoa(int(st.Gid))) {
				bit = 0o010
			}
			if mode&bit == 0 {
				return fmt.Errorf("%s keeps it out (storeboard's root is inside someone else's directory)", d)
			}
		}
		if d == filepath.Dir(d) {
			return nil
		}
	}
}

// hiddenFrom says which stores the caller is not told about: other people's
// own. Root, the store's account and anyone it is shared with see it.
func (s *Server) hiddenFrom(r *http.Request) func(store string) bool {
	uid, ok := requestUID(r)
	known := map[string]bool{}
	return func(store string) bool {
		if !config.IsPersonal(store) || (ok && uid == 0) {
			return false
		}
		h, seen := known[store]
		if !seen {
			h = !ok || s.engine.CheckOwner(store, uid, sporeprint.Read, "see") != nil
			known[store] = h
		}
		return h
	}
}

// spaceFor is the space report without other people's stores by name; the
// total still counts them.
func (s *Server) spaceFor(r *http.Request) api.Space {
	out, hidden := s.engine.Space(), s.hiddenFrom(r)
	out.Entries = slices.DeleteFunc(out.Entries, func(e api.SpaceEntry) bool {
		_, store, _ := strings.Cut(e.Path, "/")
		return hidden(store)
	})
	return out
}

// doctorFor is the health report without checks that name other people's
// stores.
func (s *Server) doctorFor(r *http.Request) api.Doctor {
	out, hidden := s.engine.Doctor(s.transport.Snapshot()), s.hiddenFrom(r)
	var names []string
	for name := range s.cfg.StoreTree {
		if hidden(name) {
			names = append(names, name)
		}
	}
	out.Checks = slices.DeleteFunc(out.Checks, func(c api.Check) bool {
		return slices.ContainsFunc(names, func(n string) bool {
			return strings.Contains(c.Name, n) || strings.Contains(c.Detail, n) || strings.Contains(c.Hint, n)
		})
	})
	return out
}
