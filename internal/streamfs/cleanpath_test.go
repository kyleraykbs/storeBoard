package streamfs

import (
	"path"
	"strings"
	"testing"
)

// The fast path must answer exactly what the general one does.
func TestCleanPathMatchesGeneral(t *testing.T) {
	general := func(p string) string {
		c := strings.TrimPrefix(path.Clean("/"+p), "/")
		if c == "." {
			return ""
		}
		return c
	}
	for _, p := range []string{"", ".", "..", "../x", "a", "a/b", "/a", "a/", "a//b", "a/./b", "a/../b", "./a", "...", "a/..b", "..a/b"} {
		if got, want := cleanPath(p), general(p); got != want {
			t.Errorf("cleanPath(%q) = %q, want %q", p, got, want)
		}
	}
}
