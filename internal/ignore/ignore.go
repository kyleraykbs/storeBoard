// Package ignore matches store-relative paths against a store's ignore list.
//
// The patterns are a small, predictable subset of gitignore:
//
//	target       a name, at any depth (a file or a directory)
//	target/      a directory of that name, at any depth
//	*.pyc        a glob on the name, at any depth
//	/result      anchored: only at the store root
//	docs/build/  a pattern with a slash inside is anchored too
//
// Globs are path.Match's: `*`, `?` and `[...]`, never crossing a slash.
// `**` and negation (`!pattern`) are refused rather than half-supported: a
// pattern that silently means something else is worse than one that fails
// `config check`.
//
// An ignored path is outside the store: it is never indexed, sent, applied
// or tombstoned. Everything beneath an ignored directory is ignored with it.
package ignore

import (
	"fmt"
	"path"
	"strings"
)

type rule struct {
	glob     string
	dirOnly  bool
	anchored bool // matched against the whole relative path, not the name
}

// Matcher is a compiled ignore list. The nil Matcher ignores nothing.
type Matcher struct {
	rules []rule
}

// Compile checks and compiles patterns. No patterns compile to nil.
func Compile(patterns []string) (*Matcher, error) {
	if len(patterns) == 0 {
		return nil, nil
	}
	m := &Matcher{}
	for _, p := range patterns {
		r, err := parse(p)
		if err != nil {
			return nil, err
		}
		m.rules = append(m.rules, r)
	}
	return m, nil
}

// Check reports why a pattern is not one Compile accepts.
func Check(pattern string) error {
	_, err := parse(pattern)
	return err
}

func parse(p string) (rule, error) {
	orig := p
	if strings.TrimSpace(p) != p || p == "" {
		return rule{}, fmt.Errorf("ignore pattern %q: must be non-empty with no surrounding spaces", orig)
	}
	if strings.HasPrefix(p, "!") {
		return rule{}, fmt.Errorf("ignore pattern %q: negation is not supported", orig)
	}
	if strings.Contains(p, "**") {
		return rule{}, fmt.Errorf("ignore pattern %q: ** is not supported (a name without a slash already matches at any depth)", orig)
	}
	if strings.Contains(p, "\\") {
		return rule{}, fmt.Errorf("ignore pattern %q: backslashes are not supported", orig)
	}
	var r rule
	if strings.HasSuffix(p, "/") {
		r.dirOnly = true
		p = strings.TrimSuffix(p, "/")
	}
	if strings.HasPrefix(p, "/") {
		r.anchored = true
		p = strings.TrimPrefix(p, "/")
	}
	if strings.Contains(p, "/") {
		r.anchored = true
	}
	if p == "" || path.Clean(p) != p || p == "." || p == ".." || strings.HasPrefix(p, "../") {
		return rule{}, fmt.Errorf("ignore pattern %q: must name a path inside the store", orig)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "." || seg == ".." {
			return rule{}, fmt.Errorf("ignore pattern %q: must name a path inside the store", orig)
		}
	}
	if _, err := path.Match(p, ""); err != nil {
		return rule{}, fmt.Errorf("ignore pattern %q: %w", orig, err)
	}
	r.glob = p
	return r, nil
}

// Leaf reports whether rel itself is ignored, assuming every directory above
// it has already been checked and was not: the scanner's case, which skips
// an ignored directory whole and so never asks about anything beneath it.
func (m *Matcher) Leaf(rel string, isDir bool) bool {
	if m == nil {
		return false
	}
	name := rel
	if i := strings.LastIndexByte(rel, '/'); i >= 0 {
		name = rel[i+1:]
	}
	for _, r := range m.rules {
		if r.dirOnly && !isDir {
			continue
		}
		subject := name
		if r.anchored {
			subject = rel
		}
		if ok, _ := path.Match(r.glob, subject); ok {
			return true
		}
	}
	return false
}

// Path reports whether rel, or any directory above it, is ignored. isDir
// says whether rel itself is a directory.
func (m *Matcher) Path(rel string, isDir bool) bool {
	if m == nil {
		return false
	}
	for i := 0; i < len(rel); i++ {
		if rel[i] == '/' && m.Leaf(rel[:i], true) {
			return true
		}
	}
	return m.Leaf(rel, isDir)
}
