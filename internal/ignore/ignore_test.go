package ignore

import "testing"

func TestMatch(t *testing.T) {
	m, err := Compile([]string{"target/", "node_modules", "*.pyc", "/result", "docs/build/"})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		rel   string
		isDir bool
		want  bool
	}{
		{"target", true, true},
		{"target", false, false}, // dir-only: a file named target is kept
		{"a/b/target", true, true},
		{"a/target/debug/x.o", false, true},
		{"targets/x", false, false},
		{"node_modules", false, true},
		{"web/node_modules/left-pad/index.js", false, true},
		{"x.pyc", false, true},
		{"pkg/__pycache__/x.pyc", false, true},
		{"x.py", false, false},
		{"result", false, true},
		{"sub/result", false, false}, // anchored to the root
		{"docs/build", true, true},
		{"docs/build/index.html", false, true},
		{"other/docs/build/index.html", false, false},
		{"src/main.rs", false, false},
	}
	for _, c := range cases {
		if got := m.Path(c.rel, c.isDir); got != c.want {
			t.Errorf("Path(%q, dir=%v) = %v, want %v", c.rel, c.isDir, got, c.want)
		}
	}
}

func TestLeafSkipsAncestors(t *testing.T) {
	m, _ := Compile([]string{"target/"})
	// Leaf trusts the caller to have pruned ancestors already.
	if m.Leaf("a/target/x.o", false) {
		t.Fatal("Leaf must only judge the last component")
	}
	if !m.Leaf("a/target", true) {
		t.Fatal("Leaf must match the directory itself")
	}
}

func TestNilMatcher(t *testing.T) {
	var m *Matcher
	if m.Path("anything", false) || m.Leaf("anything", true) {
		t.Fatal("a nil matcher ignores nothing")
	}
	m, err := Compile(nil)
	if err != nil || m != nil {
		t.Fatalf("Compile(nil) = %v, %v; want nil, nil", m, err)
	}
}

func TestRejects(t *testing.T) {
	for _, p := range []string{"", " target", "!keep", "**/target", "a/../b", "..", "/", "a\\b", "[", "./x"} {
		if err := Check(p); err == nil {
			t.Errorf("Check(%q) accepted it", p)
		}
	}
}
