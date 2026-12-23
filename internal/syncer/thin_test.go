package syncer

import (
	"fmt"
	"testing"
	"time"
)

// livedThrough is what is left of a file replaced every `every` for `span`,
// thinned each hour on the way as the daemon does.
func livedThrough(size int64, every, span time.Duration) (ages []time.Duration) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var vs []Version
	prune := func(now time.Time) {
		var out []Version
		for i, k := range keepMask(vs, now, 2*365*24*time.Hour) {
			if k {
				out = append(out, vs[i])
			}
		}
		vs = out
	}
	now := start
	for next := start; now.Before(start.Add(span)); now = now.Add(time.Hour) {
		for !next.After(now) {
			vs, _ = addVersion(vs, Version{Time: next.UnixNano(), Size: size, Blob: fmt.Sprint(next.UnixNano())})
			next = next.Add(every)
		}
		prune(now)
	}
	for i := len(vs) - 2; i >= 0; i-- {
		ages = append(ages, now.Sub(time.Unix(0, vs[i].Replaced)))
	}
	return ages
}

// However often a file changes, copies stay from all through the window:
// fewer the further back, and fewer the bigger it is.
func TestThinningKeepsOldCopiesSparsely(t *testing.T) {
	const day = 24 * time.Hour
	const mb = 1_000_000
	before := 1 << 30
	for _, c := range []struct {
		name     string
		size     int64
		min, max int
	}{
		{"notes, 1 kB", 1000, 42, 54},
		{"a photo, 40 MB", 40 * mb, 20, 30},
		{"a video, 500 MB", 500 * mb, 10, 17},
		{"a disk image, 5 GB", 5000 * mb, 5, 11},
		{"a huge one, 50 GB", 50_000 * mb, 3, 8},
	} {
		ages := livedThrough(c.size, 30*time.Minute, 400*day)
		in := func(from, to time.Duration) (n int) {
			for _, a := range ages {
				if a >= from && a < to {
					n++
				}
			}
			return n
		}
		t.Logf("%-20s %2d kept: %d from today, %d this week, %d this month, %d this year, %d older; oldest %.0f days",
			c.name, len(ages), in(0, day), in(day, 7*day), in(7*day, 28*day), in(28*day, 365*day), in(365*day, 1e6*time.Hour), ages[len(ages)-1].Hours()/24)
		if len(ages) < c.min || len(ages) > c.max {
			t.Errorf("%s: %d copies kept, want %d to %d", c.name, len(ages), c.min, c.max)
		}
		if len(ages) >= before {
			t.Errorf("%s: no fewer than of a smaller file", c.name)
		}
		before = len(ages)
		if ages[0] > time.Hour {
			t.Errorf("%s: the version just replaced is gone (newest %v)", c.name, ages[0])
		}
		if oldest := ages[len(ages)-1]; oldest < 180*day {
			t.Errorf("%s: nothing older than %v", c.name, oldest)
		}
	}
}

// When a version was replaced is remembered when the one that replaced it is
// thinned away, also across a restart.
func TestReplacedIsRemembered(t *testing.T) {
	path := t.TempDir() + "/h.ndjson"
	h, err := OpenHistory(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	at := func(ago time.Duration) int64 { return now.Add(-ago).UnixNano() }
	h.Record("f", Version{Blob: "a", Time: at(50 * time.Hour)})
	h.Record("f", Version{Blob: "b", Time: at(49 * time.Hour)})
	h.Record("f", Version{Blob: "c", Time: at(time.Minute)})
	h.mu.Lock()
	h.byPath["f"] = append(h.byPath["f"][:1:1], h.byPath["f"][2])
	err = h.rewriteLocked()
	h.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	h.Close()
	if h, err = OpenHistory(path, 0); err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	vs := h.Versions("f")
	if len(vs) != 2 || vs[1].Replaced != at(49*time.Hour) {
		t.Fatalf("after a restart: %+v", vs)
	}
}
