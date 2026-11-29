package config

import "testing"

func TestCPUSettings(t *testing.T) {
	ptr := func(n int) *int { return &n }
	c := &Config{}
	if th, nice, err := c.CPUSettings(); err != nil || th != DefaultCPUThreads || nice != DefaultCPUNice {
		t.Fatalf("defaults = %d, %d, %v", th, nice, err)
	}
	c.CPU = &CPU{Threads: ptr(0), Nice: ptr(0)}
	if th, nice, err := c.CPUSettings(); err != nil || th != 0 || nice != 0 {
		t.Fatalf("explicit zeroes = %d, %d, %v (0 threads is every core, 0 nice is no change)", th, nice, err)
	}
	for _, bad := range []*CPU{{Threads: ptr(-1)}, {Nice: ptr(-5)}, {Nice: ptr(20)}} {
		c.CPU = bad
		if _, _, err := c.CPUSettings(); err == nil {
			t.Errorf("accepted %+v", bad)
		}
	}
}
