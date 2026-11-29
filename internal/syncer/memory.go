package syncer

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"runtime/metrics"
	"strconv"
	"strings"

	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// Memory is where the daemon's memory goes, in the terms that explain it: the
// heap still live after the last collection is what the journals, trees and
// cache really need; the rest of what the process holds is garbage the
// collector has not reached yet or has not handed back.
type Memory struct {
	Resident    int64 // VmRSS, or 0 where it cannot be read
	LiveHeap    int64 // live after the last garbage collection
	HeapObjects int64 // live plus not yet collected
	Held        int64 // mapped from the OS and not released back
	Limit       int64 // GOMEMLIMIT; 0 when none
	CacheBytes  int64
	CacheMax    int64 // 0 when caching is off
	CacheIdle   string
	Entries     int // journal entries, tombstones included
}

var memorySamples = []string{
	"/gc/heap/live:bytes",
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/total:bytes",
	"/memory/classes/heap/released:bytes",
	"/gc/gomemlimit:bytes",
}

// Memory samples the daemon's memory now.
func (e *Engine) Memory() Memory {
	s := make([]metrics.Sample, len(memorySamples))
	for i, name := range memorySamples {
		s[i].Name = name
	}
	metrics.Read(s)
	val := func(i int) int64 {
		if s[i].Value.Kind() != metrics.KindUint64 {
			return 0
		}
		v := s[i].Value.Uint64()
		if v > math.MaxInt64 {
			return math.MaxInt64
		}
		return int64(v)
	}
	m := Memory{
		Resident:    residentBytes(),
		LiveHeap:    val(0),
		HeapObjects: val(1),
		Held:        val(2) - val(3),
		Limit:       val(4),
	}
	if m.Limit == math.MaxInt64 {
		m.Limit = 0
	}
	st := e.cache.Stats()
	m.CacheBytes, m.CacheMax = st.Bytes, st.Max
	if st.Idle > 0 {
		m.CacheIdle = st.Idle.String()
	}
	for _, fs := range e.stores {
		m.Entries += fs.db.Count()
	}
	return m
}

// residentBytes is the process's resident set, as the kernel counts it.
func residentBytes() int64 {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		rest, ok := strings.CutPrefix(sc.Text(), "VmRSS:")
		if !ok {
			continue
		}
		kb, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
		if err != nil {
			return 0
		}
		return kb << 10
	}
	return 0
}

// doctorMemory reports where the memory goes. It warns only when the
// process holds well past a limit it was given, or holds a lot with no limit
// at all - the collector then lets the heap grow to twice what is live.
func (e *Engine) doctorMemory(add addCheck) {
	m := e.Memory()
	var parts []string
	if m.Resident > 0 {
		parts = append(parts, "resident "+humanSize(m.Resident))
	}
	parts = append(parts, fmt.Sprintf("heap %s live after the last collection, %s with garbage, %s held",
		humanSize(m.LiveHeap), humanSize(m.HeapObjects), humanSize(m.Held)))
	if m.Limit > 0 {
		parts = append(parts, "limit "+humanSize(m.Limit))
	} else {
		parts = append(parts, "no limit")
	}
	if m.CacheMax > 0 {
		parts = append(parts, fmt.Sprintf("read cache %s of %s, dropped after %s unread",
			humanSize(m.CacheBytes), humanSize(m.CacheMax), m.CacheIdle))
	} else {
		parts = append(parts, "read cache off")
	}
	parts = append(parts, fmt.Sprintf("%d journal entries", m.Entries))
	detail := strings.Join(parts, "; ")

	switch {
	case m.Limit > 0 && m.Held > m.Limit*3/2:
		add("memory", api.CheckWarn, detail,
			"the live heap is past the limit, so the collector cannot keep under it: raise services.storeboard.memoryLimit (GOMEMLIMIT), or lower cache.maxBytes")
	case m.Limit == 0 && m.Held > 1<<30:
		add("memory", api.CheckWarn, detail,
			"with no limit the heap grows to twice what is live: set services.storeboard.memoryLimit (GOMEMLIMIT)")
	default:
		add("memory", api.CheckOK, detail, "")
	}
}
