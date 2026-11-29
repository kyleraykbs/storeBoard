// Package watch tells a store's scanner when its tree changed, so a change
// is picked up within a second instead of at the next poll, and the poll can
// become a slow safety net.
//
// It only says "something changed": the scanner's full pass stays the one
// place that decides what changed, which keeps every safety rule of the
// scan (mass-delete guards, mid-write detection, unreadable subtrees) in
// one place. A watcher that cannot do its job - the kernel's watch limit, a
// queue overflow it cannot recover from, a platform without inotify - says
// so through Healthy, and the caller goes back to polling.
package watch

import (
	"errors"
	"time"
)

// ErrUnsupported is New's answer on a platform with no watcher.
var ErrUnsupported = errors.New("watching is not supported on this platform")

// Options tune a watcher. Zero values take the defaults.
type Options struct {
	// SkipDir reports whether a directory below the root (relative path)
	// is outside the store: it is neither watched nor descended into.
	SkipDir func(rel string) bool
	// SkipName reports whether an event about this file name is noise -
	// the daemon's own scratch files.
	SkipName func(name string) bool
	// Quiet is how long the tree must be still before C fires. Default 1s.
	Quiet time.Duration
	// MaxDelay bounds how long continuous churn can hold C back. Default 5s.
	MaxDelay time.Duration
}

func (o *Options) defaults() {
	if o.SkipDir == nil {
		o.SkipDir = func(string) bool { return false }
	}
	if o.SkipName == nil {
		o.SkipName = func(string) bool { return false }
	}
	if o.Quiet <= 0 {
		o.Quiet = time.Second
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 5 * time.Second
	}
	if o.MaxDelay < o.Quiet {
		o.MaxDelay = o.Quiet
	}
}

// debouncer turns a stream of pokes into one signal per burst: after Quiet
// with no poke, or MaxDelay after the first poke of a burst, whichever comes
// first.
type debouncer struct {
	quiet, max time.Duration
	poke       chan struct{}
	out        chan struct{}
	done       chan struct{}
}

func newDebouncer(quiet, maxDelay time.Duration) *debouncer {
	d := &debouncer{quiet: quiet, max: maxDelay, poke: make(chan struct{}, 1), out: make(chan struct{}, 1), done: make(chan struct{})}
	go d.run()
	return d
}

func (d *debouncer) Poke() {
	select {
	case d.poke <- struct{}{}:
	default:
	}
}

func (d *debouncer) run() {
	var quiet, deadline <-chan time.Time
	fire := func() {
		quiet, deadline = nil, nil
		select {
		case d.out <- struct{}{}:
		default: // one already pending: the scan it asks for covers this too
		}
	}
	for {
		select {
		case <-d.done:
			return
		case <-d.poke:
			quiet = time.After(d.quiet)
			if deadline == nil {
				deadline = time.After(d.max)
			}
		case <-quiet:
			fire()
		case <-deadline:
			fire()
		}
	}
}

func (d *debouncer) stop() { close(d.done) }
