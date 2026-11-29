//go:build !linux

package watch

// Watcher is unavailable here: New always fails and the caller polls.
type Watcher struct{}

func New(root string, opt Options) (*Watcher, error) { return nil, ErrUnsupported }

func (w *Watcher) C() <-chan struct{} { return nil }
func (w *Watcher) Healthy() bool      { return false }
func (w *Watcher) Err() error         { return ErrUnsupported }
func (w *Watcher) Watches() int       { return 0 }
func (w *Watcher) Close() error       { return nil }
