package transport

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingProxy passes connections on to a peer, counts the pings that go by,
// and can stop carrying without closing, as a phone changing networks does.
type countingProxy struct {
	pings atomic.Int64
	mu    sync.Mutex
	dead  *atomic.Bool
}

func (p *countingProxy) listen(t *testing.T, to string) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			d, err := net.Dial("tcp", to)
			if err != nil {
				c.Close()
				continue
			}
			dead := &atomic.Bool{}
			p.mu.Lock()
			p.dead = dead
			p.mu.Unlock()
			carry := func(from, to net.Conn) {
				b := make([]byte, 64*1024)
				for {
					n, err := from.Read(b)
					if dead.Load() {
						return // the other end never hears of it
					}
					if err != nil {
						to.Close()
						return
					}
					p.pings.Add(int64(bytes.Count(b[:n], []byte("{\"ping\"}"))))
					to.Write(b[:n])
				}
			}
			go carry(c, d)
			go carry(d, c)
		}
	}()
	return ln.Addr().String()
}

func (p *countingProxy) vanish() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.dead.Store(true)
}

// TestPhoneIsPingedRarelyAndReconnectsAtOnce: a phone's link carries the few
// pings it asked for, both ways, and when it moves to another network its new
// link replaces the dead one instead of being refused as a duplicate.
func TestPhoneIsPingedRarelyAndReconnectsAtOnce(t *testing.T) {
	old := pingInterval
	pingInterval = 100 * time.Millisecond
	defer func() { pingInterval = old }()

	epServer, proxy := freeEndpoint(t), &countingProxy{}
	// "server" sorts after "phone" and before "zphone": try both, since the
	// names decide which direction is the preferred one.
	for _, name := range []string{"phone", "zphone"} {
		t.Run(name, func(t *testing.T) {
			server := managerFor(t, epServer, "", "server", name)
			phone := managerFor(t, freeEndpoint(t), proxy.listen(t, epServer), name, "server")
			phone.SetLowPower(time.Minute, time.Minute)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(func() { cancel(); phone.Close(); server.Close() })
			go server.Run(ctx)
			go phone.Run(ctx)
			up := func() bool {
				return stateOf(t, server, name).State == stateConnected && stateOf(t, phone, "server").State == stateConnected
			}
			waitFor(t, 5*time.Second, up)
			proxy.pings.Store(0)
			time.Sleep(time.Second)
			if n := proxy.pings.Load(); n != 0 {
				t.Errorf("%d pings in ten intervals; the phone asked for one a minute", n)
			}
			if !up() {
				t.Fatal("the quiet link was dropped")
			}
			was := stateOf(t, server, name).Since
			proxy.vanish()
			phone.Redial(true)
			waitFor(t, 5*time.Second, func() bool { return up() && stateOf(t, server, name).Since.After(was) })
		})
	}
}
