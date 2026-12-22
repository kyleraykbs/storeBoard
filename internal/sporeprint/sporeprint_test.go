package sporeprint

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
)

// fakeAgent links one uid to a person and allows them exactly one (perm,
// store).
func fakeAgent(t *testing.T, uid int, person, perm, store string) string {
	dir, _ := os.MkdirTemp("", "gh")
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			line, _ := bufio.NewReader(c).ReadBytes('\n')
			var req struct {
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			json.Unmarshal(line, &req)
			res := map[string]any{"allowed": req.Params["user"] == person && req.Params["perm"] == perm && req.Params["resource"] == store}
			if req.Method == "who" {
				res = map[string]any{"login": "whoever"}
				if req.Params["uid"] == float64(uid) {
					res["person"] = person
				}
			}
			b, _ := json.Marshal(map[string]any{"id": 1, "result": res})
			c.Write(append(b, '\n'))
			c.Close()
		}
	}()
	return sock
}

func TestAgent(t *testing.T) {
	const uid = 1001
	sock := fakeAgent(t, uid, "lain", Write, "Photos")
	check := Agent(sock)
	if check(1002, Write, "Photos") {
		t.Fatal("an account linked to nobody was allowed")
	}
	if !check(uid, Write, "Photos") {
		t.Fatal("granted, but refused")
	}
	if check(uid, Write, "Documents") || check(uid, Manage, "Photos") {
		t.Fatal("allowed what was not granted")
	}
	if Agent(filepath.Join(t.TempDir(), "none"))(uid, Write, "Photos") {
		t.Fatal("no agent, but allowed")
	}
}
