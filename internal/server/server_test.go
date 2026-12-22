package server

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/config"
	"codeberg.org/kyleraykbs/storeboard/internal/version"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

func testConfig(t *testing.T) *config.Config {
	t.Helper()
	dir := t.TempDir()
	// Never the real Sporeprint of the machine the tests run on.
	t.Setenv("STOREBOARD_SPOREPRINT_SOCKET", filepath.Join(dir, "no-sporeprint"))
	return &config.Config{
		ConfigVersion: config.ConfigVersion,
		Root:          filepath.Join(dir, "Storeboard"),
		DataDir:       filepath.Join(dir, "data"),
		Socket:        filepath.Join(dir, "storeboard.sock"),
		Peer:          "laptop",
		Peers: map[string]config.Peer{
			"laptop":  {Endpoints: []string{"192.168.1.10:4242"}},
			"desktop": {Endpoints: []string{"192.168.1.11:4242"}},
		},
		Groups: map[string]config.Group{
			"family": {Peers: []string{"laptop", "desktop"}},
		},
		StoreTree:   map[string]config.Store{"photos": {Group: "family"}},
		Permissions: map[string]config.Permissions{},
	}
}

// bindStaleSocket leaves a bound-then-closed AF_UNIX socket file behind,
// exactly what a crashed daemon leaves in the filesystem.
func bindStaleSocket(t *testing.T, path string) {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Bind(fd, &syscall.SockaddrUnix{Name: path}); err != nil {
		syscall.Close(fd)
		t.Fatal(err)
	}
	syscall.Close(fd)
}

func TestNewTakesOverAStaleSocket(t *testing.T) {
	cfg := testConfig(t)
	bindStaleSocket(t, cfg.Socket)

	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("stale socket not taken over: %v", err)
	}
	defer srv.Close()
}

// Two daemons on one data directory would share journals with two views of
// them; the lock refuses the second before it touches the socket.
func TestNewRefusesASecondDaemonOnTheSameDataDir(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	other := *cfg
	other.Socket = filepath.Join(t.TempDir(), "other.sock")
	if _, err := New(&other, nil); err == nil || !strings.Contains(err.Error(), "already running") {
		t.Fatalf("second New on the same dataDir: %v", err)
	}
	if _, err := os.Lstat(other.Socket); !os.IsNotExist(err) {
		t.Fatalf("the refused daemon created its socket anyway: %v", err)
	}

	// Released on Close: the next daemon starts.
	srv.Close()
	again, err := New(cfg, nil)
	if err != nil {
		t.Fatalf("New after Close: %v", err)
	}
	again.Close()
}

func TestNewRefusesALiveSocket(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	other := *cfg
	other.DataDir = filepath.Join(t.TempDir(), "data")
	if _, err := New(&other, nil); err == nil || !strings.Contains(err.Error(), "already listening") {
		t.Fatalf("second New on a live socket: %v", err)
	}
}

// Only a refused connection proves a socket is stale. A dial that fails for
// another reason (here EACCES) may be a live daemon, and unlinking its socket
// would leave it running and unreachable.
func TestNewLeavesASocketItCannotProbe(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores the socket's mode")
	}
	cfg := testConfig(t)
	bindStaleSocket(t, cfg.Socket)
	if err := os.Chmod(cfg.Socket, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := New(cfg, nil); err == nil || !strings.Contains(err.Error(), "cannot be probed") {
		t.Fatalf("New over an unprobeable socket: %v", err)
	}
	if _, err := os.Lstat(cfg.Socket); err != nil {
		t.Fatalf("the socket was removed: %v", err)
	}
}

func TestNewRefusesANonSocketFile(t *testing.T) {
	cfg := testConfig(t)
	if err := os.WriteFile(cfg.Socket, []byte("not a socket"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := New(cfg, nil); err == nil || !strings.Contains(err.Error(), "not a socket") {
		t.Fatalf("regular file at socket path: %v", err)
	}
}

func TestStatusDocument(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/status = %s", resp.Status)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}

	var st api.Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.APIVersion != api.Version {
		t.Errorf("apiVersion = %d, want %d", st.APIVersion, api.Version)
	}
	if st.Version != version.Version {
		t.Errorf("version = %q, want %q", st.Version, version.Version)
	}
	if st.Socket != cfg.Socket || st.DataDir != cfg.DataDir {
		t.Errorf("document does not echo the config: %+v", st)
	}
	if st.Peer != "laptop" {
		t.Errorf("peer = %q, want laptop", st.Peer)
	}
	if len(st.Peers) != 2 {
		t.Errorf("peers = %+v, want two", st.Peers)
	}
	if len(st.Groups) != 1 || st.Groups[0].Name != "family" ||
		len(st.Groups[0].Stores) != 1 || st.Groups[0].Stores[0] != "photos" {
		t.Errorf("groups = %+v, want family owning photos", st.Groups)
	}
	if len(st.Stores) != 1 || st.Stores[0].Name != "photos" ||
		st.Stores[0].Group != "family" || st.Stores[0].Sync != config.SyncLocal {
		t.Errorf("stores = %+v, want photos in family, local", st.Stores)
	}
	if want := filepath.Join(cfg.Root, "photos"); st.Stores[0].Root != want {
		t.Errorf("photos root = %q, want %q", st.Stores[0].Root, want)
	}
	// The transport manager reports the declared other peer even before the
	// wire is live (it is dialing or backing off).
	if len(st.Connections) != 1 || st.Connections[0].Peer != "desktop" {
		t.Errorf("connections = %+v, want one entry for desktop", st.Connections)
	}
}

func TestStatusDocumentStoresAlwaysAnArray(t *testing.T) {
	cfg := testConfig(t)
	cfg.Groups = map[string]config.Group{}
	cfg.StoreTree = map[string]config.Store{}
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	rec := httptest.NewRecorder()
	srv.handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/status", nil))
	if !strings.Contains(rec.Body.String(), `"stores":[]`) {
		t.Fatalf("stores missing or null: %s", rec.Body.String())
	}
}

func TestSpaceOverUnixSocket(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)

	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
	}}}
	waitServer(t, client)
	resp, err := client.Get("http://storeboard/v1/space")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET space = %s", resp.Status)
	}
	var space api.Space
	if err := json.NewDecoder(resp.Body).Decode(&space); err != nil {
		t.Fatal(err)
	}
	if len(space.Entries) == 0 {
		t.Fatal("space report is empty")
	}
	var found bool
	for _, entry := range space.Entries {
		if entry.Path == "store" && entry.Configured {
			found = true
		}
	}
	if !found {
		t.Fatalf("space report omits the content store: %+v", space)
	}
}

// The heap profile is a gzipped pprof protobuf, and the doctor names where
// the memory goes.
func TestHeapProfileAndMemoryCheck(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)

	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
	}}}
	waitServer(t, client)
	resp, err := client.Get("http://storeboard/v1/debug/heap")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET heap = %s: %s", resp.Status, body)
	}
	if len(body) < 2 || body[0] != 0x1f || body[1] != 0x8b {
		t.Fatalf("heap profile is not gzipped pprof (%d bytes)", len(body))
	}

	resp, err = client.Get("http://storeboard/v1/doctor")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var doc api.Doctor
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		t.Fatal(err)
	}
	for _, c := range doc.Checks {
		if c.Name == "memory" {
			if !strings.Contains(c.Detail, "live after the last collection") || !strings.Contains(c.Detail, "read cache") {
				t.Fatalf("memory check detail: %q", c.Detail)
			}
			return
		}
	}
	t.Fatalf("doctor has no memory check: %+v", doc.Checks)
}

func waitServer(t *testing.T, client *http.Client) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://storeboard/v1/status")
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("daemon did not become reachable")
}

func TestCleanupStatusIsReadOnly(t *testing.T) {
	cfg := testConfig(t)
	serverOrphan(t, cfg)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)
	client := unixClient(cfg)
	waitServer(t, client)

	resp, err := client.Get("http://storeboard/v1/cleanup")
	if err != nil {
		t.Fatal(err)
	}
	var st api.CleanupStatus
	err = json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET cleanup = %d, %v", resp.StatusCode, err)
	}
	found := false
	for _, o := range st.Orphans {
		found = found || o.Store == "photos-old"
	}
	if !found {
		t.Fatalf("status did not list the orphan: %+v", st.Orphans)
	}
	if orphan := filepath.Join(cfg.Root, "photos-old"); !fileExists(orphan) {
		t.Fatalf("cleanup status deleted %s", orphan)
	}
	if orphanJ := filepath.Join(cfg.DataDir, "journal", "photos-old.ndjson"); !fileExists(orphanJ) {
		t.Fatalf("cleanup status deleted %s", orphanJ)
	}
}

func TestCleanupRemoveOrphansNeedsConfirmation(t *testing.T) {
	cfg := testConfig(t)
	orphanRoot := serverOrphan(t, cfg)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)
	client := unixClient(cfg)
	waitServer(t, client)

	// The old flag is refused outright and removes nothing.
	for _, body := range []string{`{"removeOrphans":true}`} {
		resp, err := client.Post("http://storeboard/v1/cleanup", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: status %d, want 400", body, resp.StatusCode)
		}
		if !fileExists(orphanRoot) {
			t.Fatalf("%s removed orphan data", body)
		}
	}
}

func TestCleanupRejectsPut(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/v1/cleanup", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("PUT cleanup = %s, want 405", resp.Status)
	}
}

func serverOrphan(t *testing.T, cfg *config.Config) string {
	t.Helper()
	orphanRoot := filepath.Join(cfg.Root, "photos-old")
	if err := os.MkdirAll(orphanRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanRoot, "left.txt"), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(cfg.DataDir, "journal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.DataDir, "journal", "photos-old.ndjson"), []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return orphanRoot
}

func unixClient(cfg *config.Config) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
	}}}
}

func postJSON(t *testing.T, client *http.Client, url string, body any, out any) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Post(url, "application/json", strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST = %s", resp.Status)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatal(err)
	}
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func TestUnknownEndpointAndMethod(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	h := srv.handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown endpoint = %d, want 404", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("404 Content-Type = %q, want JSON", ct)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/status", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /v1/status = %d, want 405", rec.Code)
	}
}

func TestRunServesUntilCancelledAndCleansUp(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Run(ctx) }()

	// Wait for the socket to answer, then read the document over it — the
	// real transport, not the handler in isolation.
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.Dial("unix", cfg.Socket)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("socket never came up: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
		},
	}}
	resp, err := client.Get("http://storeboard/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	var st api.Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	if st.APIVersion != api.Version {
		t.Fatalf("apiVersion over the socket = %d, want %d", st.APIVersion, api.Version)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned: %v", err)
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(cfg.Socket); !os.IsNotExist(err) {
		t.Fatalf("socket file still present after close")
	}
}

// The takeover verb acts on the user's files, so it is authorized per
// caller: over the real unix socket the daemon knows who is asking, and the
// folder's owner (here: the test process) is allowed through.
func TestTakeoverOverUnixSocket(t *testing.T) {
	cfg := testConfig(t)
	busy := filepath.Join(t.TempDir(), "remote-docs")
	if err := os.MkdirAll(busy, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(busy, "mine.txt"), []byte("local"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg.StoreTree["docs"] = config.Store{Group: "family", Symlinks: []string{busy}}

	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
			},
		},
	}

	// Wait for the engine to prepare the folders (it reports busy once it has).
	waitBusy := func() bool {
		resp, err := client.Get("http://storeboard/v1/status")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		var st api.Status
		if json.NewDecoder(resp.Body).Decode(&st) != nil {
			return false
		}
		for _, s := range st.Sync {
			if s.Store != "docs" {
				continue
			}
			for _, l := range s.Symlinks {
				if l.Path == busy {
					return l.State == api.SymlinkBusy && l.Busy == api.BusyContent
				}
			}
		}
		return false
	}
	deadline := time.Now().Add(5 * time.Second)
	for !waitBusy() {
		if time.Now().After(deadline) {
			t.Fatal("folder never reported busy")
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp, err := client.Post("http://storeboard/v1/stores/docs/takeover", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST takeover = %s", resp.Status)
	}
	var res api.TakeoverResult
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		t.Fatal(err)
	}
	if res.Moved != 1 || res.State != "replica" {
		t.Fatalf("takeover = %+v, want one entry moved into the replica", res)
	}
	if fi, err := os.Lstat(busy); err != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("declared path is not a symlink after takeover: %v %v", fi, err)
	}
	if b, err := os.ReadFile(filepath.Join(busy, "mine.txt")); err != nil || string(b) != "local" {
		t.Fatalf("content not readable through the link: %q %v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(cfg.Root, "docs", "mine.txt")); err != nil || string(b) != "local" {
		t.Fatalf("content not in the canonical dir: %q %v", b, err)
	}
}

// Without peer credentials the daemon refuses the acting verb outright: it
// cannot tell root from a stranger, so it does not guess.
func TestTakeoverNeedsPeerCreds(t *testing.T) {
	cfg := testConfig(t)
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	ts := httptest.NewServer(srv.handler())
	defer ts.Close()
	resp, err := http.Post(ts.URL+"/v1/stores/photos/takeover", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("takeover without credentials = %s, want 403", resp.Status)
	}
}

// The send verb over the real socket: a file the caller names lands in the
// folder as an ordinary local change, a taken name parks the old file
// instead of losing it, and the answer says where it went.
func TestSendOverUnixSocket(t *testing.T) {
	cfg := testConfig(t)
	root := filepath.Join(cfg.Root, "photos")

	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go srv.Run(ctx)

	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", cfg.Socket)
			},
		},
	}

	// No readiness wait: folders are prepared before the server serves, and
	// a send is an ordinary write into the mount.
	send := func(source, path string) api.SendResult {
		t.Helper()
		body, err := json.Marshal(map[string]string{"source": source, "path": path})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Post("http://storeboard/v1/stores/photos/send", "application/json", strings.NewReader(string(body)))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST send = %s", resp.Status)
		}
		var res api.SendResult
		if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
			t.Fatal(err)
		}
		return res
	}

	first := filepath.Join(t.TempDir(), "holiday.txt")
	if err := os.WriteFile(first, []byte("first"), 0o644); err != nil {
		t.Fatal(err)
	}
	res := send(first, "shared/holiday.txt")
	if res.Path != "shared/holiday.txt" || res.Parked != "" || res.Size != 5 {
		t.Fatalf("send = %+v", res)
	}
	if b, err := os.ReadFile(filepath.Join(root, "shared", "holiday.txt")); err != nil || string(b) != "first" {
		t.Fatalf("sent content = %q, %v", b, err)
	}

	// A second send onto the same name keeps both.
	second := filepath.Join(t.TempDir(), "holiday2.txt")
	if err := os.WriteFile(second, []byte("second"), 0o644); err != nil {
		t.Fatal(err)
	}
	res = send(second, "shared/holiday.txt")
	if res.Parked == "" {
		t.Fatalf("second send = %+v, want the first file parked", res)
	}
	if b, err := os.ReadFile(filepath.Join(root, "shared", "holiday.txt")); err != nil || string(b) != "second" {
		t.Fatalf("destination = %q, %v; want the new content", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(root, res.Parked)); err != nil || string(b) != "first" {
		t.Fatalf("parked = %q, %v; want the old content kept", b, err)
	}

	// Send copies: both originals are still where the caller left them.
	for path, want := range map[string]string{first: "first", second: "second"} {
		if b, err := os.ReadFile(path); err != nil || string(b) != want {
			t.Fatalf("source %s after send = %q, %v; want it untouched", path, b, err)
		}
	}
}

// runServer starts a daemon on cfg and returns a client on its socket.
func runServer(t *testing.T, cfg *config.Config) *http.Client {
	t.Helper()
	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go srv.Run(ctx)
	t.Cleanup(func() {
		cancel()
		srv.Close()
	})
	client := unixClient(cfg)
	waitServer(t, client)
	return client
}

func post(t *testing.T, client *http.Client, url, body string) (int, string) {
	t.Helper()
	resp, err := client.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := resp.Body.Read(buf)
		out.Write(buf[:n])
		if err != nil {
			break
		}
	}
	return resp.StatusCode, out.String()
}

// The send endpoint refuses a relative source: the daemon's working directory
// is its data dir, and it must never guess what the caller meant.
func TestSendRefusesARelativeSource(t *testing.T) {
	cfg := testConfig(t)
	client := runServer(t, cfg)
	code, body := post(t, client, "http://storeboard/v1/stores/photos/send", `{"source": "holiday.txt"}`)
	if code == http.StatusOK || !strings.Contains(body, "absolute") {
		t.Fatalf("relative send = %d %s, want a refusal", code, body)
	}
}

// A malformed body is the caller's mistake and is answered 400 — never decoded
// into zero values (a takeover with path "" means "the first busy path"). An
// oversized one is cut off at the limit.
func TestMalformedAndOversizedBodiesAreRefused(t *testing.T) {
	cfg := testConfig(t)
	client := runServer(t, cfg)
	for _, url := range []string{
		"http://storeboard/v1/cleanup",
		"http://storeboard/v1/stores/photos/takeover",
		"http://storeboard/v1/stores/photos/send",
		"http://storeboard/v1/stores/photos/restore",
	} {
		if code, body := post(t, client, url, `{"path": `); code != http.StatusBadRequest {
			t.Errorf("POST %s with a broken body = %d %s, want 400", url, code, body)
		}
		huge := `{"path": "` + strings.Repeat("x", maxBody) + `"}`
		if code, body := post(t, client, url, huge); code != http.StatusRequestEntityTooLarge {
			t.Errorf("POST %s with a %d-byte body = %d %.80s, want 413", url, len(huge), code, body)
		}
	}
	// An empty body is still "no fields": a bare POST cleanup decodes, and
	// is refused for naming nothing to clean.
	if code, body := post(t, client, "http://storeboard/v1/cleanup", ""); code != http.StatusBadRequest || !strings.Contains(body, "name what to clean") {
		t.Fatalf("POST cleanup with no body = %d %s", code, body)
	}
}

// versions names every file a store ever held: it is authorized like the
// verbs that act on them, not served to anyone who can reach the socket.
func TestVersionsIsAuthorizedPerCaller(t *testing.T) {
	cfg := testConfig(t)
	cfg.Backup = &config.Backup{Enable: true}

	srv, err := New(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.handler())
	resp, err := http.Get(ts.URL + "/v1/stores/photos/versions")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	ts.Close()
	srv.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("versions without credentials = %s, want 403", resp.Status)
	}

	// The store's owner (the test process) is let through over the socket.
	client := runServer(t, cfg)
	resp, err = client.Get("http://storeboard/v1/stores/photos/versions")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("versions as the owner = %s, want 200", resp.Status)
	}
	unknown, err := client.Get("http://storeboard/v1/stores/nope/versions")
	if err != nil {
		t.Fatal(err)
	}
	unknown.Body.Close()
	if unknown.StatusCode != http.StatusNotFound {
		t.Fatalf("versions of an unknown store = %s, want 404", unknown.Status)
	}
}
