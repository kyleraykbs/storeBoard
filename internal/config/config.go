// Package config loads and validates storeboard's JSON configuration.
//
// The file is strict: unknown keys are an error, so a typo can never be
// silently ignored. Absent keys keep their defaults, which makes an empty
// object a valid configuration for a fresh install. The schema is versioned
// like every other JSON surface (configVersion); this build reads exactly
// version 2.
//
// The model: one `root` directory holds flat top-level stores. A store may
// reference any other store by name through `links`; each link is a relative
// presentation path inside the referencing store. Store identity and policy
// belong only to the referenced top-level declaration.
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"codeberg.org/kyleraykbs/storeboard/internal/ignore"
	"codeberg.org/kyleraykbs/storeboard/pkg/api"
)

// ConfigVersion is the only config schema version this build reads.
const ConfigVersion = 2

// ConfigEnvVar points at a configuration file, for deployments that install
// one system-wide (the NixOS module does). An explicit --config still wins,
// and the per-user XDG file is the default when neither is set.
const ConfigEnvVar = "STOREBOARD_CONFIG"

// appName is the directory storeboard keeps its files in under each XDG base.
const appName = "storeboard"

// Sync types. Local holds a full replica that works offline; stream keeps
// only the journal here and serves file contents from a holder through a
// mount, fetched as they are read.
//
// Remote was an older mode: a local copy that synced only while a holder was
// reachable. It is the worst of both - the disk cost of a replica without
// working offline - and stream replaced it. A config that still says remote
// gets stream; the engine migrates the files already on disk (see the
// syncer's migrate.go).
const (
	SyncLocal  = "local"
	SyncRemote = "remote" // accepted, read as SyncStream
	SyncStream = "stream"
)

// normalSync is the mode a declared sync value means.
func normalSync(s string) string {
	switch s {
	case "":
		return SyncLocal
	case SyncRemote:
		return SyncStream
	}
	return s
}

// Peer is a declared device: name lives in its map key, endpoints are the
// host:port addresses other peers dial.
type Peer struct {
	Endpoints []string `json:"endpoints"`
	// SignIn marks a peer of another grid, whose owner shares stores with
	// this machine's person: the hello carries a Sporeprint token for it,
	// from a sign-in kept in Credentials (`storeboard login`).
	SignIn *SignIn `json:"signIn,omitempty"`
}

// SignIn is where to sign in for a peer of another grid.
type SignIn struct {
	// Sporeprint is that grid's Sporeprint, as this machine reaches it
	// (http://amanita.friends:4849).
	Sporeprint string `json:"sporeprint"`
	// Credentials is the file `storeboard login` keeps the sign-in in.
	Credentials string `json:"credentials"`
}

// Friends lets people of this grid's Sporeprint sync, from their own
// devices, the stores they are given (storeboard.read, storeboard.write):
// devices that are not declared peers, and know of no store they may not
// read.
type Friends struct {
	// Listen is where their devices connect: only friends, never a
	// declared peer, are accepted here.
	Listen []string `json:"listen"`
	// Sporeprint is this grid's Sporeprint as people reach it, for
	// `storeboard share`.
	Sporeprint string `json:"sporeprint,omitempty"`
}

// Group is a set of peers that share stores. Every group must include this
// peer.
type Group struct {
	Peers []string `json:"peers"`
	// Holders keep every store of the group in full, whatever its sync
	// says, unless a store names its own (Store.Holders).
	Holders []string `json:"holders,omitempty"`
	// Permissions is the group default for its stores; a store's own
	// declaration overrides it field by field.
	Permissions *Permissions `json:"permissions,omitempty"`
}

// Permissions is the ownership and mode the daemon gives the entries it
// creates for a store. Every field is optional: an empty field falls through
// to the next level — the machine's per-store entry, the store's effective
// declaration (own, then nearest ancestor), the group default, then the
// directory the store's canonical dir lives in. So a store with nothing
// declared is permissioned exactly like its parent directory.
type Permissions struct {
	User  string `json:"user,omitempty"`
	Group string `json:"group,omitempty"`
	Mode  string `json:"mode,omitempty"`
}

// Validate checks a Permissions block's syntax. User and group names are
// resolved at run time, not here: the build-time config check runs in a
// sandbox with no passwd database.
func (p *Permissions) Validate(where string) error {
	if p == nil {
		return nil
	}
	if p.User != "" {
		if _, err := strconv.Atoi(p.User); err != nil && strings.ContainsAny(p.User, "/:\x00") {
			return fmt.Errorf("%s: user %q is not a name or uid", where, p.User)
		}
	}
	if p.Group != "" {
		if _, err := strconv.Atoi(p.Group); err != nil && strings.ContainsAny(p.Group, "/:\x00") {
			return fmt.Errorf("%s: group %q is not a name or gid", where, p.Group)
		}
	}
	if p.Mode != "" {
		if _, err := ParseMode(p.Mode); err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
	}
	return nil
}

// ParseMode parses an octal directory mode ("755", "0755").
func ParseMode(s string) (os.FileMode, error) {
	v, err := strconv.ParseUint(s, 8, 32)
	if err != nil || v > 0o777 {
		return 0, fmt.Errorf("mode %q is not an octal permission mask", s)
	}
	return os.FileMode(v), nil
}

// Backup is a machine's version history: which stores keep one, and how far
// back it reaches.
type Backup struct {
	// Enable turns history keeping on for this machine's stores.
	Enable bool `json:"enable"`
	// Keep is how long a version may live, as a duration with h/d/w/y units
	// ("1y", "90d", "36h"). Empty means one year.
	Keep string `json:"keep,omitempty"`
	// Own also keeps the versions this machine's own changes replace. Without
	// it a version is kept when a change from another machine replaces or
	// deletes it, and the changes made here are kept by the machines they
	// reach.
	Own bool `json:"own,omitempty"`
	// Stores opts individual stores out by id.
	Stores map[string]bool `json:"stores,omitempty"`
}

// ParseKeep parses a keep duration: the usual Go units plus d, w and y, so a
// retention window reads the way it is spoken ("1y", "90d").
func ParseKeep(s string) (time.Duration, error) {
	if s == "" {
		return DefaultKeep, nil
	}
	if strings.HasSuffix(s, "y") {
		n, err := strconv.ParseFloat(strings.TrimSuffix(s, "y"), 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("keep %q: not a duration", s)
		}
		return time.Duration(n * float64(365*24*time.Hour)), nil
	}
	if strings.HasSuffix(s, "w") {
		n, err := strconv.ParseFloat(strings.TrimSuffix(s, "w"), 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("keep %q: not a duration", s)
		}
		return time.Duration(n * float64(7*24*time.Hour)), nil
	}
	if strings.HasSuffix(s, "d") {
		n, err := strconv.ParseFloat(strings.TrimSuffix(s, "d"), 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("keep %q: not a duration", s)
		}
		return time.Duration(n * float64(24*time.Hour)), nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("keep %q: %w", s, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("keep %q: not a duration", s)
	}
	return d, nil
}

// DefaultKeep is the retention window when none is declared.
const DefaultKeep = 365 * 24 * time.Hour

// BackupFor reports whether a store keeps history on this machine and for how
// long (zero duration means the default year).
func (c *Config) BackupFor(store string) (bool, time.Duration, error) {
	if c.Backup == nil || !c.Backup.Enable {
		return false, 0, nil
	}
	if off, ok := c.Backup.Stores[store]; ok && !off {
		return false, 0, nil
	}
	keep, err := ParseKeep(c.Backup.Keep)
	if err != nil {
		return false, 0, fmt.Errorf("backup keep: %w", err)
	}
	return true, keep, nil
}

// Trash is how long deleted and replaced files stay in <dataDir>/trash
// before they are expired, counted from when they arrived there.
type Trash struct {
	// Keep is a duration with h/d/w/y units ("1w", "30d"). Empty follows
	// the backup window, or one year without backup.
	Keep string `json:"keep,omitempty"`
}

// TrashKeep is the trash window: trash.keep when set, else the backup
// window, else the default year.
func (c *Config) TrashKeep() (time.Duration, error) {
	if c.Trash != nil && c.Trash.Keep != "" {
		d, err := ParseKeep(c.Trash.Keep)
		if err != nil {
			return 0, fmt.Errorf("trash keep: %w", err)
		}
		return d, nil
	}
	if c.Backup != nil && c.Backup.Enable {
		d, err := ParseKeep(c.Backup.Keep)
		if err != nil {
			return 0, fmt.Errorf("backup keep: %w", err)
		}
		return d, nil
	}
	return DefaultKeep, nil
}

// Cache, per machine, is the memory streamed stores keep recently read file
// data in: one budget shared by every mount, emptied of whatever nobody has
// read for a while.
type Cache struct {
	// Enable false keeps nothing: every read is fetched from a holder,
	// including a viewer reopening the file it just read. Unset is on.
	Enable *bool `json:"enable,omitempty"`
	// MaxBytes bounds the cache across every mount. Unset is 128 MiB.
	MaxBytes int64 `json:"maxBytes,omitempty"`
	// Idle is how long a block nobody reads stays, as a Go duration ("30s",
	// "2m"). Unset is one minute.
	Idle string `json:"idle,omitempty"`
}

// The cache when none is declared.
const (
	DefaultCacheBytes = 128 << 20
	DefaultCacheIdle  = time.Minute
)

// CacheSettings is the streamed mounts' cache: its size in bytes (zero when
// caching is off) and how long an unread block stays.
func (c *Config) CacheSettings() (maxBytes int64, idle time.Duration, err error) {
	maxBytes, idle = DefaultCacheBytes, DefaultCacheIdle
	cc := c.Cache
	if cc == nil {
		return maxBytes, idle, nil
	}
	if cc.MaxBytes < 0 {
		return 0, 0, fmt.Errorf("cache maxBytes %d: must not be negative (enable = false turns the cache off)", cc.MaxBytes)
	}
	if cc.MaxBytes > 0 {
		maxBytes = cc.MaxBytes
	}
	if cc.Idle != "" {
		d, perr := time.ParseDuration(cc.Idle)
		if perr != nil {
			return 0, 0, fmt.Errorf("cache idle %q: %w", cc.Idle, perr)
		}
		if d <= 0 {
			return 0, 0, fmt.Errorf("cache idle %q: must be longer than zero", cc.Idle)
		}
		idle = d
	}
	if cc.Enable != nil && !*cc.Enable {
		maxBytes = 0
	}
	return maxBytes, idle, nil
}

// CPU bounds the daemon's share of the processor. A sync daemon is
// background work: left to itself, Go runs on every core, and a rescan of a
// large store plus the collection after it took half of a 16-thread desktop
// in a burst - enough to stall a game. Both knobs apply to the daemon
// (storeboardd) only, never to an app that embeds the engine.
type CPU struct {
	// Threads is how many OS threads may run Go code at once (GOMAXPROCS),
	// which also bounds the garbage collector. Unset is 2; 0 means every
	// core. A GOMAXPROCS environment variable overrides it.
	Threads *int `json:"threads,omitempty"`
	// Nice is the daemon's scheduling niceness, 0 to 19: higher yields more
	// readily to everything else. Unset is 10. The kernel derives disk I/O
	// priority from it too.
	Nice *int `json:"nice,omitempty"`
}

// The CPU bounds when none are declared.
const (
	DefaultCPUThreads = 2
	DefaultCPUNice    = 10
)

// CPUSettings is the daemon's thread bound (0: no bound) and niceness.
func (c *Config) CPUSettings() (threads, nice int, err error) {
	threads, nice = DefaultCPUThreads, DefaultCPUNice
	cc := c.CPU
	if cc == nil {
		return threads, nice, nil
	}
	if cc.Threads != nil {
		if *cc.Threads < 0 {
			return 0, 0, fmt.Errorf("cpu threads %d: must not be negative (0 means every core)", *cc.Threads)
		}
		threads = *cc.Threads
	}
	if cc.Nice != nil {
		if *cc.Nice < 0 || *cc.Nice > 19 {
			return 0, 0, fmt.Errorf("cpu nice %d: must be between 0 and 19", *cc.Nice)
		}
		nice = *cc.Nice
	}
	return threads, nice, nil
}

// StreamPolicy is how a `remote` store behaves when no holder answers.
type StreamPolicy string

const (
	// StreamQueueUnbounded accepts offline writes without a byte limit.
	StreamQueueUnbounded StreamPolicy = "unbounded"
	// StreamQueueCapped accepts offline writes only within MaxQueuedBytes.
	StreamQueueCapped StreamPolicy = "capped"
	// StreamQueueReadOnly refuses offline writes; the tree stays visible.
	StreamQueueReadOnly StreamPolicy = "readonly"
)

// OfflineQueue controls queued writes for a streamed store.
type OfflineQueue struct {
	Policy StreamPolicy `json:"policy,omitempty"`
	// MaxBytes bounds a capped queue. Unset means the engine default.
	MaxBytes int64 `json:"maxBytes,omitempty"`
}

// Store is one top-level store declaration. Changing its key creates a new
// store; old canonical data and durable state remain untouched for manual
// migration.
type Store struct {
	Group string `json:"group,omitempty"`
	// Sync is how a machine that is not a holder carries the store.
	Sync string `json:"sync,omitempty"`
	// Holders are the machines that keep the store in full, always: their
	// copy is what a streamed machine reads and uploads to (DESIGN: holders).
	// Empty means the group's.
	Holders     []string          `json:"holders,omitempty"`
	Preferred   string            `json:"preferred,omitempty"`
	Offline     *OfflineQueue     `json:"offline,omitempty"`
	Symlinks    []string          `json:"symlinks,omitempty"`
	Permissions *Permissions      `json:"permissions,omitempty"`
	Links       map[string]string `json:"links,omitempty"`
	// Ignore lists paths that are not part of the store (build output,
	// caches): never indexed, sent, applied or deleted. Patterns are a
	// gitignore subset - see internal/ignore.
	Ignore []string `json:"ignore,omitempty"`
}

// Config is the complete configuration, shared by the daemon and the CLI.
type Config struct {
	// ConfigVersion pins the schema. A file that declares another version is
	// an error, never a best-effort parse.
	ConfigVersion int `json:"configVersion"`

	// Root is the one directory the bytes live in: every store's canonical
	// dir is <root>/<store>, and the tree below it is made of symlinks. It
	// is a plain container, not a store.
	Root string `json:"root"`

	// DataDir is the one storage directory for daemon state: blob store,
	// journals, index, trash, history.
	DataDir string `json:"dataDir"`

	// Socket is the unix socket the daemon serves /v1 on and the CLI dials.
	Socket string `json:"socket"`

	// Peer is this machine's name. Empty is allowed only while no groups
	// are declared; it then defaults to the hostname.
	Peer string `json:"peer"`

	// Peers are the declared devices, by name.
	Peers map[string]Peer `json:"peers"`

	// Groups bind peers together around stores.
	Groups map[string]Group `json:"groups"`

	// StoreTree is the store tree, by id. Ids are globally unique and name
	// the canonical directory under root.
	StoreTree map[string]Store `json:"stores"`

	// Friends, per machine, accepts other people's devices (see Friends).
	Friends *Friends `json:"friends,omitempty"`

	// People, per machine, gives people their own stores (see People).
	People *People `json:"people,omitempty"`

	// Backup, per machine, keeps a thinned history of every file's versions.
	// A store that is streamed on this machine keeps none.
	Backup *Backup `json:"backup,omitempty"`

	// Trash, per machine, sets how long the trash keeps what deletes and
	// overwrites left behind.
	Trash *Trash `json:"trash,omitempty"`

	// Cache, per machine, bounds the memory streamed mounts keep recently
	// read file data in (see Cache).
	Cache *Cache `json:"cache,omitempty"`

	// CPU, per machine, is how much of the processor the daemon may take
	// (see CPU).
	CPU *CPU `json:"cpu,omitempty"`

	// Permissions overrides, per store on THIS machine, the ownership and
	// mode the daemon gives the store's entries.
	Permissions map[string]Permissions `json:"permissions,omitempty"`

	// ByHand marks what WithByHand merged in, as "kind name", and Base is the
	// config without it. Neither is read from the config file.
	ByHand map[string]bool `json:"-"`
	Base   *Config         `json:"-"`

	// RequestedBy names, for stores merged from runtime requests
	// (WithRequested), who asked. It is never read from the config file.
	RequestedBy map[string]string `json:"-"`

	// Learn, per machine, is what happens to stores peers offer (see
	// Learn).
	Learn *Learn `json:"learn,omitempty"`

	// LearnedFrom names, for stores merged from offers (WithLearned), the
	// peers that offered them; LearnedGroups are the groups made for them.
	// Neither is read from the config file.
	LearnedFrom   map[string][]string `json:"-"`
	LearnedGroups map[string]bool     `json:"-"`
}

type StoreView struct {
	ID    string
	Group string
	// Sync is how this machine carries it: local on a holder.
	Sync string
	// Holders are the store's, else its group's.
	Holders     []string
	Preferred   string
	Offline     *OfflineQueue
	Symlinks    []string
	Links       map[string]string
	Permissions *Permissions
	Ignore      []string
	Dir         string
}

// DefaultRoot is where the store tree lives when the config does not say.
func DefaultRoot() string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		if dir := DefaultDataDir(); dir != "" {
			return filepath.Join(dir, "root")
		}
		return "Storeboard"
	}
	return filepath.Join(home, "Storeboard")
}

// Default returns the built-in configuration with the XDG defaults filled in.
func Default() *Config {
	return &Config{
		ConfigVersion: ConfigVersion,
		Root:          DefaultRoot(),
		DataDir:       DefaultDataDir(),
		Socket:        DefaultSocketPath(),
		Peers:         map[string]Peer{},
		Groups:        map[string]Group{},
		StoreTree:     map[string]Store{},
		Permissions:   map[string]Permissions{},
	}
}

// DefaultPath is $XDG_CONFIG_HOME/storeboard/config.json. It is empty when no
// config directory can be determined.
func DefaultPath() string {
	dir, err := os.UserConfigDir()
	if err != nil || dir == "" {
		return ""
	}
	return filepath.Join(dir, appName, "config.json")
}

// DefaultDataDir is $XDG_DATA_HOME/storeboard. It is empty when no data
// directory can be determined.
// StateDirName is the directory inside a store root that holds the daemon's
// state: blobs, journals, history and trash. It sits under the root so a
// store's data is entirely in one place. Store names may not begin with a
// dot, so it can never be mistaken for a store.
const StateDirName = ".storeboard"

// DefaultDataDir is the XDG state location, used when a config names neither
// root nor dataDir (the CLI only needs a socket).
func DefaultDataDir() string {
	dir := os.Getenv("XDG_DATA_HOME")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil || home == "" {
			return ""
		}
		dir = filepath.Join(home, ".local", "share")
	}
	return filepath.Join(dir, appName)
}

// DefaultSocketPath is $XDG_RUNTIME_DIR/storeboard.sock: per user, and gone
// on logout, so a crashed daemon never leaves a stale socket across
// sessions. With no runtime directory it falls back next to the data dir.
func DefaultSocketPath() string {
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, appName+".sock")
	}
	if dir := DefaultDataDir(); dir != "" {
		return filepath.Join(dir, appName+".sock")
	}
	return ""
}

// SystemConfigPath is the system-wide config the NixOS module installs.
// The CLI uses it as a last resort when neither a per-user file nor the
// environment names one — an environment variable only reaches sessions
// that sourced /etc/set-environment, and a shell spawned without that
// (an agent shell, a terminal inside an editor) would otherwise resolve to
// a per-user default socket no system daemon is listening on.
var SystemConfigPath = "/etc/storeboard/config.json"

// ResolvePath decides which configuration file to load: the explicit flag,
// then an existing per-user file — the more specific declaration beats a
// system-wide default, so a home-manager configuration wins over the
// NixOS module's /etc file — then the environment, then the system file
// itself. An empty result means Load falls back to DefaultPath().
func ResolvePath(explicit string) string {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return trimmed
	}
	if p := DefaultPath(); p != "" {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	if env := strings.TrimSpace(os.Getenv(ConfigEnvVar)); env != "" {
		return env
	}
	if _, err := os.Stat(SystemConfigPath); err == nil {
		return SystemConfigPath
	}
	return ""
}

// Load reads the configuration from path. An empty path selects DefaultPath();
// a missing file at that location is not an error and yields Default(). A path
// given explicitly must exist.
func Load(path string) (*Config, error) {
	explicit := path != ""
	if !explicit {
		path = DefaultPath()
		if path == "" {
			return nil, fmt.Errorf("cannot determine config directory; pass --config")
		}
	}

	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) && !explicit {
			return Default(), nil
		}
		return nil, fmt.Errorf("open config: %w", err)
	}
	defer f.Close()

	raw, err := io.ReadAll(f)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	return Parse(raw)
}

// Parse reads a configuration from JSON text: the same strict decoding,
// defaulting and validation Load applies to a file, exposed so an embedder
// (the Android app, whose config arrives as a string) uses one code path.
func Parse(raw []byte) (*Config, error) {
	// Decode into an empty config, not Default(): every default that depends
	// on another field (root, dataDir) has to be computed from what the file
	// actually says, not from the XDG guess.
	cfg := &Config{ConfigVersion: ConfigVersion}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, fmt.Errorf("parse config: trailing data after JSON value")
	}

	// An explicitly blanked string falls back to the default; JSON cannot
	// distinguish "absent" from "empty" when decoding into filled defaults.
	if cfg.Root == "" {
		cfg.Root = DefaultRoot()
	}
	// Daemon state belongs with the stores: blobs, journals, history and trash
	// are store data, not user data, so an unset dataDir follows the root
	// instead of the XDG guess. A store root on a pool then keeps everything
	// on that pool, and no part of a store can land on another disk because a
	// separate default said so.
	if cfg.DataDir == "" {
		cfg.DataDir = filepath.Join(cfg.Root, StateDirName)
	}
	if cfg.Socket == "" {
		cfg.Socket = DefaultSocketPath()
	}
	// Paths are compared with each other below (dataDir against the store
	// dirs) and against the daemon's own view: "/srv/sb/" and "/srv/sb" must
	// be one root, or the dataDir checks are trivially sidestepped by a slash.
	for _, p := range []*string{&cfg.Root, &cfg.DataDir, &cfg.Socket} {
		if *p != "" {
			*p = filepath.Clean(*p)
		}
	}

	// Maps decode into whatever the file leaves behind (or nil when absent);
	// normalize so callers never branch on nil.
	if cfg.Peers == nil {
		cfg.Peers = map[string]Peer{}
	}
	if cfg.Groups == nil {
		cfg.Groups = map[string]Group{}
	}
	if cfg.StoreTree == nil {
		cfg.StoreTree = map[string]Store{}
	}
	if cfg.Permissions == nil {
		cfg.Permissions = map[string]Permissions{}
	}
	for name, g := range cfg.Groups {
		if g.Peers == nil {
			g.Peers = []string{}
			cfg.Groups[name] = g
		}
	}

	// A config that never says who it is gets the hostname: a fresh install
	// with no groups still needs a name for status and, later, the protocol.
	// Declaring any group makes the name explicit — Validate enforces it.
	if cfg.Peer == "" {
		if host, err := os.Hostname(); err == nil {
			cfg.Peer = host
		}
	}
	if len(cfg.Peers) == 0 && cfg.Peer != "" {
		cfg.Peers[cfg.Peer] = Peer{Endpoints: []string{}}
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate reports structural errors in the configuration.
func (c *Config) Validate() error {
	if c.ConfigVersion != ConfigVersion {
		return fmt.Errorf("configVersion %d: this build reads version %d", c.ConfigVersion, ConfigVersion)
	}
	if c.Root == "" {
		return fmt.Errorf("root is empty; cannot determine where the store tree lives")
	}
	if c.Learn != nil && c.Learn.Subscribe != "" && !ValidSubscribe(c.Learn.Subscribe) {
		return fmt.Errorf("learn.subscribe %q: want off, stream or local", c.Learn.Subscribe)
	}
	if !filepath.IsAbs(c.Root) {
		return fmt.Errorf("root %q: path must be absolute", c.Root)
	}
	if c.DataDir == "" {
		return fmt.Errorf("dataDir is empty; cannot determine the XDG data directory")
	}
	if !filepath.IsAbs(c.DataDir) {
		return fmt.Errorf("dataDir %q: path must be absolute", c.DataDir)
	}
	if c.Socket == "" {
		return fmt.Errorf("socket is empty; cannot determine the XDG runtime directory")
	}
	if !filepath.IsAbs(c.Socket) {
		return fmt.Errorf("socket %q: path must be absolute", c.Socket)
	}
	if err := c.checkDataDir(); err != nil {
		return err
	}

	if c.Peer != "" {
		if err := checkName("peer", c.Peer); err != nil {
			return err
		}
		if _, ok := c.Peers[c.Peer]; !ok {
			return fmt.Errorf("peer %q is not declared in peers", c.Peer)
		}
	}

	for name, p := range c.Peers {
		if err := checkName("peer", name); err != nil {
			return err
		}
		for _, ep := range p.Endpoints {
			if err := checkEndpoint(ep); err != nil {
				return fmt.Errorf("peer %q endpoint %q: %w", name, ep, err)
			}
		}
		if si := p.SignIn; si != nil {
			if name == c.Peer {
				return fmt.Errorf("peer %q: signIn is for peers of another grid, not this machine", name)
			}
			if !strings.HasPrefix(si.Sporeprint, "http://") && !strings.HasPrefix(si.Sporeprint, "https://") {
				return fmt.Errorf("peer %q signIn.sporeprint %q: an http(s) address", name, si.Sporeprint)
			}
			if !filepath.IsAbs(si.Credentials) {
				return fmt.Errorf("peer %q signIn.credentials %q: path must be absolute", name, si.Credentials)
			}
		}
	}
	if c.Friends != nil {
		if len(c.Friends.Listen) == 0 {
			return fmt.Errorf("friends.listen is empty: friends' devices would have nowhere to connect")
		}
		for _, ep := range c.Friends.Listen {
			if err := checkEndpoint(ep); err != nil {
				return fmt.Errorf("friends.listen %q: %w", ep, err)
			}
		}
	}

	if err := c.checkPeople(); err != nil {
		return err
	}

	for name, g := range c.Groups {
		if err := checkName("group", name); err != nil {
			return err
		}
		if len(g.Peers) == 0 {
			return fmt.Errorf("group %q: no peers", name)
		}
		for _, member := range g.Peers {
			if _, ok := c.Peers[member]; !ok {
				return fmt.Errorf("group %q: unknown peer %q", name, member)
			}
		}
		for _, h := range g.Holders {
			if !containsString(g.Peers, h) {
				return fmt.Errorf("group %q: holder %q is not one of its peers", name, h)
			}
		}
		if c.Peer == "" {
			return fmt.Errorf("groups are declared but this machine has no peer name; set peer")
		}
		if !containsString(g.Peers, c.Peer) {
			return fmt.Errorf("group %q: this peer %q is not a member", name, c.Peer)
		}
		if err := g.Permissions.Validate(fmt.Sprintf("group %s permissions", name)); err != nil {
			return err
		}
	}

	views := c.StoreViews()
	seenID := map[string]bool{}
	for id := range c.StoreTree {
		seenID[id] = true
		if err := checkName("store", id); err != nil {
			return err
		}
	}
	for _, v := range views {
		seenID[v.ID] = true
		if v.Group == "" {
			return fmt.Errorf("store %q: no group; a top-level store must declare one", v.ID)
		}
		if _, ok := c.Groups[v.Group]; !ok {
			return fmt.Errorf("store %q: unknown group %q", v.ID, v.Group)
		}
		switch v.Sync {
		case SyncLocal, SyncRemote, SyncStream:
		default:
			return fmt.Errorf("store %q: sync %q must be %q or %q", v.ID, v.Sync, SyncLocal, SyncStream)
		}
		for _, h := range v.Holders {
			if !containsString(c.Groups[v.Group].Peers, h) {
				return fmt.Errorf("store %q: holder %q is not in group %q", v.ID, h, v.Group)
			}
		}
		if v.Preferred != "" {
			if _, ok := c.Peers[v.Preferred]; !ok {
				return fmt.Errorf("store %q: preferred peer %q is not declared", v.ID, v.Preferred)
			}
			if !containsString(c.Groups[v.Group].Peers, v.Preferred) {
				return fmt.Errorf("store %q: preferred peer %q is not in group %q", v.ID, v.Preferred, v.Group)
			}
		}
		if err := v.Permissions.Validate(fmt.Sprintf("store %s permissions", v.ID)); err != nil {
			return err
		}
		for _, p := range v.Ignore {
			if err := ignore.Check(p); err != nil {
				return fmt.Errorf("store %q: %w", v.ID, err)
			}
		}
		if v.Offline != nil {
			switch v.Offline.Policy {
			case "", StreamQueueUnbounded, StreamQueueCapped, StreamQueueReadOnly:
			default:
				return fmt.Errorf("store %q: offline policy %q must be %q, %q or %q", v.ID, v.Offline.Policy, StreamQueueUnbounded, StreamQueueCapped, StreamQueueReadOnly)
			}
			if v.Offline.Policy == StreamQueueCapped && v.Offline.MaxBytes <= 0 {
				return fmt.Errorf("store %q: capped offline queue needs a positive maxBytes", v.ID)
			}
			if v.Offline.Policy != StreamQueueCapped && v.Offline.MaxBytes != 0 {
				return fmt.Errorf("store %q: maxBytes needs the capped offline policy", v.ID)
			}
		}
		for target, path := range v.Links {
			if !seenID[target] {
				return fmt.Errorf("store %q link target %q: unknown store", v.ID, target)
			}
			if err := checkRelPath(path); err != nil {
				return fmt.Errorf("store %q link path: %w", v.ID, err)
			}
		}
	}
	var symlinks []struct{ path, store string }
	for _, v := range views {
		for _, sp := range v.Symlinks {
			if !filepath.IsAbs(sp) {
				return fmt.Errorf("store %q symlink %q: path must be absolute", v.ID, sp)
			}
			if filepath.Clean(sp) != sp {
				return fmt.Errorf("store %q symlink %q: path must be clean", v.ID, sp)
			}
			if sp == c.Root || containsPath(sp, c.Root) || containsPath(c.Root, sp) {
				return fmt.Errorf("store %q symlink %q overlaps root %s", v.ID, sp, c.Root)
			}
			symlinks = append(symlinks, struct{ path, store string }{sp, v.ID})
		}
	}
	for i, a := range symlinks {
		for _, b := range symlinks[i+1:] {
			if a.path == b.path {
				return fmt.Errorf("stores %q and %q both claim symlink %q", a.store, b.store, a.path)
			}
			if containsPath(a.path, b.path) || containsPath(b.path, a.path) {
				return fmt.Errorf("symlinks %q and %q nest: one path cannot be inside another", a.path, b.path)
			}
		}
	}
	for _, v := range views {
		seenPaths := map[string]string{}
		for target, path := range v.Links {
			if !seenID[target] {
				return fmt.Errorf("store %q link target %q: unknown store", v.ID, target)
			}
			if other, ok := seenPaths[path]; ok {
				return fmt.Errorf("store %q links %q and %q both appear as %q", v.ID, other, target, path)
			}
			seenPaths[path] = target
			if target == v.ID {
				return fmt.Errorf("store %q links to itself", v.ID)
			}
		}
		// A link is a symlink the daemon creates at its path. With `a: "x"`
		// and `b: "x/y"`, creating b's link means writing through a's — into
		// store a's canonical dir — and which one wins depends on map order.
		for pa, ta := range seenPaths {
			for pb, tb := range seenPaths {
				if containsPath(pa, pb) {
					return fmt.Errorf("store %q links %q (%s) and %q (%s) nest: one link cannot sit inside another", v.ID, ta, pa, tb, pb)
				}
			}
		}
	}
	if err := c.checkLinkCycles(); err != nil {
		return err
	}
	if c.Backup != nil {
		if _, err := ParseKeep(c.Backup.Keep); err != nil {
			return fmt.Errorf("backup keep: %w", err)
		}
		for store := range c.Backup.Stores {
			if !seenID[store] {
				return fmt.Errorf("backup stores: unknown store %q", store)
			}
		}
	}

	if _, err := c.TrashKeep(); err != nil {
		return err
	}
	if _, _, err := c.CacheSettings(); err != nil {
		return err
	}
	if _, _, err := c.CPUSettings(); err != nil {
		return err
	}

	for store, p := range c.Permissions {
		if !seenID[store] {
			return fmt.Errorf("permissions: unknown store %q", store)
		}
		if err := p.Validate(fmt.Sprintf("permissions %s", store)); err != nil {
			return err
		}
	}
	// Last, so a more specific problem is reported first: the files must
	// live in full somewhere, so a store streamed here needs a holder that
	// is not this machine (DESIGN: holders).
	for _, v := range c.StoreViews() {
		if v.Sync != SyncLocal && !slices.ContainsFunc(v.Holders, func(h string) bool { return h != c.Peer }) {
			return fmt.Errorf("store %q is streamed here but names no holder: declare holders (on the store or its group) so its files always live in full on some machine", v.ID)
		}
	}
	return nil
}

// checkDataDir keeps the daemon's state out of the content it indexes. A
// dataDir inside a store's canonical dir is scanned as that store — the
// journals journal themselves and every blob syncs to every peer — and a
// dataDir equal to the root sits where stores do. The one place under the
// root it may live is <root>/.storeboard, the default: store ids may not start
// with a dot, so that name can never be a store, and the orphan report skips
// it. Any other directory under the root would read as an unconfigured store
// today, and as a real one the day a store of that name is declared.
func (c *Config) checkDataDir() error {
	if c.DataDir == c.Root {
		return fmt.Errorf("dataDir %q is the root itself; the default is %s", c.DataDir, filepath.Join(c.Root, StateDirName))
	}
	for id := range c.StoreTree {
		dir := filepath.Join(c.Root, id)
		if c.DataDir == dir || containsPath(dir, c.DataDir) {
			return fmt.Errorf("dataDir %q is inside store %q (%s): the daemon would index its own state", c.DataDir, id, dir)
		}
	}
	if containsPath(c.Root, c.DataDir) && c.DataDir != filepath.Join(c.Root, StateDirName) {
		return fmt.Errorf("dataDir %q is under the root %s: the only state directory allowed there is %s", c.DataDir, c.Root, filepath.Join(c.Root, StateDirName))
	}
	return nil
}

// checkRelPath accepts a clean relative path inside a parent.
func checkRelPath(p string) error {
	if p == "" {
		return fmt.Errorf("path is empty")
	}
	if filepath.IsAbs(p) {
		return fmt.Errorf("path %q must be relative", p)
	}
	clean := filepath.Clean(p)
	if clean != p || clean == "." || clean == ".." || strings.HasPrefix(clean, "../") {
		return fmt.Errorf("path %q must be a clean relative path inside the parent", p)
	}
	return nil
}

func (c *Config) StoreViews() []StoreView {
	out := make([]StoreView, 0, len(c.StoreTree))
	for id, s := range c.StoreTree {
		links := map[string]string{}
		for target, path := range s.Links {
			links[target] = path
		}
		holders := s.Holders
		if len(holders) == 0 {
			holders = c.Groups[s.Group].Holders
		}
		sync := normalSync(s.Sync)
		if slices.Contains(holders, c.Peer) {
			sync = SyncLocal
		}
		out = append(out, StoreView{
			ID:          id,
			Group:       s.Group,
			Holders:     slices.Clone(holders),
			Sync:        sync,
			Preferred:   s.Preferred,
			Offline:     s.Offline,
			Symlinks:    append([]string(nil), s.Symlinks...),
			Links:       links,
			Permissions: mergePerms(nil, s.Permissions),
			Ignore:      slices.Clone(s.Ignore),
			Dir:         filepath.Join(c.Root, id),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (c *Config) checkLinkCycles() error {
	state := map[string]uint8{}
	var visit func(string) error
	visit = func(id string) error {
		if state[id] == 1 {
			return fmt.Errorf("store link cycle involving %q", id)
		}
		if state[id] == 2 {
			return nil
		}
		state[id] = 1
		for target := range c.StoreTree[id].Links {
			if err := visit(target); err != nil {
				return err
			}
		}
		state[id] = 2
		return nil
	}
	for id := range c.StoreTree {
		if err := visit(id); err != nil {
			return err
		}
	}
	return nil
}

// StoreView returns one resolved top-level store.
func (c *Config) StoreView(id string) (StoreView, bool) {
	for _, v := range c.StoreViews() {
		if v.ID == id {
			return v, true
		}
	}
	return StoreView{}, false
}

// PermissionsFor is the declared permissions for a store: the store's own
// declaration wins over its group's default, then the machine override.
func (c *Config) PermissionsFor(store string) *Permissions {
	v, ok := c.StoreView(store)
	var declared, groupDefault *Permissions
	if ok {
		declared = v.Permissions
		groupDefault = c.Groups[v.Group].Permissions
	}
	if IsPersonal(store) {
		groupDefault = &sealed
	}
	out := mergePerms(groupDefault, declared)
	if local, exists := c.Permissions[store]; exists {
		out = mergePerms(out, &local)
	}
	return out
}

// PeerList lists the declared peers, sorted by name, endpoints intact.
// Empty lists stay arrays — the contract says arrays, never null.
func (c *Config) PeerList() []api.Peer {
	out := make([]api.Peer, 0, len(c.Peers))
	for name, p := range c.Peers {
		eps := append([]string(nil), p.Endpoints...)
		if eps == nil {
			eps = []string{}
		}
		out = append(out, api.Peer{Name: name, Endpoints: eps, Source: c.SourceOf(KindMachine, name)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// GroupList lists the declared groups, sorted by name; each group's stores
// are sorted too.
func (c *Config) GroupList() []api.Group {
	views := c.StoreViews()
	out := make([]api.Group, 0, len(c.Groups))
	for name, g := range c.Groups {
		stores := []string{}
		for _, v := range views {
			if v.Group == name {
				stores = append(stores, v.ID)
			}
		}
		sort.Strings(stores)
		peers := append([]string(nil), g.Peers...)
		if peers == nil {
			peers = []string{}
		}
		out = append(out, api.Group{Name: name, Peers: peers, Stores: stores, Holders: g.Holders, Source: c.SourceOf(KindGroup, name)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Stores lists every top-level store with its resolved view, sorted by id.
func (c *Config) Stores() []api.Store {
	views := c.StoreViews()
	out := make([]api.Store, 0, len(views))
	for _, v := range views {
		symlinks := append([]string(nil), v.Symlinks...)
		if symlinks == nil {
			symlinks = []string{}
		}
		out = append(out, api.Store{
			Name:        v.ID,
			Group:       v.Group,
			Sync:        v.Sync,
			Root:        v.Dir,
			Symlinks:    symlinks,
			Links:       v.Links,
			RequestedBy: c.RequestedBy[v.ID],
			Holders:     v.Holders,
			LearnedFrom: c.LearnedFrom[v.ID],
			Source:      c.SourceOf(KindStore, v.ID),
		})
	}
	return out
}

// checkName is the identity rule for peers, groups and stores: a name ends
// up in JSON keys, journal entries and CLI output, so it is an identifier,
// never a path.
func checkName(kind, name string) error {
	if name == "" {
		return fmt.Errorf("%s name is empty", kind)
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.':
		default:
			return fmt.Errorf("%s name %q: not an identifier; use letters, digits, '-', '_' or '.'", kind, name)
		}
	}
	if name == "." || name == ".." {
		return fmt.Errorf("%s name %q is a path element", kind, name)
	}
	if strings.HasPrefix(name, ".") {
		return fmt.Errorf("%s name %q: leading '.' is reserved", kind, name)
	}
	return nil
}

// checkEndpoint accepts host:port — the wire format every declared endpoint
// uses. Bare hostnames are rejected until the protocol picks a default port.
func checkEndpoint(ep string) error {
	host, port, err := cutHostPort(ep)
	if err != nil {
		return err
	}
	if host == "" || port == "" {
		return fmt.Errorf("want host:port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("port %q is not a number in 1-65535", port)
	}
	return nil
}

// cutHostPort splits host:port, including bracketed IPv6 literals.
func cutHostPort(ep string) (string, string, error) {
	if strings.HasPrefix(ep, "[") {
		end := strings.Index(ep, "]")
		if end < 0 {
			return "", "", fmt.Errorf("unterminated IPv6 literal")
		}
		if end+1 >= len(ep) || ep[end+1] != ':' {
			return "", "", fmt.Errorf("want host:port")
		}
		return ep[1:end], ep[end+2:], nil
	}
	host, port, ok := strings.Cut(ep, ":")
	if !ok {
		return "", "", fmt.Errorf("want host:port")
	}
	if strings.Contains(port, ":") {
		return "", "", fmt.Errorf("IPv6 literals must be bracketed")
	}
	return host, port, nil
}

// firstNonEmpty returns the first non-empty string.
func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// mergePerms overlays own on inherited, field by field.
func mergePerms(inherited, own *Permissions) *Permissions {
	if inherited == nil && own == nil {
		return nil
	}
	out := &Permissions{}
	if inherited != nil {
		out.User, out.Group, out.Mode = inherited.User, inherited.Group, inherited.Mode
	}
	if own != nil {
		if own.User != "" {
			out.User = own.User
		}
		if own.Group != "" {
			out.Group = own.Group
		}
		if own.Mode != "" {
			out.Mode = own.Mode
		}
	}
	if out.User == "" && out.Group == "" && out.Mode == "" {
		return nil
	}
	return out
}

// containsPath reports whether outer is a proper ancestor of inner.
// Path-boundary aware: /srv/photos does not contain /srv/photos-old.
func containsPath(outer, inner string) bool {
	outer, inner = filepath.Clean(outer), filepath.Clean(inner)
	if outer == inner {
		return false
	}
	return strings.HasPrefix(inner, outer+string(filepath.Separator))
}

func containsString(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}
