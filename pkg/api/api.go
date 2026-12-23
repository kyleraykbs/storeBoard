// Package api defines storeboard's versioned JSON contract.
//
// These types are the contract: the daemon serves them under /v1, the CLI
// renders them, and the config file shares the same vocabulary (peers,
// groups, stores, symlinks). Shapes change additively only — within one
// version, a field's meaning never changes and never disappears. Human-
// readable output is free to change; this is not.
//
// Every list field is emitted as an array, never null.
package api

import "time"

// Version is the API version this build speaks.
const Version = 2

// Peer is a named device: who it is and how other peers reach it. Endpoints
// are declared host:port addresses; an empty list means "known, not yet
// addressable".
type Peer struct {
	Name      string   `json:"name"`
	Endpoints []string `json:"endpoints"`
	// Source is where it comes from: "config" (this machine's config, which
	// wins), "by hand" (added here by root), "requested" or "learned".
	Source string `json:"source,omitempty"`
}

// Group is a set of peers that share stores. Stores lists the ids this
// machine resolves to that group.
type Group struct {
	Name   string   `json:"name"`
	Peers  []string `json:"peers"`
	Stores []string `json:"stores"`
	// Holders keep every store of the group in full.
	Holders []string `json:"holders,omitempty"`
	Source  string   `json:"source,omitempty"` // as Peer.Source
}

// Store is one store as this machine sees it. Root is the canonical
// directory, always under the machine's root; Parent and Path describe where
// it appears (a symlink at <parent>/<path>) and are empty at the top level.
// Sync is "local" (a replica that works offline) or "remote" (streamed from
// a holder). Symlinks are the absolute paths declared to point at the
// canonical directory.
type Store struct {
	Name     string            `json:"name"`
	Parent   string            `json:"parent,omitempty"` // retained for additive API compatibility; reusable links have no owner
	Path     string            `json:"path,omitempty"`   // retained for additive API compatibility
	Group    string            `json:"group"`
	Sync     string            `json:"sync"`
	Root     string            `json:"root"`
	Symlinks []string          `json:"symlinks"`
	Links    map[string]string `json:"links"`
	// RequestedBy is set for a store a program requested at runtime instead
	// of one the config declares: the service that asked, or "root".
	RequestedBy string `json:"requestedBy,omitempty"`
	// Holders keep the store in full, always (DESIGN: holders).
	Holders []string `json:"holders,omitempty"`
	// LearnedFrom is set for a store this machine carries because peers
	// offered it (DESIGN: learned stores): the peers that did.
	LearnedFrom []string `json:"learnedFrom,omitempty"`
	Source      string   `json:"source,omitempty"` // as Peer.Source
}

// ByHand is what root added on this machine at runtime (GET /v1/byhand).
type ByHand struct {
	// People is the group people's own stores sync in, and PeopleSource
	// whether the config or a person here chose it; both empty when off.
	People       string `json:"people,omitempty"`
	PeopleSource string `json:"peopleSource,omitempty"`
	// Left says what was added but is not in force, and why.
	Left map[string]string `json:"left"`
}

// Offered is a store peers offered this machine (GET /v1/offers).
type Offered struct {
	Name    string    `json:"name"`
	Group   string    `json:"group"`
	Holders []string  `json:"holders,omitempty"`
	From    []string  `json:"from"`
	Seen    time.Time `json:"seen"`
	// Mode is what this machine does with it: "stream", "local" or "off".
	// Subscribed says it was chosen here rather than by the policy.
	Mode       string `json:"mode"`
	Subscribed bool   `json:"subscribed,omitempty"`
	// Carried is how this machine has it now: "declared" (its config wins),
	// "requested", "learned", or empty.
	Carried string `json:"carried,omitempty"`
}

// Subscribe chooses what to do with an offered store (POST /v1/subscribe).
type Subscribe struct {
	Name string `json:"name"`
	// Sync is "stream", "local", "off", or "" to follow the policy again.
	Sync string `json:"sync"`
}

// Connection is this machine's link to one declared peer, as the daemon
// currently sees it. State is one of: connected, dialing, backoff,
// unaddressed.
type Connection struct {
	Peer     string    `json:"peer"`
	Endpoint string    `json:"endpoint,omitempty"`
	State    string    `json:"state"`
	Since    time.Time `json:"since"`
	Error    string    `json:"error,omitempty"`
	// Version is the peer's build, as its hello said, while connected.
	Version string `json:"version,omitempty"`
	// ClockSkewMs is how far the peer's clock runs ahead of this machine's
	// (negative: behind), measured at the handshake. Conflicts are decided
	// by modification time, so a large skew picks the wrong winner.
	ClockSkewMs int64 `json:"clockSkewMs,omitempty"`
	// Person is set for a friend's device: the Sporeprint account it signed
	// in as (it is not a declared peer).
	Person string `json:"person,omitempty"`
}

// Permissions is a store's resolved ownership and mode: what the daemon gives
// the entries it creates. The values are declared per store and inherited
// from its parent, then overridden per machine, field by field; whatever is
// not declared is inherited from the directory the canonical dir lives in.
// User and group are names where they resolve, numeric ids where they do not;
// Mode is octal.
type Permissions struct {
	User  string `json:"user"`
	Group string `json:"group"`
	Mode  string `json:"mode"`
}

// Busy reasons, StoreSymlink.Busy. The daemon reports which one applies so a
// user (and the CLI) can tell an actionable path from one that belongs to
// something else entirely.
const (
	// BusyContent is a real directory holding the user's files. It is the
	// one busy reason `storeboard store takeover` can resolve.
	BusyContent = "path has content"
	// BusySymlink is a symlink the daemon did not make.
	BusySymlink = "foreign symlink"
	// BusyMount is a live mount point (a samba mount, a tmpfs placeholder).
	BusyMount = "mount point"
	// BusyNoRemove is a directory that is empty but cannot be removed.
	BusyNoRemove = "empty dir cannot be removed"
	// BusyNotDir is a regular file or something else in the way.
	BusyNotDir = "not a directory"
)

// Symlink states, StoreSymlink.State.
const (
	SymlinkLinked = "linked" // the declared path points at the store
	SymlinkBusy   = "busy"   // something else owns it; never touched
	SymlinkAbsent = "absent" // declared but its parent could not be created
)

// StoreSymlink is one declared external path and what the daemon found there.
type StoreSymlink struct {
	Path  string `json:"path"`
	State string `json:"state"`
	Busy  string `json:"busy,omitempty"`
}

// StoreSync is one store's engine state on this machine. State is one of:
// replica (a full local copy that syncs), attached (a remote store with a
// holder reachable), detached (a remote store with no holder reachable — its
// canonical dir stays visible, it simply is not live). Busy carries why a
// declared symlink is not linked; empty otherwise.
//
// The counts describe the work in progress: Entries is the number of live
// paths the store knows (tombstones are retained in the journal but excluded),
// Local how much of it exists here, Pending the difference, Scanning whether a
// walk is running right now, and Receiving how many blobs are arriving.
type StoreSync struct {
	Store       string         `json:"store"`
	Root        string         `json:"root"`
	State       string         `json:"state"`
	Entries     int            `json:"entries"`
	Local       int            `json:"local"`
	Pending     int            `json:"pending"`
	Scanning    bool           `json:"scanning"`
	Receiving   int            `json:"receiving"`
	Conflicts   int            `json:"conflicts"`
	LastScan    time.Time      `json:"lastScan"`
	Permissions Permissions    `json:"permissions"`
	Symlinks    []StoreSymlink `json:"symlinks"`
}

// TakeoverResult reports what `storeboard store takeover` did with a declared
// symlink path that already held the user's own content: how many entries
// moved into the store and where it stands now.
type TakeoverResult struct {
	Store string `json:"store"`
	Path  string `json:"path"`
	State string `json:"state"`
	Root  string `json:"root"`
	Moved int    `json:"moved"`
}

// Status is the daemon's status document, served at GET /v1/status.
type Status struct {
	APIVersion    int          `json:"apiVersion"`
	Version       string       `json:"version"`
	StartedAt     time.Time    `json:"startedAt"`
	UptimeSeconds int64        `json:"uptimeSeconds"`
	Socket        string       `json:"socket"`
	DataDir       string       `json:"dataDir"`
	Root          string       `json:"root"`
	Peer          string       `json:"peer"`
	Peers         []Peer       `json:"peers"`
	Groups        []Group      `json:"groups"`
	Stores        []Store      `json:"stores"`
	Connections   []Connection `json:"connections"`
	Sync          []StoreSync  `json:"sync"`
}

// FileVersion is one recorded version of one file: the blob that holds its
// bytes (content-addressed, so the same bytes are one blob everywhere), when
// this machine recorded it, and what it looked like. Deleted versions carry
// the content the deletion removed, which is what makes a delete restorable.
type FileVersion struct {
	Path    string    `json:"path,omitempty"`
	Time    time.Time `json:"time"`
	Blob    string    `json:"blob,omitempty"`
	Size    int64     `json:"size"`
	MTime   time.Time `json:"mtime,omitempty"`
	Mode    string    `json:"mode,omitempty"`
	Deleted bool      `json:"deleted,omitempty"`
}

// Versions is the answer to `backup list`: a file's recorded versions,
// newest first.
type Versions struct {
	Store    string        `json:"store"`
	Path     string        `json:"path"`
	Keep     string        `json:"keep"`
	Versions []FileVersion `json:"versions"`
}

// RestoreResult reports what a restore did.
type RestoreResult struct {
	Store  string    `json:"store"`
	Path   string    `json:"path"`
	Blob   string    `json:"blob"`
	At     time.Time `json:"at"`
	Copied bool      `json:"copied,omitempty"` // written beside the store rather than restored into it
}

// SendResult reports where a file sent into a store landed. Parked names the
// conflict copy an existing file at that path was moved to, if there was one:
// a send never overwrites.
type SendResult struct {
	Store  string `json:"store"`
	Path   string `json:"path"`
	Parked string `json:"parked,omitempty"`
	Size   int64  `json:"size"`
}

// SpaceEntry reports one on-disk category in the daemon data directory.
type SpaceEntry struct {
	Path       string `json:"path"`
	Bytes      int64  `json:"bytes"`
	Files      int64  `json:"files"`
	Configured bool   `json:"configured"`
}

// Space is a data-directory report. Trash is deleted content retained until
// its normal retention window expires; orphaned entries are data for stores
// no longer present in the active config.
type Space struct {
	APIVersion int          `json:"apiVersion"`
	DataDir    string       `json:"dataDir"`
	TotalBytes int64        `json:"totalBytes"`
	Entries    []SpaceEntry `json:"entries"`
}

// CleanupRequest selects what an explicit cleanup removes. An empty What is
// routine cleanup: retention expiry and collection, what the daemon's timers
// do anyway.
type CleanupRequest struct {
	// What is "", "trash", "history" or "orphans".
	What string `json:"what,omitempty"`
	// Stores limits trash and history to these stores (none: every store
	// the caller owns) and names the orphans to forget (none: all of them).
	Stores []string `json:"stores,omitempty"`
	// OlderThan, a duration with h/d/w/y units, limits trash and history to
	// what is older than that.
	OlderThan string `json:"olderThan,omitempty"`
	// Current, for history, also drops each file's current version - the
	// backup copy of the file as it is now.
	Current bool `json:"current,omitempty"`
	// Deleted, for history, drops only versions of files that are gone.
	Deleted bool `json:"deleted,omitempty"`
	// Folders, for history, limits it to what is in these, relative to the
	// store (none: all of it).
	Folders []string `json:"folders,omitempty"`
	// Except, for history, leaves out what is in these folders.
	Except []string `json:"except,omitempty"`
	// Force, for orphans, forgets a store whose queue still holds unsent
	// writes.
	Force bool `json:"force,omitempty"`
	// DryRun reports what would go and changes nothing.
	DryRun bool `json:"dryRun,omitempty"`
	// RemoveOrphans is the old flag; it is refused (use What "orphans").
	RemoveOrphans bool `json:"removeOrphans,omitempty"`
}

// CleanupStatus is what there is to clean up; reading it changes nothing.
// Content bytes are those only that thing keeps: dropping it frees them.
// SharedBytes is content two of them name, freed only once both go.
type CleanupStatus struct {
	APIVersion        int                   `json:"apiVersion"`
	Stores            []CleanupStoreStatus  `json:"stores"`
	Orphans           []CleanupOrphanStatus `json:"orphans"`
	SharedBytes       int64                 `json:"sharedBytes"`
	UnreferencedBlobs int                   `json:"unreferencedBlobs"`
	UnreferencedBytes int64                 `json:"unreferencedBytes"`
}

// CleanupStoreStatus is one configured store's trash and history.
type CleanupStoreStatus struct {
	Store           string `json:"store"`
	Stream          bool   `json:"stream,omitempty"`
	TrashFiles      int    `json:"trashFiles"`
	TrashBytes      int64  `json:"trashBytes"`
	TrashOldest     string `json:"trashOldest,omitempty"`
	TrashNextExpiry string `json:"trashNextExpiry,omitempty"`
	TrashKeep       string `json:"trashKeep"`
	HistoryKeep     string `json:"historyKeep,omitempty"`
	// OldVersions are versions other than a file's current one (deletion
	// records included); OldVersionBytes the content only they keep.
	OldVersions     int   `json:"oldVersions"`
	OldVersionBytes int64 `json:"oldVersionBytes"`
	// CurrentCopies are the backup copies of files as they are now;
	// CurrentCopyBytes the content only they keep (the files hold the rest).
	CurrentCopies    int   `json:"currentCopies"`
	CurrentCopyBytes int64 `json:"currentCopyBytes"`
}

// CleanupOrphanStatus is a store no longer in the config.
type CleanupOrphanStatus struct {
	Store        string `json:"store"`
	DataFiles    int    `json:"dataFiles"`
	DataBytes    int64  `json:"dataBytes"`
	ContentBytes int64  `json:"contentBytes"`
	Folder       string `json:"folder,omitempty"`
	FolderFiles  int    `json:"folderFiles,omitempty"`
	FolderBytes  int64  `json:"folderBytes,omitempty"`
	UnsentWrites int    `json:"unsentWrites,omitempty"`
}

// CleanupItem is what a cleanup did, or would do, to one store.
type CleanupItem struct {
	Store string `json:"store"`
	What  string `json:"what"`
	// Files is trash files, history versions, or orphan data files.
	Files int `json:"files"`
	// Bytes is what goes directly (trash files, orphan logs); blobs freed
	// as a result are counted in the result's Blobs.
	Bytes int64  `json:"bytes"`
	Note  string `json:"note,omitempty"`
}

// CleanupResult reports what an explicit cleanup removed.
type CleanupResult struct {
	APIVersion   int           `json:"apiVersion"`
	What         string        `json:"what,omitempty"`
	DryRun       bool          `json:"dryRun,omitempty"`
	Items        []CleanupItem `json:"items,omitempty"`
	TrashFiles   int           `json:"trashFiles"`
	TrashBytes   int64         `json:"trashBytes"`
	Versions     int           `json:"versions,omitempty"`
	OrphanStores []string      `json:"orphanStores"`
	OrphanBytes  int64         `json:"orphanBytes"`
	Blobs        int           `json:"blobs"`
	BlobBytes    int64         `json:"blobBytes"`
}

// BrowseEntry is one child of a directory in a store, as the journal knows
// it. Local reports whether the bytes are on this machine; a streamed store's
// files are fetched from a holder when read.
type BrowseEntry struct {
	Name  string    `json:"name"`
	Path  string    `json:"path"`
	Dir   bool      `json:"dir,omitempty"`
	Size  int64     `json:"size"`
	MTime time.Time `json:"mtime,omitempty"`
	Blob  string    `json:"blob,omitempty"`
	Local bool      `json:"local,omitempty"`
}

// Check outcomes, worst last.
const (
	CheckOK   = "ok"
	CheckWarn = "warn"
	CheckFail = "fail"
)

// Check is one finding of `storeboard doctor`: what was looked at, how it
// stands, and what to do about it.
type Check struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
	Hint   string `json:"hint,omitempty"`
}

// Doctor is the daemon's health report: every check, and the worst status
// among them.
type Doctor struct {
	APIVersion int     `json:"apiVersion"`
	Status     string  `json:"status"`
	Checks     []Check `json:"checks"`
}

// CleanupProgress is how far an explicit cleanup is. TotalBytes is 0 while
// what can go is still being worked out.
type CleanupProgress struct {
	Running    bool     `json:"running"`
	What       string   `json:"what,omitempty"`
	Stores     []string `json:"stores,omitempty"`
	FreedBytes int64    `json:"freedBytes"`
	TotalBytes int64    `json:"totalBytes"`
}

// HistoryBreakdown is what a store's old versions are, for choosing which to
// drop: some folders, none inside another, and Rest for everything else.
type HistoryBreakdown struct {
	Store   string          `json:"store"`
	Folders []HistoryFolder `json:"folders"`
	Rest    HistoryFolder   `json:"rest"`
}

// HistoryFolder is one folder's old versions, by age.
type HistoryFolder struct {
	Path string `json:"path,omitempty"`
	// MadeAgain: its name says programs fill it, and can again (build output,
	// installed packages, caches).
	MadeAgain bool          `json:"madeAgain,omitempty"`
	Ages      []HistoryCell `json:"ages"`
}

// HistoryCell counts versions at least as old as OlderThan (empty: any age;
// the same words CleanupRequest takes), and of those the ones of files that
// are gone now.
type HistoryCell struct {
	OlderThan       string `json:"olderThan"`
	Versions        int    `json:"versions"`
	Bytes           int64  `json:"bytes"`
	DeletedVersions int    `json:"deletedVersions"`
	DeletedBytes    int64  `json:"deletedBytes"`
}
