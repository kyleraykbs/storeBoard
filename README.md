# Storeboard

Replicated stores across your own devices: each store keeps healthy copies on
the machines that want it, stores nest without costing anything, and going
offline never loses data.

Status: working. The flake, the daemon, the CLI, the sync engine, the peer
transport and the embedded library build and run, with the invariants in
`DESIGN.md` covered by tests. The Android app builds (engine bound by
gomobile, APK via `scripts/build-android-app.sh`) and has not yet been run
on a device. The event stream is the live edge. `DESIGN.md` holds the
invariants the JSON contracts already pin down.

## Build and run

    nix build              # packages both binaries
    nix run .#storeboard -- version --json
    nix develop            # Go toolchain, gopls, delve, jq

Binaries: `storeboard` (CLI) and `storeboardd` (daemon).

## Layout

- `cmd/`, `internal/`, `pkg/api` — Go. `pkg/api` is the versioned JSON
  contract; every command takes `--json` and prints those shapes verbatim.
- `mobile/` — the engine as a library: gomobile binds this package, so the
  phone runs the same syncer, store and peer wire the daemon does. No local
  socket (an app has no CLI to serve); everything crossing the boundary is
  the JSON the contracts already name.
- `android/` — the app that embeds it (`scripts/build-android-app.sh` builds
  it; its README has the details).
- `nix/` — one NixOS module (daemon + CLI under `services.storeboard`)
  and the home-manager CLI module.
- `agents/` — decisions, structure, terminology for agent sessions.
- `DESIGN.md` — invariants every change is checked against.

## Configuration

Strict JSON; unknown keys are an error. The model, in full in
`config.example.json`:

- `root` — the one directory the bytes live in; a required setting with a
  sane default (`~/Storeboard`). A plain container: every store is a real
  directory at `<root>/<id>`, and the tree below it is made of symlinks.
- `peer` — this machine's name (hostname fallback while no groups exist).
- `peers` — named devices with declared `host:port` endpoints; discovery is
  config-only, the daemon never invents a peer.
- `groups` — peer memberships. A store names a group; a child inherits its
  parent's when it does not.
- `stores` — the tree, by id. Ids are globally unique and name the canonical
  directory under `root`. Each store:
  - `path` — its relpath inside the parent, and the name it appears under
    there. Absent means the id, at the parent's top level. Meaningless at the
    top level, where the canonical dir is the id.
  - `sync` — `local` (a replica that works offline) or `stream` (only the
    file list is kept here; contents are read from a holder through a mount
    as they are opened). Absent inherits the parent's; the top-level default
    is `local`. The old `remote` value is read as `stream`.
  - `symlinks` — absolute paths that become symlinks to the canonical dir.
    Never inherited: a path belongs to one machine. `/home/kyle/Documents`
    becomes a symlink to `~/Storeboard/documents`.
  - `permissions` — ownership and directory mode; overrides the parent field
    by field.
  - `ignore` — paths that are not part of the store (build output, caches):
    never indexed, sent, applied or deleted. A gitignore subset: `target`
    matches a name at any depth, `target/` directories only, `/result`
    only at the store root, and `*`, `?`, `[...]` glob within a name;
    `**` and `!negation` are refused. Adding a pattern drops the matching
    entries from the journal without a tombstone, so nothing is deleted,
    here or on any peer: the files simply stop being part of the store.
  - `stores` — child stores.
- `inheritance` — undeclared means follow the parent. Group, `sync`,
  `permissions` and the backup opt-out all resolve nearest-declared-wins; a
  child only states what makes it different.
- `permissions` — this machine's per-store override. Resolution is field by
  field: machine entry → store's chain → group default → **the directory the
  root lives in** (its owner, its group, its mode), re-read on every scan. So
  with nothing declared, a store is permissioned exactly like the directory
  containing root; `{"user": "kyle"}` on a store whose container is
  root-owned is the common override. Modes are directories only — files keep
  the mode they were synced with.
- `backup` — opt-in per machine, one `keep` window, per-store opt-out by id.
- `cpu` — how much of the processor the daemon takes, per machine. It is
  background work: `threads` (GOMAXPROCS, which also bounds the garbage
  collector; default 2, 0 for every core) and `nice` (0–19, default 10;
  disk I/O priority follows it). A `GOMAXPROCS` environment variable
  overrides `threads`. Applies to `storeboardd`, never to an app embedding
  the engine.
- everything the daemon stores (blobs, journals, history, trash) lives under
  the one `dataDir`.

Validate any file with:

    storeboard --config config.example.json config check --json

Resolution: `--config` > an existing
`$XDG_CONFIG_HOME/storeboard/config.json` > `$STOREBOARD_CONFIG` > the XDG
default. The Nix modules generate and validate the file at build time, so a
bad option value fails nixos-rebuild instead of failing at startup.

There is no migration from configVersion 1. A v1 file is rejected; the store
tree, the root and the symlinks are declared fresh.

## The tree, and sync

- **Every store's bytes live under root.** `<root>/<id>` is a real directory.
  A store's presentation is a symlink (or, at the top level, the canonical
  dir itself).
- **Children are symlinks.** `pictures` with a child at `Bulk` gets a symlink
  at `<root>/pictures/Bulk` → `<root>/bulk`. The scanner never descends into
  a symlink and never journals one, so the parent never indexes the child's
  bytes. Nesting therefore costs nothing: no double indexing, no content-store
  copy of the outer tree.
- **Declared paths are symlinks outward.** A declared foreign symlink may be
  replaced atomically; replacing the link inode never follows or deletes its
  old target. Real non-empty directories, live mounts and ordinary files are
  left alone and reported `busy` (`sync[].symlinks[]`).
- **`local`** stores hold a replica and sync it with every other participant:
  creates, edits and deletes (deletes land in `<dataDir>/trash/<id>/`).
- **`stream`** stores are read from a holder through a FUSE mount at the
  canonical dir; `attached`/`detached` reports whether a holder is reachable.
  Writes through the mount queue durably and upload when a holder returns.
  Recently read data is kept in memory, so a viewer reopening the picture a
  thumbnailer just read is not fetched twice: one budget for every mount
  (`cache.maxBytes`, default 128 MiB), dropped once nobody has read it for
  `cache.idle` (default `1m`). `cache.enable = false` keeps nothing.
- **Changing a store's `sync` is safe.** Local → stream moves the files on
  disk aside (into `<dataDir>/migrating/<id>/`, renames only) before
  mounting, keeps them readable through the mount, and settles each with a
  holder in the background: retired to the trash once a holder has the same
  bytes, uploaded when none does, kept as a conflict copy if the path changed
  concurrently. Stream → local writes queued uploads into the folder as
  files, then fetches the rest like any replica — unless it would not fit on
  the disk, in which case the store stays streamed and `doctor` says why.
- Concurrent edits to one file resolve deterministically on every replica
  (newer wins; the loser is kept as `<name>.conflict-<blob8>`). Deletes and
  conflicts are visible in `status --json` (`.sync[]`).
- The daemon reconciles canonical dirs and declared symlinks every 5 s
  (`STOREBOARD_LINK_INTERVAL` overrides it for tests). Missing canonical dirs
  and links are recreated; empty declared directories become links again;
  non-empty directories, ordinary files and mountpoints remain protected and
  report `busy`.
  resolved values show up in `status` (`sync[].permissions`).
- On Linux (not Android, which keeps polling) a local store's tree is watched (inotify, one watch per directory,
  ignored directories left out): a change is scanned within a second or two,
  and the full rescan becomes a safety net every minute
  (`STOREBOARD_RESCAN_INTERVAL`) for what a watcher cannot see - writes
  through a shared mapping, network and FUSE filesystems. A store that cannot
  be watched (the `fs.inotify.max_user_watches` limit, a root that is not
  mounted, another platform) is polled every 15 s instead and tries to be
  watched again every 10 min; `STOREBOARD_WATCH=0` turns watching off.
  `STOREBOARD_SCAN_INTERVAL` (a duration, e.g. `200ms`) sets the poll for
  tests and tight loops. Stores take turns: each store's poll is offset by an
  even share of the interval, so their walks never land in the same instant.

### Takeover

A declared path that already holds files is never touched automatically.
`storeboard store takeover <name> [--path PATH]` moves its entries into the
store's canonical dir (never overwriting: a name that collides lands under the
deterministic conflict name) and replaces the path with the symlink. The
ordinary scan hands the files to the mesh. Root or the store's owner may run
it; the daemon reads that from the socket's peer credentials, so the
world-writable socket is not a way in.

## Backup

Opt-in per machine (`backup.enable`), with one window (`backup.keep`, default
`1y`, units h/d/w/y) and per-store opt-outs (`backup.stores`). When a change
from another machine is about to replace or delete a file, the one that is
here is copied first, and only then replaced. What you change on this machine
yourself is not copied here: the machines it reaches keep what it replaced.
For a store no other machine holds in full, `backup.own = true` keeps those
versions too. Retention keeps fewer the
further back they go, by when each version was replaced: the last one in each
hour for a day, each day for a week, each week for a month, each month for a
year, each year beyond — and nothing replaced longer ago than the window. The
bigger the file, the fewer: those steps are 2 times as long from 10 MB, 4 from
100 MB, 8 from 1 GB and 16 from 10 GB. Of a file that changes all the time
that is about 45 copies over a year when it is small, 25 of a large photo, 15
of a video and 7 of a disk image of 50 GB. A
file's current version is never dropped. A store this
machine streams keeps no history: its versions belong to the machine
that holds the content, which is what lets one declaration be right everywhere.

A startup collector frees content that nothing references — never a journal's,
a kept version's, an orphan journal's, or a recent write's — and refuses to run
at all when a reference source cannot be read. The trash ages out after
`trash.keep` ("1w", "30d"; unset follows `backup.keep`), counted from when a
file got there.

Both windows run on their own: the trash expires and history thins every
hour, and content nothing references any more is collected right after.
`storeboard cleanup` (or `cleanup status`) only reports: each store's trash
and when it next expires, its old versions and backup copies of current files
with the space only they hold, and stores no longer in the config. Freeing
space before the windows do is explicit; each kind shows what it would remove,
and how much content that leaves unreferenced, then asks:

    storeboard cleanup trash Videos                # empty a store's trash now
    storeboard cleanup trash --older-than 2w       # every store you own
    storeboard cleanup history Projects            # every old version, whatever its age
    storeboard cleanup history Projects --folder app/target --older-than 1w
    storeboard cleanup history Projects --current  # and the backup copy of each file as it is now
    storeboard cleanup orphans                     # asks about each store no longer in the config

`--dry-run` only shows; `--yes` skips the question. Forgetting a store needs
root or the owner of the storeboard root; it removes
what storeboard keeps for it (journal, history, trash, queue) and leaves its
folder under the root to you; it refuses while the store still has unsent
writes queued, unless `--force`.

    storeboard backup list photos "Screenshots/old.png"
    storeboard backup restore photos "Screenshots/old.png" --at 2026-09-01T10:00:00Z
    storeboard backup restore photos "gone.png"     # a deleted file comes back
    storeboard backup restore photos notes.md --to ~/notes.old

`--to` writes a copy instead of a new version, and only where you could have
written it yourself: an existing directory you own (root may write anywhere),
never onto a symlink or someone else's file. It is not available for a store
streamed on this machine — restore into the store and copy the file out.

## Send a file

    storeboard send photos holiday.jpg --as "2026/holiday.jpg"

Copies a local file into a store: from then on it is an ordinary local change
— indexed at once, recorded in the history, synced onwards. The original stays
where it was. Nothing is overwritten; a name already taken parks the existing
file under the same deterministic conflict name the merge uses and reports
where. The daemon does the copying, so the file must be one it can see (the
same machine, in practice) and a regular file you own — not a symlink — and
root or the store's owner is the only caller allowed.

The phone's share sheet is the same verb, one layer down: the app's UI calls
the engine directly (there is no socket inside an app), and a shared file is
copied in and sent into the camera store. `storeboard/mobile` and this command
are two doors onto one operation.

## Query the daemon

    storeboardd --config config.example.json &
    storeboard --config config.example.json status --json | jq .stores

`status --json` is the daemon's `/v1/status` document verbatim (HTTP over
the unix socket); human output is free to change, JSON shapes are not.

`storeboard doctor` checks the daemon over and says what is wrong in words:
free disk, each peer (reachable, clock skew), each store (mount alive, root
not unmounted, queued writes, holder reachable, conflicts, scans), and stalled
transfers, and where the memory goes (live heap, the read cache, journal
entries). It exits non-zero only when a check failed, so it can gate a timer
or a deploy; `--json` is the `/v1/doctor` document.

`storeboard debug heap FILE` saves a heap profile of the daemon
(`/v1/debug/heap`); `go tool pprof -top FILE` shows what holds the memory.
The NixOS module gives the daemon a soft limit, `memoryLimit` (GOMEMLIMIT,
default `1GiB`): without one Go lets the heap reach twice what is live.

## NixOS / home-manager

    # flake.nix
    inputs.storeboard.url = "codeberg.org/kyleraykbs/storeboard";

    # configuration.nix — one options set: runs the daemon and installs the
    # CLI for every user, pointed at the daemon's config via STOREBOARD_CONFIG
    imports = [ inputs.storeboard.nixosModules.storeboard ];
    services.storeboard = {
      enable = true;
      peer = "laptop";
      root = "/srv/storeboard";
      peers = {
        laptop.endpoints = [ "192.168.1.10:4242" ];
        desktop.endpoints = [ "192.168.1.11:4242" ];
      };
      groups.family.peers = [ "laptop" "desktop" ];
      stores.pictures = {
        group = "family";
        symlinks = [ "/home/kyle/Pictures" ];
        stores.bulk = { group = "media"; sync = "stream"; };
      };
    };

    # home-manager — optional, per-user: installs the CLI for one user and
    # writes their XDG config (it wins over the system-wide one)
    imports = [ inputs.storeboard.homeManagerModules.storeboard ];
    programs.storeboard.enable = true;