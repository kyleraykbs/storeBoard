
## [2026-10-06] Config model: peers → groups → folders, local mounts
- Decision: config declares `peers` (name → host:port endpoints), `groups`
  (peer membership + folders, each folder with an optional default mount),
  and `mounts` (this machine's per-folder override of a group folder's
  mount). Effective mount: local override → group default →
  `<dataDir>/mounts/<name>`. This machine names itself with `peer`
  (hostname fallback only while no groups are declared). Folder names are
  global across groups; every group must include this peer; endpoints must
  parse as host:port. All state lives under the one `dataDir`.
- Why: user direction — folders belong to groups of peers, each peer picks
  its own local mountpoint, one storage directory owns everything.
- Reversible: yes (pre-release; configVersion stays 1)

## 2026-10-07 — storeboard engine shipped (sync + mounts)

- **Shipped:** the sync engine (storeboard 69a17b0). Content-addressed
  blobs under `<dataDir>/store`; per-folder NDJSON journals replayed into
  memory with per-file version vectors; a scanner (15 s default,
  `STOREBOARD_SCAN_INTERVAL` overrides) that hashes only moved files and
  tombstones vanished ones; index/want/blob/blobEnd sync over the existing
  wire; deletes move to `<dataDir>/trash/<folder>/`; concurrent writes
  resolve deterministically (newer mtime, blob hash breaks ties) with the
  loser parked as `<name>.conflict-<blob8>` and replicated like any file.
- **Mounts:** streamed folders are symlinks into `<dataDir>/views/<name>`
  (attached), swapped to `<dataDir>/detached/<name>` when no holder answers
  (the "dummy dir"), and merged back on reconnect. A path owned by someone
  else (a samba mount, a real dir) is never touched — reported `busy`.
- **Bugs found and fixed while proving it:** local edits must inherit the
  entry's version vector (else every edit looked concurrent); the module's
  sandbox restricted socket families; per-folder operation locks are
  required so applies and mount transitions cannot interleave; libc-free
  cleanup of stale scratch at startup.
- **Reversible:** yes — the engine only touches paths its config declares.

## 2026-10-07 — Folder permissions: declared per folder/group, else inherited

- **Decision:** the daemon owns the permissions of every path it creates for
  a folder. Resolution is field by field: per-folder entry on this machine
  (`permissions.<folder>`) → the group's default (`groups.<g>.permissions`)
  → the directory the mount lives in, re-read on every mount transition and
  scan. Fields are `user` (name or uid), `group` (name or gid) and `mode`
  (octal, directories only — files keep the mode they were synced with).
  Applies to the view and detached dirs and every directory materialised
  under them; the storage chain to the mount target is made traversable
  (0711) so the symlink resolves for the owner. Nix: `services.storeboard.
  permissions` / `groups.<g>.permissions`; the mycelion tag adds a
  folder-level declaration and a per-device override that map to the same
  two JSON levels.
- **Why:** user direction — "permission the folder every time using the same
  perms as its parent dir, with per-folder and per-group overrides in Nix,
  defaulting back to the parent". Streamed mounts sit in root-owned
  directories left over from the samba era, so without the inheritance the
  mount target would be root's and the user could not reach it (the actual
  reported symptom: `Permission denied` on `~/remote/Videos`).
- **Also fixed (found while proving it):** the scanner read size/mtime from
  WalkDir's dirent snapshot but hashed later, so a file caught mid-write was
  journalled as `Size: 0` with a real blob; the timestamp-only absorb path
  never repaired the size, and every later apply of that path parked a false
  conflict copy. Size/mtime/mode are now re-read after hashing, the absorb
  path refreshes size too, and `adoptFile` hashes the bytes it actually
  stores (a mid-write race could previously store a blob under a sum its
  bytes did not describe).
- **Reversible:** yes, within configVersion 1 (new optional keys; omitting
  them restores pure inheritance).

## 2026-10-07 — Trash moves cross filesystems; a failed delete never tombstones

- **Decision:** `applyDelete` reports failure, and the caller records the
  tombstone only when the file actually left the folder. The move into
  `<dataDir>/trash/<folder>/` falls back to copy-then-remove when `rename`
  returns `EXDEV`, because the trash lives under the data directory while
  folder roots can sit on other mounts (amanita's pool hit exactly this).
- **Why:** a rename that fails silently while the tombstone propagates
  leaves the file on disk, the scanner indexes it again as a new version,
  and the delete/resurrect loop never converges — observed live as
  continuous re-sync traffic on projectArchive.
- **Also:** the transport now logs why a link closed (`link closed`,
  peer/direction/error): links to amanita were dying every couple of
  minutes with no daemon restart, and nothing recorded the reason.
- **Reversible:** yes (behavior-preserving for same-filesystem deletes).

## 2026-10-07 — A streamed folder is scanned only while attached

- **Decision:** `scanOnce` skips streamed folders whose state is not
  `attached`, and a detach no longer triggers a scan. The detached dir is a
  scratchpad for offline writes (merged into the view on attach); it is
  never treated as the folder's content.
- **Why:** the detach flips the scanned root from the view to the empty
  scratchpad, so a scan saw every known file as vanished and tombstoned the
  whole folder; the next attach resurrected it with fresh versions, and
  every holder reconnect (~2 min, live) churned the entire dataset — 101 GB
  read in 4 minutes, 37 GB RSS on the client, 40 GB written on the holder,
  and a status socket too starved to answer.
- **Reversible:** yes — the only scanning the change removes is one that
  could only produce false tombstones.

## 2026-10-07 — `storeboard folder takeover`, and what busy now says

- **Decision:** `status` reports *why* a folder is busy (`sync[].busy`, one of
  `path has content` / `foreign symlink` / `mount point` / `empty dir cannot
  be removed` / `not a directory`), and the CLI prints the reason with the
  way out where one exists — `storeboard folder takeover <name>`.
  Takeover handles the one case the user can resolve themselves: a real
  directory holding their files. It moves every entry into the folder's
  offline mount (the same landing zone offline writes use), replaces the
  path with the mount symlink, and, when a holder answers, runs the ordinary
  attach so the merge and the push to the mesh happen with no special path.
  Without a holder the mount simply stays offline and the reconnect merges.
  Collisions are parked under the deterministic conflict name, never
  overwritten; a crash mid-way leaves the path busy and the same command
  resumes. Refused for foreign symlinks and live mounts (unmount first).
- **Authorization:** the verb acts on the user's files, so the daemon
  authorizes per caller through unix peer credentials (SO_PEERCRED): root or
  the folder's owner, and a refusal when the uid cannot be read. This
  satisfies DESIGN invariant 10, which is amended to state the rule as
  per-caller authorization rather than "no acting verb at all".
- **Why:** user request — the busy reason was opaque, and telling someone to
  delete a directory is a data-loss instruction. Takeover turns the refusal
  into a supported migration that keeps every byte.
- **Reversible:** yes (a new verb and an additive status field; no config or
  wire change).

## 2026-10-07 — Identical bytes are never a conflict, in the merge too

- **Decision:** when the merge finds the same path on both sides, it compares
  content before calling it a conflict. Byte-identical files collapse into
  one (the newer timestamp survives, the same rule the mesh uses to pick a
  winner), and only genuinely different bytes produce a `.conflict-*` copy.
- **Why:** the merge compared size and mtime first and stopped there, so
  identical screenshots whose mtimes had moved (copied files, materialised
  files, clocks) each produced a conflict copy — observed live as
  `Screenshot from ….png.conflict-<blob8>` next to the original it matched
  byte for byte. Every other park site in the engine (incoming blob, index
  merge) was already content-based; this one was the outlier.
- **Reversible:** yes — strictly fewer copies, nothing else changes.

## 2026-10-07 — Overlapping mounts warn; identical mounts fail; folders can be device-scoped

- **Decision:** `config check` rejects two folders whose effective mounts are
  *equal* (no defined outcome) and *warns*, in the CLI report and the daemon
  log, when they nest — the user asked for that shape deliberately: a pool
  root on the holder plus the subtrees other machines stream. Folders stay a group
  property, and the tag gains `storeboard.groups.<g>.folders.<f>.devices`
  (null = every member) so a folder can be carried by specific devices only
  — the folder then simply does not exist elsewhere, which the wire already
  tolerates (a peer without a folder ignores its index).
- **Why:** the user asked whether a `mainpool` folder at `/mainpool`
  alongside folders at `/mainpool/kyle/...` works. Mechanically it does:
  writes are temp-then-rename, content is content-addressed, and the
  holder's filesystem mediates, so the shape converges. It costs, though:
  on the holder every file is indexed by two folders (two journals, two
  scans, two broadcasts, two writers per path) and its content store takes
  a copy of the outer tree; a client that carries both materialises the
  inner trees twice. An error made the tradeoff undecidable for the user,
  who wants it; a warning makes it visible in every build and startup log.
- **Not solved by this:** a *browsable whole-pool view* on a client — every
  folder a device carries is still a full replica or a full streamed
  mirror. That needs on-demand fetch (FUSE work on the DESIGN list), or a
  network mount in the meantime.
- **Reversible:** the guard, yes; the `devices` option is additive.

## 2026-10-07 — storageDir: content location decoupled from the mount point

- **Decision:** `storageDir` (machine-level, overridable per group) puts every
  folder's content at `<storageDir>/<folder>`, with the mount path a symlink
  to it — for replicas and streamed folders alike. Absent (the default) keeps
  the original layout: a replica's content is the mount directory itself, a
  streamed folder's under the data directory. A folder with content still at
  its mount path is migrated into the storage directory on the next
  transition: entry by entry, recursive, never overwriting (a colliding name
  is parked under the deterministic conflict name), so a crash mid-way
  resumes and nothing is lost. Nix: `services.storeboard.storageDir` and
  `groups.<g>.storageDir`; the tag adds a group declaration and a per-device
  override (the device's value becomes that group's storageDir for its host).
- **Why:** the user's ask — "we never have this nesting issue": with roots of
  the form `<storageDir>/<folder>` no two folders can index the same bytes,
  whatever the mounts look like, so the pool-root-plus-subtrees shape stops
  costing double indexing. It also makes the mount a pure view: the mount
  point can sit anywhere, and content lives where the config says.
- **Rejected shapes:** mount == its own storage root (a self-symlink) is a
  config error; storage dirs must be absolute.
- **Reversible:** yes — the option is additive and null restores the old
  layout; migration is a move, so pointing the config back moves nothing
  (the content stays where it was put).

## 2026-10-07 — storageDir defaults to <dataDir>/storage; "" is the old layout

- **Decision:** an absent `storageDir` no longer means "content at the mount
  path" — it means the default, `<dataDir>/storage` (group override still
  wins). The original layout is reachable by setting `storageDir` to the
  empty string explicitly, which is how the pre-storage tests pin their
  behaviour and how anyone keeps a replica's content at the mount. The
  NixOS module computes the same default, so the sandbox grants exactly the
  path the daemon writes.
- **Why:** user direction — "the storageDir path has a sane default". With
  roots of the form `<storageDir>/<folder>`, nesting stops mattering by
  default, and content lands where the config says; the explicit "" keeps a
  supported escape hatch instead of a silent behaviour switch.
- **Also fixed:** `Load` decoded into `Default()`, so a config that declared
  its own `dataDir` still got the XDG-based storage default. Defaults are now
  computed after decoding, from what the file actually says.
- **Migration note:** with the default in place, every existing folder whose
  content sits at its mount path migrates into `<dataDir>/storage/<folder>`
  on the next transition (rename when the filesystems match, otherwise a
  copy), and the mount path becomes a symlink. Documented in README/DESIGN.
- **Reversible:** yes — the option is additive; moving content back is a
  move, and the mount can be pointed anywhere.

## 2026-10-07 — Storage-backed folders keep their mount on the view

- **Decision:** a streamed folder with a storage directory never swaps its
  mount path: the view (the storage root) is where the content already lives,
  so the path shows it whether or not a holder is reachable, offline writes
  land in the folder directly, and the folder is scanned at all times. State
  still reports `attached`/`detached` (is a holder reachable), but the mount
  no longer changes with it. Folders *without* a storage directory keep the
  original dummy-dir-and-merge behaviour.
- **Why:** found while testing the default-storage migration — after a
  migration the mount pointed at the empty scratchpad while the content sat
  in storage, which is exactly the "my files vanished" surprise, and it kept
  the whole root-flip class (scratchpad tombstones, merge-back) alive for no
  reason. With the mount fixed on the view there is no root flip to get wrong.
- **Invariant 13 amended** accordingly: never dangle still holds; "replaced by
  an empty dummy dir" is now the behaviour of the layout without a storage
  directory, not the universal rule.
- **Reversible:** yes (the old path is one branch); it changes only what a
  folder shows while no holder answers, never what is stored.

## 2026-10-09 — Deletions are asserted, and the tests that pin every incident

- **Decision:** a scan tombstones only where absence is evidence. Replicas own
  their root. A streamed folder may tombstone only while it is live (state
  attached with a holder answering) and never an entry whose blob this machine
  does not hold; every skip is logged with a count. The first rule's absence
  is what let an empty storage root delete 448 files across the mesh; the
  second covers the fresh-client variant. Both are tested in both directions:
  the detached/materialised case must survive, the live case must propagate.
- **Tests added for the day's failures** (each verified to fail against the
  old behaviour where a revert was practical):
  - tombstone storm: `TestScanNeverTombstonesUnmaterialisedEntries`,
    `TestStreamedFolderTombstonesOnlyWhileLive`;
  - upgrade paths: `TestLegacyViewMigratesIntoStorage`,
    `TestLegacyViewMovesWhileDetached`, `TestStorageMigrationFromMountPath`;
  - layout: `TestStorageBackedReplica`, `TestStorageBackedStreamedMergesOnReconnect`,
    `TestStorageBackedStreamedMigratesMountContent`, `TestStorageChainIsTraversable`,
    `TestStorageMountRefusesForeignSymlink`;
  - false conflicts: `TestMergeDetachedIdenticalContentIsNotAConflict`,
    `TestMergeDetachedDifferentContentStillConflicts`,
    `TestScanRepairsAStaleSizeWithoutNewVersion`;
  - availability: `TestSnapshotNeverWaitsOnTheScanLock`,
    `TestProgressIsVisibleWhileWorking`;
  - mount lifecycle: `TestDetachedFolderDoesNotTombstoneItsContent`,
    `TestTrashAcrossFilesystems`, `TestMountInheritsParentPermissions` and the
    permission set, `TestEmptyMountPathIsAdopted`, `TestForeignMountPathIsLeftAlone`;
  - end to end: the smoke's takeover, storage-migration and permission sections.
- **Why:** user request — "add tests so what happened before never happens
  again". Every incident of the day now has a test that describes it in its
  name and fails on the code that caused it.
- **Reversible:** tests only.

## 2026-10-09 — Backup: version history, thinning retention, and a collector

- **Decision:** opt-in per machine (`backup.enable`), one `keep` window
  (default one year, parsed as `1y`/`90d`/`4w`/`36h`), per-folder opt-out by
  name. Every version transition (local edit, incoming apply, delete — local
  or remote) appends a line to `<dataDir>/history/<folder>.ndjson`
  referencing the blob; the content store is already append-only, so the
  bytes were always there — this is the index that makes them recoverable.
  Retention keeps the newest version of each hour for a day, each day for a
  week, each week for a month, each month for a year, each year beyond — and
  nothing older than `keep`; the current version is never dropped. The
  collector runs at startup and frees blobs nothing references, refusing to
  act when a reference source cannot be read; the trash ages out by the same
  window. `storeboard backup list|restore` reads and restores it, `--at` or
  `--blob` picking a version, `--to` writing a copy instead of restoring.
- **Why:** user request: "each machine keeps a certain number of versions …
  sparser and sparser … no files sticking around past the file deadline
  1 year … a single configurable option for keep duration … restore through
  the CLI". Streaming machines ignoring backup came from the user in the same
  breath: a mirror should not accumulate versions of content it does not
  hold, which also means one declaration is right on every machine.
- **Reversible:** yes — turning `backup` off keeps the existing history files,
  and the collector reads them off disk as references exactly as it does
  orphan journals, so nothing a history points at is ever collected while the
  file exists (re-enabling makes those versions listable and restorable
  again).

## 2026-10-15 — The phone is a peer: the engine as a library

- **Decision:** the Android app embeds the engine (`mobile/`, bound by
  gomobile) instead of talking to a daemon: the same syncer, store and peer
  wire, with a boundary of JSON strings because that is what gomobile
  carries natively and it is the contract the daemon already serves
  (invariant 17). No local socket inside the app — there is no CLI to serve
  — and the acting verbs authorize the app's own uid, which is the owner of
  the folders the app created. `send` came out of the same work as a
  first-class verb: the share sheet needs it, the desktop wants it, and a
  send never overwrites — a taken name parks the existing file under the
  deterministic conflict name and reports where.
- **Why:** user request — "make an android app … the phone a full peer …
  engine inside the app". A thin client would be a second implementation of
  sync; embedding means the camera roll, the journals and the history are
  hosted by the phone, so a phone with no signal still has its files. The Go
  side was already pure and CGO-free for exactly this.
- **Reversible:** yes — `mobile/` is additive; deleting it leaves the daemon
  and the CLI untouched. `send` is additive on the wire and in the CLI, with
  `apiVersion` unchanged.
- **Open:** the app builds — the bind, the Java surface and the APK are
  verified — but nothing has run it on a device yet; and the `DCIM/`
  adoption decision is Kyle's. Both in NOTES and TODO.

## 2026-10-23 — Stores: one root, a flat namespace, and a tree of symlinks

- **Decision:** configVersion 2 replaces peers→groups→folders with
  `root` + a tree of `stores` + per-store `symlinks`. Every store's bytes live
  at `<root>/<id>` (a real dir, flat under the root); a child store is shown
  inside its parent as a symlink at its `path` (default: its id); a declared
  `symlinks` entry is an absolute path linked to the canonical dir. `sync` is
  `local` or `remote` per store; undeclared fields inherit from the parent
  (group, sync, permissions, backup opt-out). `mounts`, `keepOffline`,
  `storageDir` and the group folder `mount` are gone. `apiVersion` is 2.
- **Why:** user direction — "decouple the mountpoints from where the data is
  stored": a path is a name for a store, never its home. Nesting is
  structural, and since the scanner skips symlinks the parent never indexes
  the child, so the old double-indexing warning and the `mainpool` tradeoff
  disappear. The mount state machine, views, detached dirs and storage
  migration are deleted.
- **No migration:** user direction — "I don't want migration, leave the
  current files alone". A v1 config is rejected; content is never moved or
  adopted automatically. A declared path that already holds files is reported
  busy until `store takeover` is run explicitly.
- **Also fixed:** the transport called `OnPeerConnected` from a link
  goroutine that could be a duplicate already replaced by the tie-break,
  leaving the engine with a writer to a closed socket and no disconnect
  event (a silent mesh). The handler is now called only for the registered
  link.
- **Reversible:** no for the config format (v1 is rejected); yes in the sense
  that no data is touched.

## 2026-10-29 — State lives inside the store root; a replica stores each file once
- **Decision:** `dataDir` defaults to `<root>/.storeboard` (config default and
  the NixOS module's computed default), and the daemon releases a blob as soon
  as the file is materialised. `handleWant` falls back to hashing the canonical
  file when the blob is absent; the collector drops blobs the tree already
  holds and keeps them only where they are the only copy (retained history
  version, file missing from disk, entry never materialised, orphan journal).
  `Entry.Local` records that this machine materialised the file, which is the
  evidence the scanner needs to trust a deletion now that blob presence no
  longer implies it.
- **Why:** Kyle: "all data for stores should be IN the store location" and
  "it's insane to double the amount of data". A 200 GiB tree cost ~220 GiB of
  blobs on a separate disk per machine; state on the system disk filled a
  439 GiB root twice.
- **Measured:** amanita 219 GiB → 84 GiB of blobs (the rest is orphan-store
  journals kept by invariant 1, plus 13 GiB of trash); psilocybe 182 GiB →
  19 GiB. A new 20 MiB file syncs with 0 MiB of extra blob storage.
- **Also fixed:** `FileDB.Put` no longer appends a journal line when the entry
  is unchanged. Peers resend their full index on connect and every 30 s, and
  each pass wrote one line per path: amanita's journal had reached 8.5 GiB.
- **Reversible:** yes — set `dataDir` explicitly and the old layout works; the
  blob store refills from the tree on demand.

## 2026-10-29 — Streamed remote stores: automatic for non-offline, staged first
- **Decision:** `remote` becomes the streamed mode: no local bytes, mounted
  at the canonical path, holder-backed reads/writes, directory tree even when
  detached, and configurable offline-write behaviour (`unbounded` default,
  `capped`, or `readonly`).
- **Why:** user intent — remote means the files are not stored here; holder
  machines host them, fastest-holder selection chooses the source, failover
  follows measured rate, and offline behaviour preserves the directory tree so
  queued files can merge on reconnect.
- **Rollout:** a scratch store proves reads, writes, failover and reconnect;
  BulkPictures remains the current full mirror until that passes, then its
  local 69 GiB is hash-verified against the holder before eviction.
- **Reversible:** yes — revert to a mirror by declaring the store `local`.
## 2026-10-29 — Streamed stores: a FUSE mount, no local bytes
- **Decision:** a new `stream` sync mode. The canonical path is a FUSE mount
  backed by the journal; reads fetch from the fastest reachable holder, writes
  go through to it, and offline the mount still shows the directory tree and
  queues writes for merge on reconnect. No read cache.
- **Why:** Kyle: "when I say remote I mean the files aren't stored here ...
  something similar to how a samba share works ... if no hosts are reachable
  replace what was a symlink to a now dead netmount with a symlink to an empty
  folder". Today `remote` still materialises every entry, which is why
  psilocybe held 69 GiB of BulkPictures.
- **Not a rename yet:** `remote` keeps its present meaning until the streamed
  path is proven, because flipping it would put 3,965 of Kyle's photos behind
  an unproven code path and evict the only local copy on psilocybe. Migration
  of BulkPictures is a separate, explicit step.
- **Rejected:** external SMB/NFS exports (a second service and credential
  store to own); sparse local cache without a mount (still a copy).
- **Open:** go-fuse becomes the project's second dependency; the unit needs
  /dev/fuse and a relaxed sandbox (/dev/fuse, RestrictNamespaces).
- **Reversible:** yes — `stream` is a new value; `remote` behaviour is
  untouched.
- **Status (implementation):** `stream` is the staging value the rollout
  above needs: it is the only mode that mounts, and `remote` keeps its mirror
  meaning until the scratch-store proof lands. When `remote` flips, `stream`
  becomes its explicit spelling rather than a separate behaviour.

## 2026-10-29 — What the mount learned: flush is per descriptor, commits are per open

- **Decision:** `FLUSH` syncs and never finalises; `RELEASE` commits. A write
  handle commits when it wrote, created or truncated; one that did neither is
  dropped. The offline queue's `capped` policy refuses at write(2) with
  `ENOSPC`, not at close.
- **Why:** the first real two-daemon run failed every `printf > file` with
  EIO. go-fuse's trace showed why: bash dups its redirect target and closes
  the original, so the kernel sends `FLUSH` *before* `WRITE`. Finalising on
  flush journalled an empty file and closed the handle under the pending
  write. Moving the commit to `RELEASE` alone is correct but has no error
  path, so a refusal had to move to the write itself.
- **Also fixed:** `SETATTR size` was unimplemented, so `>` onto an existing
  path (open + truncate) returned EOPNOTSUPP. Truncate now goes through the
  mutator and keeps or pads the bytes.
- **Verified:** `scripts/verify-streamed.sh` against two real daemons - read,
  write, offline write with the holder's daemon stopped, and the flush when it
  returns, all compared by sha256.
- **Reversible:** yes - the queue and mount are additive to `stream` stores.

## 2026-11-20 — A path on the socket is the caller's to name

- **Decision:** the daemon runs as root behind a world-writable socket, so a
  path in a request is checked against the requesting uid, not just the
  store's owner. `send` takes an absolute source, refuses symlinks and
  non-regular files, reads only a file the caller owns (checked on the open
  descriptor), and copies it (temp, fsync, rename) instead of moving it.
  `restore --to` takes an absolute, clean path into an existing directory the
  caller owns, onto nothing but a regular file of theirs; it creates no
  directories and chowns nothing but the file, and a holder refuses a
  forwarded `to` outright. `backup list` is authorized like the acting verbs.
  The CLI resolves relative paths itself (the daemon's cwd is its data dir).
- **Why:** review found that any local user could have the daemon move any
  file it could reach into a store they own (`send /etc/shadow`), write and
  chown any path (`restore --to /etc/x`, whose parent `ensureDir` then handed
  to the store's owner), and list every file name in every store.
- **Also:** a data directory is single-owner (`flock` on `<dataDir>/lock`,
  daemon and app alike), and only ECONNREFUSED/ENOENT marks a socket stale;
  request bodies are capped at 1 MiB and a malformed one is a 400;
  `cleanup --remove-orphans` says it is not implemented instead of being a
  silent no-op; a restore's version vector extends the current one; the config
  rejects a dataDir inside a store or elsewhere under the root than
  `<root>/.storeboard`, nested links in one store, and bad store-level
  permissions.
- **Reversible:** the checks, yes; `send` no longer removes its source, which
  the app already deleted itself and the CLI never documented.

## 2026-11-20 — Transfers by content, digests instead of full indexes

- **Decision:** a want carries the blob it is for, and wants are keyed by
  (store, path, blob); the holder serves that version from wherever it has it
  and refuses with `wantErr` otherwise, and the asker tries the next peer.
  Transfers are scheduled per peer in two lanes (16 MiB cut-off; 4 small, 2
  large slots), hashed as they arrive, finished off the chunk workers (4
  shards, 4 finishers), and moved into the tree instead of copied when the
  content store would release them anyway. A link write that times out while
  the peer still pings is retried, not fatal. Peers advertising `digest`
  reconcile with bucketed digests (`digest`/`pull` frames) instead of full
  indexes. The hello carries the sender's clock; skew past 2 s is logged and
  reported by `storeboard doctor` (new `/v1/doctor`).
- **Why:** one 20 GiB file stalled everything: it was served inline on the
  store's want worker, re-hashed and copied on the one blob worker while new
  chunks backed up, and the sender's 30 s write deadline then dropped the
  link and restarted the transfer. Path-keyed wants lost conflict losers and
  let a superseded transfer apply the wrong version. Full indexes on every
  reconnect cost megabytes for no change.
- **Also:** an edit concurrent with a local deletion is fetched with the
  merged vector - fetched with the peer's own, it was refused against the
  tombstone on every exchange; the scanner no longer tombstones a path whose
  new version is in flight (a file parked by conflict resolution).
- **Reversible:** every frame field and frame type is additive; a peer
  without the features is served the old way.


## 2026-11-24 — POST /v1/stores/<name>/scan: scan now, not at the next poll

- **Decision:** a store's scan loop also takes requests (`Engine.ScanSoon`, the socket's
  `scan` verb); any number while one is pending make one pass, run in the loop itself, so
  a request never overlaps a scan. Anyone who can reach the socket may ask: a scan only
  reads what is there.
- **Why:** StrongBox keeps its store in a storeboard store, and enrolling a machine is a
  request one way and a slot back: two 15 s polls, 30 s of waiting on a LAN. StrongBox
  now asks for a scan after it writes. inotify was the alternative; a request is a much
  smaller change to the engine and covers any program that writes into a store.
- **Reversible:** yes; nothing else depends on it.

## 2026-11-25 — Programs may request their own stores

- **Decision (author's idea, this shape agreed):** `POST /v1/stores {name, group, sync?,
  permissions?, noBackup?}` lets a program ask for a store. A system service may only ask
  for names in its own namespace (`strongbox.service` → `strongbox.*`, from the peer's
  cgroup; a user's own services count as nobody); root outside a service may ask for any.
  The group must be declared with this machine in it: a program never picks peers.
- **The config always wins:** a declared store of the same name is the answer, and every
  setting (sync, holder, symlinks, permissions, device overrides) stays declarable.
  Requests live in `<dataDir>/requested.json` and are merged at start
  (`Config.WithRequested`) for names nothing declares; status shows `requestedBy`.
  Nothing requested is ever deleted automatically.
- **How a new one is carried:** the engine builds its stores once, so a new request ends
  the daemon's pass and `storeboardd` builds itself again with it merged in, in-process.
  Requests are rare (once per program per machine), so this beats making the engine's
  store set mutable.
- **Reversible:** yes: delete requested.json and the stores are no longer carried.

## 2026-11-25 — A desktop window: GTK 4 and libadwaita, in Rust (gui/)

- **Decision (author's call: GTK 4 + libadwaita; Rust chosen over gotk4):** `storeboard-gui`
  shows everything the socket reports: this machine, health (the doctor's checks), every
  store (state, counts, last scan, ownership, folder links, who requested it), peers and
  their connections, groups, daemon-state space, trash and history per store. Its verbs:
  scan now, send a file, browse a file's versions and restore one, take over a busy
  folder, empty a store's trash, open a folder.
- **Why Rust:** gtk4-rs and libadwaita-rs are the most mature GTK 4 bindings; the daemon
  stays Go and the window only speaks its socket (HTTP/1.1 over the unix socket).
- **Tested:** `checks.vm-gui` runs it under cage on a real daemon and screenshots every page.

## 2026-11-28 — A calmer daemon: bounded CPU, no journal copies per pass, per-store ignore

- **Trigger:** on psilocybe (16 threads) storeboardd took ~8 cores for ~4 s every 15 s,
  stalling a game. Projects alone is 297k files (~170k of them Rust `target/`), 697k
  journal entries, a 737 MiB live heap against `GOMEMLIMIT=1GiB`. Each pass cloned the
  whole journal (`db.All()` twice in `scan`, a `Get` clone per file) and the digest round
  did it again every 30 s per peer; the heap then sat at the limit and Go's collector ran
  at its 50 % CPU cap.
- **Decision (author's call: fix it in the application, not only the NixOS unit):**
  - `cpu` per machine: `threads` (GOMAXPROCS, default 2) and `nice` (default 10) applied
    by `storeboardd` at start (`internal/calm`). Every existing thread is reniced
    (Linux niceness is per thread; new threads inherit). `GOMAXPROCS` in the
    environment still wins. Not applied by `mobile`: renicing would reach the app's UI
    threads.
  - Hot read-only paths use the stored entries without copying (`FileDB.peek`,
    `FileDB.view`). Safe because a stored entry is never modified in place: `putLocked`
    stores a fresh clone. Anything sent on the wire is still sorted by path.
  - Each store's poll is phased by `i * interval / n` so stores take turns. The 15 s
    interval is kept (author's call).
  - `ignore` per store: an ignored path is outside the store - not walked, not
    indexed, not applied from a peer, never tombstoned. Adding a pattern drops matching
    entries from the journal without tombstones (`FileDB.Skip`), so no peer deletes
    anything; the journal also refuses ignored paths on every `Put`.
- **Rejected:** a rewrite in Rust - the cost was the design (a full re-walk plus whole-
  journal copies every pass), not the language. Tombstoning newly ignored paths -
  that would delete build trees on every peer as a side effect of a config change.
  Supporting `**` and negation - half-supported gitignore semantics are worse than a
  refusal at `config check`.
- **Deferred:** inotify-driven scans (per-directory watches, overflow fallback,
  mmap/FUSE blind spots, Android): measure after this lands.
- **Reversible:** yes - drop `cpu`/`ignore` from the config; journals rebuild ignored
  entries on the next scan.


## 2026-11-29 — Memory: ignored paths keep no history; shared peer names; no tree path copies

- **Measured** (a heap profile of psilocybe's real journals and history): 381 MiB live -
  Projects history 156 MiB (505k versions, 74 % of them under paths the store now
  ignores), BulkProjects journal 122 MiB (208k entries, 171k of them build output),
  its stream tree 42 MiB, Projects journal 53 MiB. Journals cost ~550 B per entry.
- **Decision:**
  - `History.Skip`: an ignored path keeps no history - existing versions are dropped
    (the collector then frees their blobs) and `Record` refuses new ones.
  - `FileDB.Skip` / `History.Skip` rebuild their maps rather than deleting keys: a Go
    map never returns the room of deleted keys.
  - Version-vector keys are interned (`peerName`, bounded at 1024 names because they
    come off the wire), on replay and on every clone.
  - `streamfs.cleanPath` returns an already-clean path as is instead of building
    `"/"+p`, so the tree shares the journal's strings.
- **Result** on the same data with the ignore list applied to Projects and BulkProjects:
  117 MiB (from 381). Without any ignore list: 358 MiB.
- **Not done:** a compact version-vector type (a map costs ~200 B per entry, but the
  type is the wire format and every merge); tombstone expiry (all of today's were
  under a week old).
- **Reversible:** yes.

## 2026-11-29 — Watched stores: inotify tells the scanner when to look

- **Decision (author's call: do it):** `internal/watch` watches every directory of a
  local store with inotify (ignored directories and the daemon's scratch names left
  out) and fires, debounced (1 s quiet, at most 5 s under churn), "scan now". The
  scanner's full pass stays the one place that decides what changed, so the
  mass-delete, mid-write and unreadable-subtree rules are untouched.
- **Interval:** while a store is watched its full rescan is a 5 min safety net; a
  store that cannot be watched keeps the 15 s poll (the author asked for the poll
  frequency to stay) and retries watching every 10 min. Changes are now picked up in
  a second or two instead of up to 15 s.
- **Failure:** a watch-limit hit, a read error or the root itself going away makes the
  watcher unhealthy; the store falls back to polling. A queue overflow keeps the
  watcher and only asks for one scan.
- **Loops avoided:** events about a watched directory itself are ignored (the scan
  re-applies the root's permissions on every pass, which would otherwise trigger the
  next scan forever).
- **Known cost:** files the daemon itself writes (materialising a peer's change) cause
  one extra scan per burst - at most one every ~5 s during a large incoming sync.
- **Reversible:** `STOREBOARD_WATCH=0`, or `STOREBOARD_RESCAN_INTERVAL=15s` to keep
  polling as often as before while still reacting instantly.


## 2026-11-29 — Watched stores rescan every minute

- **Decision (author's call):** a watched store's safety-net rescan runs every minute
  (`watchedScanInterval`), not every 5 min. Unwatched stores keep the 15 s poll.
  Supersedes the interval in "Watched stores: inotify tells the scanner when to look".

## 2026-12-01 — History keeps what a peer replaces, and ages versions from their replacement

- **Found** (Kyle: "on sync if the file changed then it keeps the current version it has
  as the backup copy"): a file the history never recorded - it predates backup on that
  machine, or never changed since - lost its last version when a peer overwrote or deleted
  it. The apply path moved the displaced bytes into the content store, but nothing
  referenced them, so the collector freed them once the hour's grace was up; a delete left
  them only in the trash (`trash.keep`, a week). amanita's history held 3 of Documents' 797
  files and 1390 of Pictures' 2554.
- **Decision:** `applyEntry` records the displaced version (when the journal vouched for it
  and its bytes are in the store) before the new one; `applyDelete` copies a file the
  content store lacks into it before trashing, so the deletion record keeps its bytes for
  the history's window. `Record` already skips a version that is the history's newest.
- **And retention:** a replaced version's age is now how long ago it was replaced (the next
  version's time), not when it was recorded; the current version and deletion records take
  no bucket. Counted from recording, a file untouched for longer than the window and then
  overwritten lost its good version at the next prune, and a version just replaced shared
  the current one's hour bucket and was thinned within the hour - which would also have
  undone the fix above. One more version per file can survive (the one just replaced).
- **Not covered:** a file edited in place on the machine that holds it, before the history
  ever recorded it: the old bytes are gone before the scanner sees the change.
- **Reversible:** yes - `keepMask` and the two apply paths.


## 2026-12-22 — GateHouse is called Sporeprint

- **Decision (author's call):** the accounts service is renamed, and everything here that
  named it: the config keys (`signIn.sporeprint`, `friends.sporeprint`), the
  `--sporeprint` flag, `STOREBOARD_SPOREPRINT_SOCKET` and the agent's socket
  (`/run/sporeprint/sporeprint.sock`). The config is strict, so the old keys are errors.
- **Kept:** a sign-in saved under the old name is still read, and rewritten under the new
  one at its next renewal: nobody signs in again. Earlier entries keep the old name.
- **Deploys together** with Sporeprint: an older storeboard looks for the old socket, and
  finding none allows owners and root only.

## 2026-12-22 — People's own stores

- **Decision (author's calls):** one store per person per app, and programs running as a
  linked Linux account are let into that person's stores. This opens `POST /v1/stores`,
  until now only for services and root, to people, for names of their own only.
- **Mine:** the group is configured and off by default; the caller chooses nothing but the
  app; the policy for learned stores leaves them out; unowned copies are sealed to root.
- **Grants now follow the linked person** instead of the account's name. A machine whose
  Sporeprint predates `who` grants nobody anything beyond owners and root.
- **Not done:** two accounts opening one person's store on the same machine, taking over a
  holder's sealed copy, and roots inside a home for anyone but its owner.
- **Reversible:** yes - `people = null`; the files stay (invariant 1).

## 2026-12-22 — Machines, groups and stores by hand

- **Decision (author's call):** everything the config declares can also be done at
  runtime, for PCs that are not declarative; declarative first. This changes invariant 12,
  which allowed machines only from the config.
- **Mine:** root only; the config wins name by name and is never extended (a declared
  group's members stay declared); each addition is validated alone, so one clash with a
  new config costs one thing instead of all of them.
- **Fixed on the way:** the cleanup report named other people's own stores to anyone.
- **Reversible:** yes - delete `byhand.json`; no store's files are touched.

## 2026-12-22 — A phone's links are quiet

- **Decision:** a hello may ask for a ping interval; a link uses the slower side's (at most
  30 min). The phone asks for 10 min and backs off to 15 min from a peer it can't reach.
  Digest safety nets run every 3 h with a phone on either end, not every 10 min.
- **Why:** a ping every 30 s, both ways, kept the phone's radio on and never let TreeNet
  under it go idle. Changes still travel at once; only the reassurance is rarer.
- **A second inbound link replaces the first:** a peer dials only when it holds no link, so
  it has given the old one up. With rare pings a dead one would otherwise hold its place for
  half an hour. The phone says when its network changed (`Redial`).
- **Compatible:** a peer without the field is pinged every 30 s as before.
- **Reversible:** yes.

## 2026-12-22 — A version is kept when another machine's change replaces it

- **Decision:** (from the user) before a file that arrived replaces or deletes the one here, that
  one is copied into the history; a machine's own changes copy nothing. `backup.own` is the
  opt-in for keeping those as well.
- **Why:** every rebuild of every project was being kept: 334,000 versions and 79 GB on one PC,
  a second copy of each new file, and an fsync for each while scanning.
- **Nothing is lost between machines:** a change made on one is kept by each machine it reaches.
  A store held in full by one machine alone has no history unless it sets `backup.own`.
- **How:** the log notes how a file is now without a copy (`loose`) only where older versions are
  kept, and the next version takes its place. A restore first keeps what it replaces.
- **What was kept before stays** until it expires or someone frees it.
- **Reversible:** yes, `backup.own = true`.

## 2026-12-22 — Thinning: slots fixed in time, and wider for bigger files

- **Was broken:** slots were counted back from now, so they moved along with it: each version
  entering "yesterday" pushed out the one before, and nothing got older than that. Of a file
  changed every half hour for 400 days two copies were left, the oldest two hours old. And an
  age came from the next version still there, so thinning made what was before it younger.
- **Decision:** slots are fixed stretches of time, and a version remembers when it was replaced
  (`replaced`; older logs take it from the next version, as before).
- **Bigger, fewer:** (from the user) the slots are 2, 4, 8, 16 times as long from 10 MB, 100 MB,
  1 GB, 10 GB. Every size still has copies from all through the window.
- **Reversible:** the size steps are one function (`sparseness`).

## 2026-12-22 — A folder emptied here stays ten minutes

- **Was broken:** a folder went the moment a scan saw its last file deleted. Build tools empty a
  folder and fill it again, and failed with "no such file or directory" (Gradle, in a synced
  project).
- **Decision:** on the machine the files were deleted on, the folder stays for ten minutes
  (`emptyGrace`) and goes at the first scan after that, if it is still empty. It is not recorded
  as a folder someone made. Other machines remove theirs when the deletion arrives, as before.
- **Limit:** which folders are waiting is kept in memory only. After a restart in those ten
  minutes, such a folder counts as one someone made, and stays.

## 2026-12-22 — The module makes its own folders

- **Was broken:** on a new machine with the storage root in someone's home, the daemon never
  started. systemd-tmpfiles made the root as root's, then refused to make `.storeboard` in it
  ("unsafe path transition"). Machines that already had both folders did not notice.
- **Decision:** a oneshot, `storeboard-folders`, makes the root (owned as its parent is) and the
  data folder when they are missing, and touches nothing that exists.

## 2026-12-22 — A refused version may be here already

- **Was broken:** a holder missing a file asked the peer that announced it, which only streams the
  store and has no bytes. It was refused, for ever, though the holder's own content store had them
  (kept for history). The file stayed missing on the holder.
- **Decision:** when a peer has no copy, the holder looks in its own content store before asking
  the next one, and puts the file in place from there.
