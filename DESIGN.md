# Design

Invariants. Every change is checked against these; if a change must break
one, it changes here first, deliberately, with a decision log entry.

## The model

- **One root.** A single `root` directory, declared in the config with a sane
  default (`~/Storeboard`), is the only place store content lives. It is a
  plain container, not a store.
- **Stores are flat under the root.** Every store is a real directory at
  `<root>/<id>`; ids are globally unique. Nothing is nested physically.
- **The tree is symlinks.** A child store appears inside its parent at its
  declared relpath (default: its id, at the parent's top level) as a symlink
  to the child's canonical dir. An external `symlinks` entry is the same
  object pointed outward: an absolute path that links to the canonical dir. A
  path is a name for a store, never where its bytes are kept.
- **Inheritance.** An undeclared field follows the parent: group, mount type,
  permissions, backup opt-out. Declared means its own thing. The tree shape
  (ids, relpaths) is shared by every peer; a machine chooses mount type,
  whether it carries a store, and its symlinks.

## Data safety

1. Removing a store, a peer, or the whole config never deletes data on
   disk. Deletion is always an explicit act, never a side effect of
   reconfiguration.
2. Unsynced data is never evicted from any cache.
3. Writes are temp-file-then-rename and fsync'd. The daemon must survive
   `kill -9` mid-write without corrupting state; crash consistency is tested
   by killing it in CI.
4. Policies fail closed. A receiver filter or any config expression that
   errors rejects and logs — never accepts.
5. The daemon never migrates, moves or adopts existing content on its own.
   A declared foreign symlink may be replaced atomically: replacing the link
   inode never follows or deletes its target, so old content remains intact.
   A real non-empty directory, a live mountpoint, or an ordinary file at the
   declared path is reported `busy` and left exactly where it is until the
   user runs `store takeover`. A store's canonical dir that already exists is
   adopted as it stands; nothing is renamed into it. Canonical dirs and links
   are reconciled every five seconds: missing paths are recreated, empty
   declared directories become links, and non-empty directories remain busy.

## Ordering and conflicts

6. Concurrent writes are ordered by version vector. A conflict is recorded
   and surfaced, never silently overwritten.

## Contracts

7. JSON shapes are versioned (`apiVersion` in every document,
   `configVersion` in the config file): within a version, changes are
   additive only — a field's meaning never changes and never disappears.
   Human-readable output may change freely. `pkg/api` is the schema.
8. The config file is strict — unknown keys are an error. Validation runs in
   three places, all the same validator: `storeboard config check`, at daemon
   startup, and at build time under each Nix module's `checkedConfig`, so a
   bad value fails nixos-rebuild. This build reads configVersion 2 and
   rejects version 1: there is no migration.

## Process

9. Hooks and policies never sit in the sync data path: a slow or failing
   hook cannot block a drain. When config expressions land (gojq, pure Go),
   they are compiled and validated at config-check time, then run sandboxed
   — no environment, no file access, hard timeout and output limit.
10. Peers advertise min/max protocol versions and pick the highest common
    one; unknown fields are tolerated on the wire, matching invariant 7.
11. Verbs that act on the user's data are authorized per caller, never by
    socket access alone. The daemon socket is world-writable so any user's
    CLI can read status; an acting verb (today: `store takeover`, `send`,
    `backup restore`) checks the requesting uid through the socket's peer
    credentials and allows only root or the store's owner — a refusal, not a
    guess, when the uid cannot be read. `backup list` names every file a store
    ever held and is authorized the same way. A path the caller names is the
    caller's to name: `send` reads only a regular file the caller owns, and
    copies it; `restore --to` writes only into an existing directory the
    caller owns, and is never forwarded to a holder.
12. Machines are named by a person, never invented: by the config
    (Nix-generated), which is authoritative, or by root on this machine
    (by hand, below; decided 2026-12-22). The daemon never learns one from
    another machine. Address discovery (DNS, NAT traversal) may layer on
    top later; declaration stays authoritative, and removing a peer revokes
    it. People are the one exception (decided 2026-11-25): on a `friends`
    listener, a device that is not declared may connect with a Sporeprint
    token for storeboard, checked by the local agent, under a name of its
    person's (`lain` or `lain.<device>`). It sees only the stores its
    person may read (`storeboard.read` or `storeboard.write` on that store)
    and changes only those it may write; Sporeprint is asked again at least
    every 30 s, so a grant taken back stops the next frames. It is never a
    holder of this grid's stores and never runs an acting verb. A friend's
    own daemon declares the host as an ordinary peer with `signIn`.

## The tree and the scanner

13. **A store's canonical dir is the only thing scanned.** `<root>/<id>` is
    the store's content; the scanner never descends into a symlink and never
    journals one as an entry. This is what makes nesting free: a child's
    bytes are never indexed by its parent, there is no second journal, and
    the content store never takes a copy of the outer tree. A declared link
    path is config, not content, and is recreated from config on every start.
14. **A streamed store never dangles and never disappears.** Its canonical
    dir is the same mount whether or not a holder answers; `attached` /
    `detached` reports liveness only. Offline writes queue and upload when a
    holder returns. There is no dummy dir and no root flip.
15. **Merges never replace.** Content that would land on a name already taken
    is parked under the deterministic conflict name (`<name>.conflict-<blob8>`)
    and indexed like any other file. The same rule applies to `send` and to
    takeover.
16. **Deletions are asserted, never inferred.** A `local` store owns its
    canonical dir, so absence there is a deletion — of a file this machine
    held, never of an entry it only heard about. (The retired `remote` mirror
    mode read absence as deletion and once emptied 448 files into a holder's
    trash; it is gone, and a config naming it gets `stream`.)
17. **Mounts are usable by the human, not by the daemon.** Every directory
    the daemon creates — the root, the canonical dirs, the links' parents —
    is owned and permissioned to the store's resolved permissions: declared
    per store on this machine, else the store's chain, else the group default,
    else the directory the root lives in (re-read on every scan). Nothing
    declared means inherited. A path that belongs to something else is never
    touched — reported `busy` instead.

## Sync engine

- Versions are recorded per store in a history log
  (`<dataDir>/history/<id>.ndjson`, append-only, checkpointed like the
  journals) referencing the blob that holds those bytes; retention thins it
  on the schedule above and `storeboard backup list|restore` reads it. A
  store that is streamed on this machine keeps no history.
- Content is content-addressed (`<dataDir>/store/<sha256>`), written temp →
  fsync → rename. It is a *cache*, not a second copy: once a file is
  materialised at its canonical path, the blob is released, and a peer is
  served by hashing that file when the blob is gone. Blobs are kept only where
  they are the only copy — a retained history version, a file that is not on
  disk here, or an entry this machine never materialised.
- The state directory lives inside the store root (`<root>/.storeboard`), so a
  store's bytes and its state are on the same filesystem and a root on a pool
  keeps everything there.
- Every store keeps an append-only NDJSON journal (`<dataDir>/journal/<id>.ndjson`)
  replayed into memory at open and checkpointed; each entry carries a version
  vector.
- A scan (default every 15 s, `STOREBOARD_SCAN_INTERVAL` overrides) hashes
  only files whose size or mtime moved; vanished files become tombstones.
  Size, mtime and mode are re-read after the hash, because the directory
  snapshot WalkDir saw can be stale (a file truncated and rewritten mid-walk
  reads as size 0) — and an entry whose size contradicts its blob makes every
  later apply park a false conflict. The blob copied into the store is hashed
  while it is copied, so a store entry can never be described by a sum its
  bytes do not have.
- Symlinks, sockets and fifos are not content: they are skipped, and never
  followed. The declared links are the daemon's to create and repair, from
  config.

### Streamed stores (decided 2026-10-29)

A store declared `stream` is not a mirror: the canonical path is a FUSE mount
owned by storeboard, and file bytes are not retained on this machine.

- The journal stays local and is the whole truth about the tree. Directories
  are synthesised from it, so structure exists even with no holder.
- A read opens the file from the fastest reachable holder for that store.
  Holders are peers declaring the store `local`; throughput is measured from
  real transfers (seeded by a small probe on connect), with an optional pinned
  preference taking priority.
- Reads use ranged requests. A 20 GiB video does not require a 20 GiB temp
  file, and seeking does not restart a whole-file transfer.
- A write goes through to the chosen holder. When no holder is reachable, the
  mount still presents the directory tree and queues writes locally; the queue
  policy is configurable as `unbounded` (default), `capped` with a byte limit,
  or `readonly`. Queued writes merge on reconnect under the ordinary conflict
  rules.
- `versions` and `restore` are forwarded to a holder: the machine that keeps
  the history and the bytes answers them, and a peer in the store's group is
  already authorized by the config. `send` is an ordinary write through the
  mount.
- A streamed store's canonical path is storeboard's own mount, so engine code
  never touches it: journal, queue and mount only. A handler that walked or
  removed a path there would re-enter the filesystem while holding the scan
  lock.
- FUSE hands the filesystem `FLUSH` on every close(2) of a descriptor that
  refers to a file, not once per open: a shell that dups its redirect target
  closes the original *before* it writes. `FLUSH` therefore only syncs and
  `RELEASE` commits; a queue policy that refuses data refuses it at write(2),
  where the caller can still act on it.
- There is no read cache: a file is fetched per open/range. Disk cost is
  metadata plus queued offline writes only.
- A detached streamed store never tombstones: absence is not deletion, and the
  journal is authoritative.
- Rollout is staged: a scratch store proves the FUSE/read/write/failover path;
  only then does BulkPictures change from the current mirror to streamed mode.
  Its existing mirror is hash-verified against a holder before eviction.
- Linux uses FUSE. The Android engine gets an on-demand fetch API instead of
  mounting FUSE or silently keeping a second mirror.
- Peers exchange index deltas; a side that lacks or is behind a version asks
  for the blob (`want` → `blob` chunks → `blobEnd`); a side that is ahead
  pushes its index entry. A want names the exact version (`blob`, its
  sha256): the holder serves those bytes from its content store, the file at
  the path, or any other file holding the same content, and answers
  `wantErr` when it has none, so the asker moves on to another peer. The
  receiver hashes chunks as they arrive and verifies against the version it
  asked for. Outgoing transfers run off the frame workers, a few per peer, in
  a lane for files over 16 MiB and one for the rest, so a large file slows
  small ones but never blocks them.
- On connect, and as a safety net every 30 s while the journal moves (10 min
  otherwise), peers that advertise the `digest` feature in their hello trade
  an index digest instead of the whole index: the journal hashed into up to
  4096 buckets by path. The receiver sends its entries for the buckets that
  differ and `pull`s the sender's for the same buckets; both then apply the
  ordinary rules. An entry a side has not finished with (bytes not yet here,
  a write still queued for a holder) hashes differently, so it is retried.
  Peers without the feature get full indexes as before. Concurrent edits resolve deterministically (newer
  mtime wins, blob hash breaks ties): the winner keeps the path on both
  machines, the loser is parked as `<name>.conflict-<blob8>` and indexed like
  any other file, so conflict copies themselves replicate.
- Deletes propagate as tombstones; the survivor's file is moved to
  `<dataDir>/trash/<id>/`, never unlinked.
- A remote update that would land on top of an unscanned local change parks
  that change as a conflict copy first.

### Learned stores (decided 2026-11-25)

The tree of stores is shared by every peer; what a machine chooses is
whether it carries a store and how (the model, above). So a machine need not
be told the tree by its config: its peers tell it.

- On connecting, each side sends a declared peer an `offers` frame (feature
  `offers`): every store whose group includes that peer, with its group and
  links. The receiver keeps them in `<dataDir>/offers.json`; a peer's next
  offers replace its last, and a store nobody offers any more is forgotten.
- What the machine does with an offered store is its subscription
  (`<dataDir>/subscribed.json`: stream, local or off; `storeboard subscribe`,
  root only, or the app), else its policy (`learn.subscribe`, default off).
- Each daemon pass is the config, then requested stores, then the learned
  ones. The config always wins, and so does a request. A learned store joins
  the offer's group: the one declared here if it includes this machine,
  else a group of this machine and the declared peers that offered it.
  Links between learned stores follow the offer.
- Machines are still never learned (invariant 12): an offer counts only
  from a declared peer, and a learned group holds only declared peers.
- An offer or subscription that changes what the machine carries rebuilds
  the daemon, as a request does. Unsubscribing deletes nothing (invariant
  1): the files stay where they are.

### By hand (decided 2026-12-22)

A machine whose config does not declare something can be given it at runtime:
machines, groups, stores, and the group people's stores sync in
(`<dataDir>/byhand.json`; `storeboard machine|group|store add`, `POST
/v1/byhand`, root only, since it says who this machine syncs with).

- **The config wins, name by name.** What it declares cannot be changed or
  added to by hand, only beside it. A name it takes over later stops the one
  made by hand, and only that one; `GET /v1/byhand` says what is left out and
  why. One exception fills a gap: this machine's own addresses, when the config
  gives none.
- **Checked as the config is:** a change is kept only if the config with it
  would pass `config check`.
- **Each machine is told for itself.** Nothing made by hand spreads as such;
  stores reach other machines as offers, as they always did.
- **Removing deletes nothing** (invariant 1).
- Every machine, group and store in the status says its `source`.

### People's stores (decided 2026-12-22)

A program running as a person's Linux account may ask for that person's store
for its app, `user.<person>.<app>`, with no token, no root and no declaration
per app (`POST /v1/stores`, a name only). Off unless `people.group` names the
declared group they sync in: a program still never picks peers.

- **Whose account it is** comes from `people.logins`, else Sporeprint's agent
  (`who`). Equal names never link an account to a person.
- **Its files are that account's alone** (0700), always local, so they work
  offline. Every program running as the person can reach all their stores.
- **A machine that only keeps one safe** (a holder where the person has no
  account) seals it: root, 0700, never the surrounding directory's owner.
- **`learn.subscribe` does not cover them.** They come to a machine when their
  person uses them there; holders keep them whatever else is chosen.
- **They are not announced.** Status, space, doctor, cleanup, offers and scan leave out
  another person's stores, except for root and whoever holds `storeboard.read`
  on them. The space total still counts them.
- **Refused, not half-made:** a root inside someone else's home, which the
  person's programs could not enter; and a store this machine already keeps for
  another account.

### Holders (decided 2026-11-25)

All machines are peers; a holder is one that keeps a store in full, always.
Holders are declared on a group (`holders`) or a store (its own list wins).

- A holder carries the store local whatever its `sync` says; every other
  machine carries it the way `sync` says (a store's default: local stays
  local everywhere, stream streams). A machine's own config can still say
  otherwise for itself.
- There is always a holder: a store streamed on a machine must name a holder
  other than that machine, or the config fails validation (and with it the
  Nix build). A holder must be in the store's group.
- Offers carry the holders, so a learned store has them; a holder cannot
  subscribe itself to stream or off. `storeboard doctor` warns when no holder
  of a streamed store is connected.

## Enforced today

- 1, 2: nothing is destroyed without a copy — remote deletes go to trash,
  the store is append-only, disputed content is parked as `.conflict-*`.
- 3: temp → fsync → rename for every write; journals are append-only with a
  checkpoint at open; partial scratches are wiped at startup.
- 4: reserved for policies, which do not exist yet.
- 5: takeover is explicit; nothing else moves content.
- 6: version vectors per file; the deterministic winner/conflict-copy rule
  converges replicas without ping-pong.
- 7, 8: strict config, three-point validation, versioned status document
  (apiVersion 2, configVersion 2, no v1 migration).
- 9, 10: forward-looking — policies/hooks and min/max protocol negotiation
  do not exist yet.
- 11: acting verbs exist and are authorized per caller: `store takeover`,
  `send`, `backup restore`, and the `backup list` read (socket peer
  credentials, root or the store's owner, refusal when the uid cannot be
  read); `send` sources and `restore --to` targets are checked against the
  caller's uid too. Where the grid's Sporeprint agent runs, a person it grants
  `storeboard.read@<store>` (versions), `storeboard.write@<store>` (send,
  restore) or `storeboard.manage@<store>` (cleanup, takeover) may act too;
  no agent or no answer grants nothing. Everything else on the socket is
  status-grade.
- 12: config-only peers; the transport rejects undeclared names.
- 13: canonical dirs under root, child links and external symlinks created
  and reported; the scanner skips every symlink. Covered by
  `TestChildStoreIsALinkAndNeverIndexedByParent`,
  `TestExternalSymlinkLinkedAndBusy`, and the smoke.
- 14: streamed stores keep their canonical dir; attach/detach is a state flag.
  Covered by `TestRemoteStoreStaysVisibleWithoutAHolder`.
- 15: content-based conflict resolution and the send/takeover park rules.
- 16: tombstone authority per store, both directions tested
  (`TestRemoteStoreTombstonesOnlyWhileLive`,
  `TestScanNeverTombstonesUnmaterialisedEntries`).
- 17: per-store/group/inherited permissions, re-applied on every scan.
- The peer wire is newline-delimited JSON over TCP. Both sides open with a
  hello (protocol, name, version, clock, features); a disagreement on the
  protocol version ends the connection, and a name that is not declared in
  config is rejected. The clock gives the peer's skew, logged and reported by
  `storeboard doctor` past 2 s, because conflicts are decided by mtime. A
  write to a peer that has stopped reading waits as long as the peer is still
  heard from; only a silent peer loses the link.
  Unknown frames are tolerated and noted. TLS with device certificates,
  built on the threat model, precedes anything sensitive.
- Version history is opt-in per machine. A version is kept when a change from
  another machine is about to replace or delete it: copied first, then
  replaced. A machine's own changes keep nothing there; the machines they
  reach keep what they replace. `backup.own` keeps those too, for a store no
  other machine holds in full. It is thinned by a fixed schedule, by
  when each version was replaced: the last one replaced in each hour for a
  day, in each day for a week, in each week for a month, in each month for a
  year, in each year beyond, with those slots 2 to 16 times as long for files
  over 10 MB to 10 GB — and nothing replaced longer ago than the keep
  window (`backup.keep`, default one year). The current version of a file is
  never dropped. A store that is streamed on a machine
  keeps no history there. The retention policy and the content collector are
  the only things the daemon ever deletes on its own: the collector frees a
  blob only when no journal, no kept version, no orphan journal and no recent
  write references it, and it refuses to act at all when a reference source
  cannot be read.
- One engine, no client-only mode. Anything that syncs runs the same syncer,
  content store and peer wire: the daemon, and the phone app via the bound
  library (`storeboard/mobile`). A device with no CLI to serve has no local
  socket — but the documents it answers with are the ones the daemon serves,
  `apiVersion` and all. Sending a file (the share sheet, `storeboard send`)
  is an ordinary local change: indexed at once, recorded in the history,
  synced onwards. Nothing is overwritten — a name already taken parks the
  existing file under the deterministic conflict name — and the sender is
  told where it went.