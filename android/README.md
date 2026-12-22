# storeboard for Android

The storeboard engine, running inside an app on the phone. Not a thin client:
the same Go code the pool runs — the syncer, the content store, the peer wire
— is compiled into this package by gomobile, so the phone is a real peer.
That is what makes the phone's camera roll mesh-sync rather than
mesh-adjacent, and it is why a phone with no signal still has its own files
and its own history.

## What is here

- `app/src/main/java/dev/kyle/storeboard/Engine.kt` — wraps the bound engine.
  Everything in and out is JSON in the shapes the daemon's `/v1` document,
  the config file and the CLI already use; the phone speaks the same contract
  as the desktop, minus the local socket (an app has no CLI to serve).
- `SyncService.kt` — the foreground service that owns the engine. On Android a
  socket in a background process is killed with the process, and a peer that
  vanishes is not a peer. It is a `specialUse` service: Android 15 gives a
  `dataSync` one six hours a day, then crashes the app, and crashes it again
  each time it comes back. It starts again after a restart or an update when
  it was on (`Restarted` in `Model.kt`).
- `StoreboardDocumentsProvider.kt` — the stores in the Files app and the
  system file picker (below).
- `MainActivity.kt` — the shell: three pages, and the share sheet. What is
  shared in asks for a store and folder, starting where the last one went.
  `Files.kt` is the switch, the stores and a file list that opens, shares,
  saves, renames, deletes, brings back versions and adds; `Photos.kt` is
  camera backup; `Settings.kt` is machines, running in the background, health,
  the config and the log; `Welcome.kt` is the first start.
- `Outbox.kt` — files on their way in, one send at a time, which goes on when
  the screen closes.
- `Kit.kt` — the rows, sheets and notices they are made of. TreeNet's app has
  the same file.

The links are quiet (DESIGN, `pingMs`), so nothing polls: the service tells the
engine when the phone changes network (`Daemon.Redial`), and the screen asks
for another try when it opens.

## Files integration

`StoreboardDocumentsProvider.kt` puts every store in the system file picker
and the Files app — the phone's counterpart of the desktop's mount. Each
store is a root; document ids are `store` or `store/relative/path`. Folders
come from the journal (`Daemon.Browse`/`Stat`), so a streamed store lists in
full with none of its bytes on the phone.

Opening a file:

- bytes here and current (a replica store's file that has arrived): the file
  itself is opened (`Daemon.LocalPath`), read or written. A write is an
  ordinary local change; the scanner records and syncs it.
- anything else (a streamed store, or a replica file still on its way): a
  proxy descriptor whose reads call `Daemon.ReadAt`, which fetches the range
  from a holder. Each read pulls a 1 MiB window ahead, on a thread per open
  file, so a video plays without being downloaded first. These are
  read-only; asking for write fails.

The provider does not own the engine; the service does. While it is stopped
there are no roots (a folder already open says "storeboard is not running"),
and the stores appear on their own when it starts. The provider does not
start the service itself: that would undo the stop button, and Android 12+
refuses a foreground service started from the background. Creating,
renaming and deleting are in the app (`Daemon.MakeDir`, `Move`, `Delete`), not
yet through the Files app, nor are search, recents and thumbnails; a folder refreshes when the engine starts or
stops, not yet when a peer changes it.

## Building

One command builds everything — the composed SDK, the bound engine, and the
APK:

```sh
scripts/build-android-app.sh
# -> android/app/build/outputs/apk/debug/app-debug.apk
```

For the fast loop after a Go change, bind only (this is the step that makes
`android/app/libs/storeboard.aar`, which is not committed):

```sh
scripts/build-android-engine.sh
```

Both compose the SDK from nixpkgs themselves — one platform, one set of
build tools, the NDK — because the nixpkgs aggregate also drags in every
other platform, every system image and the emulator. The AAR's `-androidapi
26` matches the app's `minSdk`. The SDK and NDK are unfree and the SDK build
needs Google's licence accepted (`NIXPKGS_ACCEPT_ANDROID_SDK_LICENSE=1`,
which the scripts set) — the same acceptance a NixOS Android setup already
makes. Gradle fetches the Android Gradle Plugin and AndroidX from Google's
Maven into `~/.gradle` on first run.

## First run

The app asks for this phone's name, one machine and its address, and writes a
config with no stores: they come from that machine's offers, each off until
someone streams or keeps it. The machine must list this phone, by that name,
in a group with it; it needs no address for the phone, which dials out. A name
it doesn't know is refused (DESIGN invariant 11/14), which is what keeps
pairing a config change on machines you own rather than a secret passed around.

Install with `adb install android/app/build/outputs/apk/debug/app-debug.apk`.
It is for 64-bit phones, and the amd64 emulator.

## Deliberate gaps

- The root and its stores are app-private (`/data/data/dev.kyle.storeboard/files`), so no
  storage permission is needed and nothing else on the phone can read or
  corrupt the store. Camera backup copies out of the camera's own folder
  through MediaStore instead of keeping a store there.
- A streamed store has no versions here: the machines that keep it do.
