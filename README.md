# sync-kit

Offline-first sync for Kotlin Multiplatform apps. People can keep working without a connection: their edits are saved on
the device, sent when the server can be reached, and every device ends up with the same data.

**Early development.** Only the message format is here so far. There is no release yet, and the API will change.

## How it works

- **The server decides.** Every change it accepts gets the next number in one global sequence, its *revision*.
- **Devices catch up by revision.** A device asks for everything after the last revision it has, so a lost connection
  costs nothing but time.
- **Live updates are a shortcut, never the only way.** A device that misses one still gets the change when it catches up.
- **Drift is noticed.** Device and server can each compute a short fingerprint of the same rows and compare them.

## What is here

| Module | What it is |
|---|---|
| `contract` | The types both sides exchange: changes, pages of rows, deletions and fingerprints. |

Still to come: the client engine (saved edits, retries, catching up, repair) and the server side.

`contract` builds for the JVM (Android apps use this one), iOS, tvOS, Linux and JavaScript.

## Where it comes from

This is the sync engine of [ListenUp](https://github.com/ListenUpApp/ListenUp), a self-hosted audiobook app, being
separated from the app it grew up in. The copy starts from ListenUp commit `edbfb7046`. The code in this repository is
released by its author under the licence below, separately from ListenUp's own licence.

## Building

You need JDK 25. The iOS tests also need a Mac with Xcode.

```sh
./gradlew verifyLinux    # every check a Linux machine can run
./gradlew verifyMac      # every check a Mac can run, iOS tests included
./gradlew ktlintFormat   # format the code
```

Every compiler warning and lint finding fails the build, in tests as well as in the library.

## Licence

[Apache License 2.0](LICENSE)
