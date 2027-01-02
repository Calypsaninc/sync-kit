# sync-kit

Offline-first sync for Kotlin Multiplatform apps, client and server. In early development.

This is the one instruction file for every coding agent; `CLAUDE.md` is a link to it.

## Modules

| Module | Role |
|---|---|
| `contract` | The wire format both sides share. No platform, database, network or UI imports. |
| `outbox` | The edits a device has made and not yet sent, and every rule about sending them. No database: storage comes through `OutboxStore`. |
| `outbox-room` | An `OutboxStore` in the app's own Room database. Only this and `client-room` depend on a database. |
| `client` | Brings the server's changes to the device without undoing unsent edits. No database: the app's tables come through `MirrorTable`, its own bookkeeping through `ProgressStore`. |
| `client-room` | A `ProgressStore` in the app's own Room database. |
| `client-testing` | The tests every `ProgressStore` must pass, and an in-memory one. |
| `outbox-testing` | The tests every `OutboxStore` must pass, and an in-memory one. |
| `server` | Answers what devices ask, inside an app's own server. No database, network or login: rows come through `SourceTable`, and the app says who asks. JVM and Linux only. |
| `server-sqldelight` | A `ServerStore` in the app's own SQLDelight database. |
| `server-testing` | The tests every `ServerStore` and every app's `SourceTable` must pass. |
| `sqldelight-sample` | A small server with a generated database, on which the two above are tested. Never published. |
| `room-sample` | An app's database, as an app would write it, to test `outbox-room` and `client-room` against. Not part of the library. |
| `tools/build-logic` | Convention plugins, compiler settings, test-count floors. |

## Commands

- Everything a Linux host can run: `./gradlew verifyLinux`
- Everything a macOS host can run: `./gradlew verifyMac`
- Only the iOS tests: `./gradlew verifyIos`. CI runs this and `verifyLinux`.
- One module's JVM tests: `./gradlew :contract:jvmTest`
- A single spec: `./gradlew :contract:jvmTest --tests "com.calypsan.synckit.architecture.LayeringSpec"`
- Format: `./gradlew ktlintFormat`

Never pipe a gate command into `tail` or `grep`: the pipe's exit code hides the failure.

## How we work

- **Think before coding.** State your assumptions. If a request has two readings, or a simpler way exists, say so
  before writing code. If something is unclear, ask.
- **Simplicity first.** The least code that solves the problem. No features nobody asked for, no abstraction with one
  user, no handling of cases that cannot happen.
- **Surgical changes.** Every changed line traces to the request. Remove what your change orphaned; mention other dead
  code rather than deleting it.
- **Work towards a check.** Turn the task into something that can pass or fail, then loop until it passes. A bug fix
  starts with a test that reproduces the bug.
- **One shape per concern.** Look for how the code already does it and do that. A better pattern replaces the old one
  everywhere in the same change; two never coexist. If a pattern matters, write the rule that keeps it.
- **Use current documentation** for library APIs, not memory. `gradle/libs.versions.toml` holds every version.

## Architecture

- **This is a library.** Nothing in it knows about any one app. What an app must supply arrives through a type or an
  interface the library defines.
- **The wire format is a promise.** Apps in the field keep running old versions. Never rename a `@SerialName` or a field,
  or change a type; add fields with defaults. Every wire type has a test that pins its form.
- **Copied code moves first and changes later.** A change that brings code in does not alter its behaviour;
  improvements are separate pull requests with their own tests.
- **Time, ids and randomness are always passed in.**
- **Make illegal states unrepresentable.** Sealed types over flags, value classes over bare strings and numbers,
  validation where a value is created.
- **Errors are values.** A function that can fail returns a typed result. `CancellationException` is always re-thrown.
- **Keep the public API small.** Anything an app does not need is `internal`.
- **Shared code must be common.** A green JVM lane is not proof; the native tests are the real check.

## Tests

- Write the test first. If something is hard to test, the design is probably wrong.
- Tests are Kotest specs in every module of the library. The build tooling's own tests use `kotlin.test`.
- Use fakes that hold state in memory, not mocks.
- KSP must be applied before the Kotest plugin, or the native lanes silently find no specs.
- **Test-count floors are collapse guards.** A lane that runs fewer tests than its floor fails. Raise a floor as tests
  are added; never lower one to get green without finding out why the count fell.
- A new test folder must be claimed by a task in the gate; `EveryTestIsGatedTest` fails until it is.
- **A new check proves itself:** it has a test on a planted violation, and it fails when it finds nothing to look at.

## Code quality

Everything is an error: Kotlin warnings, unused code, ignored results, ktlint, detekt and the architecture
specs. There are no baseline files, and none may be added.

- **Fix the finding.** Suppress only a check that is wrong here, on the smallest scope, with the reason beside it.
  `@file:Suppress` is banned. Relaxing a rule for the whole project is a decision to raise, not a way to get green.
- **A dropped result says so,** with `val _ =` or `@IgnorableReturnValue`.
- **Kotlin 2.5 idioms:** lists are `[a, b]`, positional destructuring is `val [a, b] = pair`, mutable state uses an
  explicit backing field rather than an `_underscore` twin, and `ifOrNull` replaces `if … else null` blocks.
- **Comments say why,** and cite only what a reader can open: a symbol in this repository or a public standard, never a
  plan or a task number. Public shared types have KDoc.
- Don't write tests or rules that pass because they check nothing.

## Repository

- Commits: `<gitmoji> <type>(<scope>): <summary>`, one line, no body, no attribution trailers.
