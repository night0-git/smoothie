# Smoothie

Minimal, reliable desktop Spotify client in **Rust** for Linux and Windows, focused on **original interactive listening QoL** rather than replicating the vanilla Spotify UI.

## 1. Focus & Design Direction

- **Backend first:** Engineering priority is a reliable headless Rust daemon (deterministic Connect sync and transfer, local layered queue and staged playlist editing, disciplined network and Web API traffic). Frontends stay thin and swappable.
- **Measured network optimization:** Rust handles local compute easily. Focus optimization on Spotify Web API and network traffic based on real measurements; avoid speculative prefetching, heuristic caches, or retry storms that hurt reliability.
- **On-demand background daemon:** Spawn `smoothied` on first client launch and keep it warm in the background while listening so closing a GUI window never interrupts playback or forces Connect re-registration until an explicit shutdown.
- **Hard constraints and non-goals:**
  - Lightweight native desktop GUI (not Electron, not TUI); CLI (`smoothie-ctl`) is for headless control, scripting, and diagnostics.
  - Sync reliability and fast device transfer are top priorities.
  - **Spotify Jam is an explicit non-goal.**

## 2. Core Architectural Invariants

1. **Strict client/daemon boundary:** `crates/protocol` (`smoothie-protocol`) is the only workspace dependency allowed for clients (`smoothie-ctl` and any future GUI). Clients hold zero sync logic, API calls, or queue mutation rules.
2. **Decoupled cold-start:** Open local SQLite (WAL + FTS5) and bind local IPC immediately so library search, playlist browsing, and queue editing work right away while playback backend startup and delta library sync run asynchronously in parallel.
3. **Single network egress (`daemon::net`):** All Spotify Web API traffic flows through one HTTP/2 pool with 3-lane priority scheduling (`Interactive > Reconcile > Background`), request coalescing, strict `Retry-After` handling, and push-over-poll state updates.
4. **Local-first storage (`daemon::store`):** SQLite keyed by playlist `snapshot_id` for zero-fetch unchanged syncs, offline FTS5 search, local playlist locks, per-context playback/resume state, and session snapshots.
5. **Explicit sync state machine (`daemon::sync`):** Deterministic states (`Detached`, `RemoteActive`, `ClaimingLocal`, `LocalActive`, `TransferringOut`, `Reconciling`) with single in-flight transfer gating and bounded reconciliation.
6. **Shared track builder (`daemon::builder`):** One zero-I/O deterministic transform engine powers both queue editing and staged playlist diffs.
7. **Pluggable playback transport (`daemon::playback`):** Narrow `PlaybackBackend` trait (`Soloist` primary, `librespot` fallback).

## 3. Project Navigation

- **`crates/protocol` (`smoothie-protocol`)** - Shared wire contract (`Command`, `ResponseData`, `Event`, `IpcError`, strongly typed IDs/models), 4-byte length-prefixed MessagePack framing, and cross-platform local IPC transport (Unix domain socket on Linux, Named Pipe on Windows).
- **`crates/daemon` (`smoothie-daemon` / `smoothied`)** - Headless core engine with internal modules: `store` (SQLite WAL/FTS5), `builder` (pure queue and playlist transforms), `net` (OAuth PKCE, HTTP/2 pool, scheduler), `playback` (`PlaybackBackend`, `SoloistBackend`, `DeferredBackend`), `sync` (Connect FSM), `ipc` (multi-client server, command router, delta library sync), and `main.rs` (cold-start orchestrator).
- **`crates/ctl` (`smoothie-ctl`)** - Thin CLI client depending only on `smoothie-protocol`, supporting lockfile-coordinated on-demand daemon startup, live event streaming (`watch --json`), and full command coverage.

## 4. Notices & Working Standards

- **Spotify & Soloist requirements:** Running with live playback requires a Spotify Premium account, a Spotify Developer OAuth client ID (Personal Web API), and a current Spotify Soloist binary. Soloist builds are time-limited and exit with code `10` when expired (surfaced as `SoloistExpired`).
- **Formatting and Verification commands:**
  - `cargo fmt`
  - `cargo test`
  - `cargo clippy --all-targets` (must stay at 0 warnings)
  - `cargo build -p smoothie-daemon -p smoothie-ctl`
- **Code and review standards (`crates/`):**
  - Use purely synthetic placeholders in tests and fixtures (never real songs, artists, Spotify URIs, or usernames).
  - Keep unit tests focused on real logic, invariants, and edge cases; do not add mock unit tests that merely echo a constant or trivial parameter pass-through against itself (verify upstream API contracts in live E2E tests instead).
  - Explain design rationale directly in source comments rather than citing internal benchmarks or informal feature nicknames; use lowercase concepts or exact Rust type names (`QueueBuilder`, `PlaylistStage`).
  - Do not introduce unverified catalog or protocol heuristics; verify external API behavior against official Spotify developer documentation and link reference docs in protocol modules.
  - Prefer deterministic state-gated control over fixed timers or sleep windows, extract named constants instead of magic numbers, and keep conversions and matchers on their owning types.
  - Always reproduce and verify bugs reported from a GUI frontend directly via `smoothie-ctl` (and `SMOOTHIE_LOG=debug smoothied`) before attributing them to `crates/daemon` or modifying backend code.
