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
- **`crates/e2e` (`smoothie-e2e`)** - Black-box daemon test suite containing zero-mock offline lifecycle tests (`daemon_lifecycle.rs`), a compile-time exhaustive `Command` coverage map (`src/coverage.rs`), and `#[ignore]` live Spotify + Soloist suites (`live_*.rs`) verified against independent Spotify Web API ground truth and daemon logs.

## 4. Notices & Working Standards

- **Spotify & Soloist requirements:** Running with live playback requires a Spotify Premium account, a Spotify Developer OAuth client ID (Personal Web API), and a current Spotify Soloist binary. Soloist builds are time-limited and exit with code `10` when expired (surfaced as `SoloistExpired`).
- **Formatting and Verification commands (default gate, zero quota):**
  - `cargo fmt`
  - `cargo test`
  - `cargo test -p smoothie-daemon --no-default-features`
  - `cargo clippy --all-targets` (must stay at 0 warnings)
  - `cargo build -p smoothie-daemon -p smoothie-ctl`
- **Live E2E & Interactive Walkthrough (on-demand only, quota-sensitive):** Run only when modifying Spotify Web API, Soloist, sync/playback, or `crates/e2e` behavior (after rebuilding binaries). Target the affected suite first (`cargo test -p smoothie-e2e --test <suite> -- --ignored --test-threads=1`), run `cargo build --release -p smoothie-daemon -p smoothie-ctl && python3 scripts/ctl_walkthrough.py` to exercise cold-start `Detached`/`RemoteActive` flows against release binaries, and reserve the full 5-suite run (`cargo test -p smoothie-e2e -- --ignored --test-threads=1`) for milestones or pre-release checks.
- **Sync, Playback & Spotify API invariants:**
  - Gate playback/sync state transitions on confirmed backend signals rather than optimistic assumptions: do not write optimistic `Playing`/`Paused` state while `Detached`, require `is_connected` + `registered` before claiming local playback, parse and surface Soloist `{"type":"error"}` frames so `ClaimingLocal` cannot wedge, and gate deferred context preferences on both confirmed context and playback status.
  - Treat Spotify player `HTTP 403 Restriction violated` and `HTTP 404 DEVICE_NOT_FOUND / NO_ACTIVE_DEVICE` as state-drift signals (reconcile or detach); never fall back a remote command to an inactive local Soloist device ID.
  - Anchor reconciled Web API playback progress to `now_epoch_ms()`, never Spotify's last-changed `timestamp`.
  - Match Spotify tracks by relink/ISRC identity (`tracks_match_relink` / `tracks_match_isrc`), not raw URI equality alone, and preserve extensible `MediaType` support (`additional_types=track,episode` on `GET /me/player`).
  - Respect verified 2026 Spotify Personal Web API limits: `GET /artists/{id}/albums` requires `limit <= 10`, `PUT /me/player/play` caps at `1000` URIs per call, and multi-step playlist `WritePlan` commits must persist partial progress and invalidate cached `snapshot_id` on partial failure for safe retry.
  - Centralize full state resets in a single helper (such as `QueueBuilder::replace_layers`) so adding a new local mode flag cannot leak stale state across context loads, checkpoint restores, or remote mirrors.
  - Reconcile clean backend track transitions symmetrically in both directions (`QueueBuilder::reconcile_backend_track` handles both forward `next` and backward `prev` via `history`/cursor), and keep mode toggles (like `loop_manual_only`) history-independent so identical states behave identically regardless of prior toggles.
- **Concurrency, Storage & Runtime invariants:**
  - In `tokio::sync::Notify` wait loops, pin and `.enable()` the `Notified` future *before* checking the predicate to prevent lost wakeups.
  - Keep request coalescing partitioned by priority tier (`Interactive`/`Reconcile` vs `Background`), disarm drop-guard cleanup after explicit map removal, and preserve structured `NetError` variants for coalesced joiners.
  - Set `PRAGMA busy_timeout` *before* enabling SQLite WAL mode, sanitize FTS5 punctuation/control characters, and still rebuild FTS5 on partial library sync failures.
  - Preload process environment variables (`--env-file` / `std::env::set_var`) synchronously *before* spawning a multi-threaded Tokio runtime.
  - Never read repository-local paths in production daemon code; resolve credentials and runtime files from explicit flags/env or `--data-dir`.
- **Code and review standards (`crates/`):**
  - Use purely synthetic placeholders in tests and fixtures (never real songs, artists, Spotify URIs, or usernames).
  - Keep unit tests focused on real logic, invariants, and edge cases; do not add mock unit tests that merely echo a constant or trivial parameter pass-through against itself (verify upstream API contracts in live E2E tests instead).
  - Keep `crates/e2e` live-only for Spotify/Soloist integration (no mock HTTP/WS servers); register every new `Command` variant in `crates/e2e/src/coverage.rs`.
  - Bound every live HTTP request, IPC call, and wait loop with explicit timeouts, classify failures (`RATE_LIMIT`, `NETWORK_TIMEOUT`, `DETERMINISTIC_BUG`), and conserve Spotify quota (seed SQLite, event-gated waits over fixed polling, token reuse, serial execution).
  - Explain design rationale directly in source comments rather than citing internal benchmarks or informal feature nicknames; use lowercase concepts or exact Rust type names (`QueueBuilder`, `PlaylistStage`).
  - Do not introduce unverified catalog or protocol heuristics; verify external API behavior against official Spotify developer documentation and link reference docs in protocol modules.
  - Prefer deterministic state-gated control over fixed timers or sleep windows, extract named constants instead of magic numbers, and keep conversions and matchers on their owning types.
  - Always reproduce and verify bugs reported from a GUI frontend directly via `smoothie-ctl` (and `SMOOTHIE_LOG=debug smoothied`) before attributing them to `crates/daemon` or modifying backend code.
  - Live E2E passes are not sufficient by themselves for transport/sync changes: also exercise cold-start `Detached` and `RemoteActive` flows interactively via `smoothie-ctl` against release binaries and audit the daemon log for `WARN`/`ERROR`.
