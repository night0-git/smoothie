smoothie-e2e
===

Black-box process integration and live E2E suites dedicated to `smoothied`.

- **Offline daemon lifecycle (`daemon_lifecycle.rs`):** Zero-mock tests running with `--no-soloist` on plain `cargo test -p smoothie-e2e`.
- **Compile-time `Command` coverage map (`src/coverage.rs`):** Exhaustive `match` mapping every `smoothie_protocol::Command` variant to its owning live E2E test (with `StartOAuthLogin` explicitly marked interactive-only), verified offline by `cargo test -p smoothie-e2e`.
- **Live Spotify + Soloist suites (`live_*.rs`):** Marked `#[ignore]` and verified against independent Spotify Web API ground truth and daemon rotating logs. Run serially after building the daemon binary:

```bash
cargo build -p smoothie-daemon -p smoothie-ctl
cargo test -p smoothie-e2e -- --ignored --test-threads=1
```

Live suites load `.env` from the workspace root and seed an isolated temp `--data-dir` from `SMOOTHIE_E2E_SEED_DIR` (or the daemon's default data directory). Every HTTP request, IPC call, poll loop, and test body runs under an explicit timeout, and failures are classified as `RATE_LIMIT`, `NETWORK_TIMEOUT`, or `DETERMINISTIC_BUG` with saved daemon logs under `target/e2e-logs/`.
