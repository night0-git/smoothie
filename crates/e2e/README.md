smoothie-e2e
===

Black-box process integration and live E2E suites for `smoothied` and `smoothie-ctl`.

- **Offline daemon lifecycle (`daemon_lifecycle.rs`):** Zero-mock tests running with `--no-soloist` on plain `cargo test -p smoothie-e2e`.
- **Live Spotify + Soloist suites (`live_*.rs`):** Marked `#[ignore]` and verified against independent Spotify Web API ground truth and daemon rotating logs. Run serially after building the daemon and CLI binaries:

```bash
cargo build -p smoothie-daemon -p smoothie-ctl
cargo test -p smoothie-e2e -- --ignored --test-threads=1
```

Live suites load `.env` from the workspace root and seed an isolated temp `--data-dir` from `SMOOTHIE_E2E_SEED_DIR` (or the daemon's default data directory).
