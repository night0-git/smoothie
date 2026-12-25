#!/usr/bin/env bash
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel)"
DAEMON_BIN="$ROOT/target/release/smoothied"
CTL_BIN="$ROOT/target/release/smoothie-ctl"
GUI_BIN="$ROOT/frontends/spotifast/target/release/spotifast"
STALE_SIBLING="$ROOT/frontends/spotifast/target/release/smoothied"

echo "==> Building smoothied and smoothie-ctl (release)..."
cargo build --release --manifest-path "$ROOT/Cargo.toml" -p smoothie-daemon -p smoothie-ctl

echo "==> Building spotifast (release)..."
cargo build --release --manifest-path "$ROOT/frontends/spotifast/Cargo.toml"

# Prevent Spotifast's sibling-binary lookup from ever picking up an old copy.
rm -f "$STALE_SIBLING"

# Shut down any warm background daemon so this is a real cold start against the new binary.
echo "==> Shutting down any existing smoothied..."
"$CTL_BIN" --no-spawn shutdown 2>/dev/null || true

SOCK="${XDG_RUNTIME_DIR:-/tmp}/smoothie/smoothied.sock"
for _ in $(seq 1 50); do
    [[ ! -S "$SOCK" ]] && break
    sleep 0.1
done

echo "==> Launching spotifast with SMOOTHIE_DAEMON_BIN=$DAEMON_BIN"
exec env SMOOTHIE_DAEMON_BIN="$DAEMON_BIN" "$GUI_BIN" "$@"
