#!/usr/bin/env python3
"""Interactive real-world smoke walkthrough for smoothie-ctl and smoothied.

Spawns an isolated smoothied instance in a private (0700) temporary directory,
seeds it with existing OAuth and Soloist credentials (symlinking soloist/builds
so no binary is re-downloaded and your real library.db is untouched), exercises
everyday smoothie-ctl commands across cold-start, library, playback, queue,
remote transfer, and extras, and audits the daemon log for WARN/ERROR entries.

Usage:
  cargo build --release -p smoothie-daemon -p smoothie-ctl
  python3 scripts/ctl_walkthrough.py
  python3 scripts/ctl_walkthrough.py --profile debug --keep-logs
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any, Callable

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
CMD_TIMEOUT_SECS = 30
DAEMON_READY_TIMEOUT_SECS = 5.0


def default_seed_dir() -> pathlib.Path:
    env_seed = os.environ.get("SMOOTHIE_E2E_SEED_DIR")
    if env_seed:
        return pathlib.Path(env_seed).expanduser()
    xdg_data = os.environ.get("XDG_DATA_HOME")
    base = pathlib.Path(xdg_data).expanduser() if xdg_data else pathlib.Path.home() / ".local/share"
    return base / "smoothie"


def load_env_file(env: dict[str, str], env_path: pathlib.Path) -> None:
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        env.setdefault(key.strip(), value.strip().strip("\"'"))


def seed_isolated_data_dir(seed_dir: pathlib.Path, data_dir: pathlib.Path) -> tuple[bool, bool]:
    """Copies OAuth and Soloist credentials without touching the user's real library.db."""
    has_token = False
    has_soloist = False

    token_src = seed_dir / "webapi-token.json"
    if token_src.is_file():
        shutil.copy2(token_src, data_dir / "webapi-token.json")
        has_token = True

    soloist_data_src = seed_dir / "soloist-data"
    if soloist_data_src.is_dir():
        shutil.copytree(soloist_data_src, data_dir / "soloist-data")
        has_soloist = True

    soloist_src = seed_dir / "soloist"
    if soloist_src.is_dir():
        soloist_dst = data_dir / "soloist"
        soloist_dst.mkdir(parents=True, exist_ok=True)
        for item in soloist_src.iterdir():
            dst = soloist_dst / item.name
            if item.name == "builds":
                os.symlink(item, dst)
            elif item.is_dir():
                shutil.copytree(item, dst)
            else:
                shutil.copy2(item, dst)

    return has_token, has_soloist


def purge_seeded_credentials(data_dir: pathlib.Path) -> None:
    """Removes copied credentials from scratch storage after the daemon exits."""
    for name in ("webapi-token.json", "soloist-data", "soloist"):
        target = data_dir / name
        if target.is_symlink() or target.is_file():
            target.unlink(missing_ok=True)
        elif target.is_dir():
            shutil.rmtree(target, ignore_errors=True)


class WalkthroughRunner:
    def __init__(
        self,
        ctl_bin: pathlib.Path,
        socket_path: pathlib.Path,
        env: dict[str, str],
    ) -> None:
        self.ctl_bin = ctl_bin
        self.socket_path = socket_path
        self.env = env
        self.failures: list[str] = []

    def ctl(
        self,
        args: list[str],
        *,
        expect_ok: bool | None = True,
        parse_json: bool = False,
        no_spawn: bool = True,
        label: str | None = None,
    ) -> tuple[Any | None, subprocess.CompletedProcess[str] | None]:
        cmd = [str(self.ctl_bin), "--socket", str(self.socket_path)]
        if no_spawn:
            cmd.append("--no-spawn")
        if parse_json:
            cmd.append("--json")
        cmd.extend(args)

        tag = label or " ".join(args)
        t0 = time.monotonic()
        try:
            res = subprocess.run(
                cmd,
                env=self.env,
                text=True,
                capture_output=True,
                timeout=CMD_TIMEOUT_SECS,
                check=False,
            )
        except subprocess.TimeoutExpired:
            ms = int((time.monotonic() - t0) * 1000)
            print(f"  [TIMEOUT {ms:4d}ms] smoothie-ctl {tag}")
            self.failures.append(f"CMD TIMED OUT after {CMD_TIMEOUT_SECS}s: {tag}")
            return None, None

        ms = int((time.monotonic() - t0) * 1000)
        ok = res.returncode == 0
        status_str = "OK" if ok else f"ERR({res.returncode})"
        preview = (res.stdout.strip() or res.stderr.strip()).replace("\n", " ")[:140]
        print(f"  [{status_str:7s} {ms:4d}ms] smoothie-ctl {tag} -> {preview}")

        if expect_ok is True and not ok:
            self.failures.append(f"CMD FAILED: {tag} -> rc={res.returncode} stderr={res.stderr.strip()}")
        if expect_ok is False and ok:
            self.failures.append(f"CMD UNEXPECTEDLY SUCCEEDED: {tag} -> stdout={res.stdout.strip()}")

        if parse_json and ok:
            try:
                return json.loads(res.stdout), res
            except json.JSONDecodeError as exc:
                self.failures.append(f"INVALID JSON from {tag}: {exc}")
                return None, res
        return None, res

    def status_snap(self) -> dict[str, Any] | None:
        data, _ = self.ctl(["status"], parse_json=True, label="status")
        if isinstance(data, dict):
            snap = data.get("snapshot")
            if isinstance(snap, dict):
                return snap
        return None

    def wait_until(
        self,
        desc: str,
        predicate: Callable[[], Any],
        *,
        timeout: float = 12.0,
        interval: float = 0.5,
    ) -> Any:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = predicate()
            if last:
                return last
            time.sleep(interval)
        self.failures.append(f"TIMEOUT waiting for {desc} (last={last})")
        return None


def wait_for_daemon_socket(
    daemon: subprocess.Popen[bytes],
    socket_path: pathlib.Path,
    timeout: float = DAEMON_READY_TIMEOUT_SECS,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if socket_path.exists():
            return True
        if daemon.poll() is not None:
            return False
        time.sleep(0.1)
    return socket_path.exists()


def run_walkthrough(runner: WalkthroughRunner, *, skip_remote: bool) -> None:
    print("=== 1. Cold-start & Remote/Detached transport controls ===")
    runner.wait_until(
        "soloist connected",
        lambda: (s := runner.status_snap()) and s["health"]["soloist_connected"],
        timeout=10.0,
    )
    # Give Soloist a moment to deliver its initial Connect state before reconciling.
    time.sleep(2.5)
    runner.ctl(["reconcile"])
    s0 = runner.status_snap()
    if s0 is None:
        runner.failures.append("Could not read initial status snapshot after reconcile")
        return

    print(
        f"  Initial state: sync={s0['sync_state']} status={s0['playback']['status']} "
        f"item={bool(s0['playback']['item'])}"
    )
    if s0["sync_state"] == "RemoteActive":
        print("  RemoteActive on cold start -> testing remote toggle and claim...")
        orig_playing = s0["playback"]["status"] == "Playing"
        runner.ctl(["toggle"], label="cold-start remote toggle #1")
        time.sleep(0.5)
        runner.ctl(["toggle"], label="cold-start remote toggle #2 (restore)")
        time.sleep(0.5)
        if orig_playing:
            runner.ctl(["pause"], label="pause remote before claiming local muted")
            time.sleep(0.5)
        runner.ctl(["claim"], label="claim local Soloist")
        runner.wait_until(
            "local active after claim",
            lambda: (s := runner.status_snap()) and s["sync_state"] == "LocalActive",
            timeout=12.0,
        )
        s_claimed = runner.status_snap()
        if s_claimed and s_claimed["sync_state"] == "LocalActive":
            runner.ctl(["volume", "0"])
    elif s0["sync_state"] == "Detached":
        runner.ctl(["toggle"], expect_ok=None, label="toggle (detached #1)")
        s1 = runner.status_snap()
        if s1 and s1["playback"]["status"] == "Playing" and s1["playback"]["item"] is None:
            runner.failures.append("BUG: toggle while Detached fabricated Playing with item=None")
        _, r2 = runner.ctl(["toggle"], expect_ok=None, label="toggle (detached #2)")
        if r2 and ("403" in r2.stderr or "Restriction violated" in r2.stderr):
            runner.failures.append(f"BUG: second toggle while Detached hit 403: {r2.stderr.strip()}")

    print("\n=== 2. Library sync, punctuation search & playlist lock ===")
    runner.ctl(["library", "sync"])

    def sync_done(require_playlists: bool) -> bool:
        snap = runner.status_snap()
        if not snap:
            return False
        phase = snap["library_sync"]["phase"]
        if phase == "Error":
            runner.failures.append(f"Library sync entered Error phase: {snap['library_sync']}")
            return True
        if phase != "Idle":
            return False
        return (snap["playlist_count"] > 0) if require_playlists else True

    runner.wait_until("library sync idle", lambda: sync_done(require_playlists=True), timeout=20.0)
    s_sync1 = runner.status_snap()
    reqs_before = s_sync1["health"]["http_requests_total"] if s_sync1 else 0
    runner.ctl(["library", "sync"], label="library sync (delta #2)")
    runner.wait_until("delta sync #2 idle", lambda: sync_done(require_playlists=False), timeout=10.0)
    s_sync2 = runner.status_snap()
    if s_sync2:
        print(
            f"  Delta sync #2 HTTP delta: {s_sync2['health']['http_requests_total'] - reqs_before} "
            f"(playlists={s_sync2['playlist_count']})"
        )

    runner.ctl(["library", "search", "a & b"], parse_json=True)
    runner.ctl(["library", "search", "--", "---"], parse_json=True)

    pls_data, _ = runner.ctl(["library", "playlists"], parse_json=True)
    playlists = pls_data["data"]["Playlists"] if pls_data else []
    usable = [p for p in playlists if p.get("track_count", 0) >= 3]
    print(f"  Found {len(playlists)} playlists ({len(usable)} with >=3 tracks)")
    if not usable:
        runner.failures.append("Need at least one playlist with >=3 tracks in the test account")
        return

    p1 = usable[0]
    p2 = usable[1] if len(usable) > 1 else usable[0]

    runner.ctl(["library", "lock", p1["id"]])
    runner.ctl(["library", "unlock", p1["id"]])

    p1_tracks_data, _ = runner.ctl(["library", "tracks", p1["id"]], parse_json=True)
    p1_tracks = p1_tracks_data["data"]["Tracks"] if p1_tracks_data else []
    if not p1_tracks:
        runner.failures.append(f"Playlist {p1['id']} returned no tracks after sync")
        return
    t_insert = p1_tracks[-1]["uri"]

    print("\n=== 3. Basic local playback lifecycle ===")
    runner.ctl(["play", "--context", f"spotify:playlist:{p1['id']}"])
    # Wait for Connect delivery on P1 and initial Soloist buffering before toggling pause.
    time.sleep(1.5)
    runner.wait_until(
        "local playing P1",
        lambda: (s := runner.status_snap())
        and s["sync_state"] == "LocalActive"
        and s["playback"]["status"] == "Playing",
        timeout=12.0,
    )
    runner.ctl(["volume", "0"])
    time.sleep(0.3)

    runner.ctl(["toggle"], label="toggle -> pause")
    runner.wait_until(
        "paused",
        lambda: (s := runner.status_snap()) and s["playback"]["status"] == "Paused",
        timeout=8.0,
    )
    runner.ctl(["toggle"], label="toggle -> play")
    runner.wait_until(
        "playing",
        lambda: (s := runner.status_snap()) and s["playback"]["status"] == "Playing",
        timeout=8.0,
    )
    runner.ctl(["pause"])
    runner.wait_until(
        "paused #2",
        lambda: (s := runner.status_snap()) and s["playback"]["status"] == "Paused",
        timeout=8.0,
    )
    runner.ctl(["resume"])
    runner.wait_until(
        "playing #2",
        lambda: (s := runner.status_snap()) and s["playback"]["status"] == "Playing",
        timeout=8.0,
    )

    runner.ctl(["seek", "25000"])
    time.sleep(0.6)
    runner.ctl(["reconcile"])
    s_seek = runner.status_snap()
    pos = (
        s_seek["playback"]["position"]["position_ms"]
        if s_seek and s_seek["playback"]["position"]
        else -1
    )
    print(f"  Position after seek(25000)+reconcile: {pos}ms")
    if not (20_000 <= pos <= 40_000):
        runner.failures.append(f"Position after seek(25000)+reconcile looks skewed: {pos}ms")

    runner.ctl(["shuffle", "on"])
    runner.ctl(["shuffle", "on"], label="shuffle on (noop)")
    runner.ctl(["shuffle", "off"])
    runner.ctl(["repeat", "context"])
    runner.ctl(["repeat", "track"])
    runner.ctl(["repeat", "off"])
    time.sleep(0.5)

    runner.ctl(["next"])
    time.sleep(1.0)
    runner.ctl(["prev"])
    time.sleep(1.0)

    print("\n=== 4. Queue editing, loop-manual & context switch ===")
    runner.ctl(["queue", "next", t_insert])
    runner.ctl(["queue", "list"], parse_json=True)
    runner.ctl(["queue", "loop-manual", "on"])
    runner.ctl(["next"], label="next into manual loop")
    time.sleep(1.0)
    runner.ctl(["prev"], label="prev out of manual loop")
    time.sleep(1.0)
    s_q = runner.status_snap()
    if s_q:
        print(
            f"  After manual loop next+prev: manual_len={s_q['queue']['manual_len']} "
            f"loop_manual={s_q['queue']['loop_manual_only']} dirty={s_q['queue']['dirty']}"
        )

    # Switch directly to a second playlist without manually clearing loop-manual or dirty edits.
    runner.ctl(["play", "--context", f"spotify:playlist:{p2['id']}"], label="switch context to P2")
    runner.ctl(["volume", "0"])
    time.sleep(2.0)
    s_p2 = runner.status_snap()
    if s_p2:
        print(
            f"  After context switch to P2: ctx={s_p2['playback']['context_uri']} "
            f"loop_manual={s_p2['queue']['loop_manual_only']} dirty={s_p2['queue']['dirty']}"
        )
        if s_p2["queue"]["loop_manual_only"]:
            runner.failures.append("BUG: loop_manual_only leaked into P2 after context switch")
        if s_p2["playback"]["context_uri"] != f"spotify:playlist:{p2['id']}":
            runner.failures.append(
                f"BUG: context mismatch after switch: got {s_p2['playback']['context_uri']}"
            )

    print("\n=== 5. Remote device transfer, controls & claim ===")
    runner.ctl(["pause"])
    runner.wait_until(
        "paused before transfer",
        lambda: (s := runner.status_snap()) and s["playback"]["status"] == "Paused",
        timeout=8.0,
    )
    if skip_remote:
        print("  Skipping remote transfer check (--skip-remote).")
    else:
        devs_data, _ = runner.ctl(["devices"], parse_json=True)
        devices = devs_data["data"]["Devices"] if devs_data else []
        remotes = [d for d in devices if not d["is_local"] and not d["is_restricted"]]
        if remotes:
            rem = remotes[0]
            print(f"  Testing remote device: {rem['name']} ({rem['id']})")
            runner.ctl(["transfer", rem["id"], "--no-handoff"])
            runner.wait_until(
                "RemoteActive",
                lambda: (s := runner.status_snap()) and s["sync_state"] == "RemoteActive",
                timeout=10.0,
            )
            s_rem = runner.status_snap()
            if s_rem:
                print(
                    f"  RemoteActive snap: status={s_rem['playback']['status']} "
                    f"vol={s_rem['playback']['volume_pct']} shuffle={s_rem['playback']['shuffle']} "
                    f"loop_manual={s_rem['queue']['loop_manual_only']}"
                )
                if s_rem["queue"]["loop_manual_only"]:
                    runner.failures.append("BUG: loop_manual_only remained true in RemoteActive")
            runner.ctl(["toggle"], label="remote toggle -> play")
            time.sleep(0.8)
            runner.ctl(["toggle"], label="remote toggle -> pause")
            time.sleep(1.5)
            runner.ctl(["claim"])
            runner.wait_until(
                "reclaimed LocalActive",
                lambda: (s := runner.status_snap()) and s["sync_state"] == "LocalActive",
                timeout=12.0,
            )
            s_reclaimed = runner.status_snap()
            if s_reclaimed and s_reclaimed["sync_state"] == "LocalActive":
                runner.ctl(["volume", "0"])
                if s_reclaimed["playback"]["status"] == "Playing":
                    runner.ctl(["pause"])
        else:
            print("  No secondary Connect device online; skipping remote transfer check.")

    print("\n=== 6. Extras & clean shutdown ===")
    runner.ctl(["profile"], parse_json=True)
    runner.ctl(["browse"], parse_json=True)
    runner.ctl(["lyrics"], parse_json=True)
    runner.ctl(["history", "recent"], parse_json=True)
    runner.ctl(["snapshots", "list"], parse_json=True)
    runner.ctl(["health"], parse_json=True)
    runner.ctl(["shutdown"])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run an interactive live smoke walkthrough of smoothie-ctl against an isolated smoothied."
    )
    parser.add_argument(
        "--profile",
        choices=("release", "debug"),
        default="release",
        help="Cargo target profile to execute (default: release).",
    )
    parser.add_argument(
        "--seed-dir",
        type=pathlib.Path,
        default=None,
        help="Directory containing webapi-token.json and soloist-data (default: SMOOTHIE_E2E_SEED_DIR or XDG data dir).",
    )
    parser.add_argument(
        "--env-file",
        type=pathlib.Path,
        default=REPO_ROOT / ".env",
        help="Optional .env file supplying SPOTIFY_CLIENT_ID (default: <repo>/.env).",
    )
    parser.add_argument(
        "--work-dir",
        type=pathlib.Path,
        default=None,
        help="Scratch directory for the isolated daemon (default: fresh private temp directory).",
    )
    parser.add_argument(
        "--keep-logs",
        action="store_true",
        help="Preserve daemon logs after a passing run (logs are always kept on failure).",
    )
    parser.add_argument(
        "--skip-remote",
        action="store_true",
        help="Skip secondary Connect device transfer checks.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    target_dir = REPO_ROOT / "target" / args.profile
    ctl_bin = target_dir / "smoothie-ctl"
    daemon_bin = target_dir / "smoothied"
    if not ctl_bin.is_file() or not daemon_bin.is_file():
        flag = " --release" if args.profile == "release" else ""
        print(
            f"Missing {args.profile} binaries. Build them first:\n"
            f"  cargo build{flag} -p smoothie-daemon -p smoothie-ctl",
            file=sys.stderr,
        )
        return 2

    seed_dir = args.seed_dir.expanduser() if args.seed_dir else default_seed_dir()
    env = os.environ.copy()
    load_env_file(env, args.env_file.expanduser())
    env["SMOOTHIE_DAEMON_BIN"] = str(daemon_bin)

    if not env.get("SPOTIFY_CLIENT_ID"):
        print(
            "Missing SPOTIFY_CLIENT_ID (set it in the environment or pass --env-file).",
            file=sys.stderr,
        )
        return 2

    custom_work_dir = args.work_dir is not None
    if custom_work_dir:
        base_dir = args.work_dir.expanduser()
        if base_dir.exists():
            shutil.rmtree(base_dir)
        base_dir.mkdir(parents=True, mode=0o700)
    else:
        base_dir = pathlib.Path(tempfile.mkdtemp(prefix="smoothie-ctl-walkthrough-"))
    os.chmod(base_dir, 0o700)

    data_dir = base_dir / "data"
    logs_dir = base_dir / "logs"
    data_dir.mkdir(mode=0o700)
    logs_dir.mkdir(mode=0o700)
    socket_path = base_dir / "smoothied.sock"

    has_token, has_soloist = seed_isolated_data_dir(seed_dir, data_dir)
    if not has_token or not has_soloist:
        print(
            f"Seed directory {seed_dir} is missing required credentials "
            f"(webapi-token.json={has_token}, soloist-data={has_soloist}).\n"
            "Log in with smoothie first or pass --seed-dir.",
            file=sys.stderr,
        )
        shutil.rmtree(base_dir, ignore_errors=True)
        return 2

    runner = WalkthroughRunner(ctl_bin=ctl_bin, socket_path=socket_path, env=env)
    daemon = subprocess.Popen(
        [
            str(daemon_bin),
            "--socket",
            str(socket_path),
            "--data-dir",
            str(data_dir),
            "--log-dir",
            str(logs_dir),
            "--verbose",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        if not wait_for_daemon_socket(daemon, socket_path):
            rc = daemon.poll()
            runner.failures.append(
                f"smoothied did not bind {socket_path} within {DAEMON_READY_TIMEOUT_SECS}s (exit={rc})"
            )
        else:
            run_walkthrough(runner, skip_remote=args.skip_remote)
            if daemon.poll() is None:
                try:
                    daemon.wait(timeout=8.0)
                except subprocess.TimeoutExpired:
                    runner.failures.append("smoothied did not exit cleanly after shutdown")
    finally:
        if daemon.poll() is None:
            daemon.terminate()
            try:
                daemon.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait(timeout=5.0)
        # Always purge copied OAuth/Soloist credentials before returning.
        purge_seeded_credentials(data_dir)
        socket_path.unlink(missing_ok=True)

    print("\n=== Daemon Log WARN/ERROR Check ===")
    for log_file in sorted(logs_dir.glob("*.log")):
        lines = log_file.read_text(encoding="utf-8", errors="replace").splitlines()
        bad = [line for line in lines if " WARN " in line or " ERROR " in line]
        print(f"  {log_file.name}: {len(lines)} lines, {len(bad)} WARN/ERROR")
        for entry in bad[:20]:
            print("   ", entry[:200])

    keep_logs = bool(runner.failures) or args.keep_logs or custom_work_dir
    if keep_logs:
        shutil.rmtree(data_dir, ignore_errors=True)
        print(f"  Logs preserved at: {logs_dir}")
    else:
        shutil.rmtree(base_dir, ignore_errors=True)

    print("\n=== SUMMARY ===")
    if runner.failures:
        print(f"FAILED ({len(runner.failures)} issues):")
        for failure in runner.failures:
            print("  -", failure)
        return 1

    print("ALL INTERACTIVE SMOKE CHECKS PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
