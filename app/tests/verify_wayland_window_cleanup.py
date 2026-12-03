#!/usr/bin/env python3
"""Verify real Wayland windows are destroyed before waiting in the tray.

Run in a Wayland desktop session. The fixture opens three temporary windows;
it does not load FNSync accounts, tasks or NAS sessions.
"""
import os
from pathlib import Path
import re
import subprocess


def check(protocol):
    live = set()
    cycles = 0
    observed = 0
    for line in protocol.splitlines():
        created = re.search(r'xdg_toplevel[#@](\d+)\.set_app_id\("fnsync-cleanup-test"\)', line)
        destroyed = re.search(r"xdg_toplevel[#@](\d+)\.destroy\(\)", line)
        if created:
            live.add(created[1])
            observed += 1
        if destroyed:
            live.discard(destroyed[1])
        if line.startswith("CLEANUP_IDLE_START"):
            assert not live, f"Live native windows at background wait: {live}"
            cycles += 1
    assert cycles == 3, f"Expected three close/reopen cycles, observed {cycles}"
    assert observed == 3, f"Expected three Wayland windows, observed {observed}"


if __name__ == "__main__":
    if not os.environ.get("WAYLAND_DISPLAY"):
        raise SystemExit("Run this check in a Wayland desktop session")
    root = Path(__file__).resolve().parents[2]
    result = subprocess.run(
        ["cargo", "run", "--locked", "--manifest-path", "app/Cargo.toml", "--example", "window_cleanup"],
        cwd=root,
        env={**os.environ, "WAYLAND_DEBUG": "client"},
        capture_output=True,
        text=True,
        timeout=120,
    )
    if result.returncode:
        raise SystemExit(result.stderr)
    check(result.stderr)
    print("Passed: three Wayland windows destroyed before background wait")
