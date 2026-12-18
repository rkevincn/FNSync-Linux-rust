#!/usr/bin/env python3
"""Cross-process check for the file-manager grouping feature.

Starts the Rust fixture (a real FUSE mount behind the production IPC socket)
plus one native and one Python extension client, then steps them through
on -> off -> on -> stop while asserting both clients own exactly the counts
they report. Visual behaviour is out of scope; this drives the real code
paths without a desktop session.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time

STEP_TIMEOUT = 15.0
TOTAL_TIMEOUT = 120.0


def wait_for(path, timeout=STEP_TIMEOUT):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return json.loads(path.read_text())
        time.sleep(0.05)
    raise SystemExit("timed out waiting for %s" % path)


def write_atomic(path, payload):
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(json.dumps(payload))
    os.replace(temp, path)


def run_client(binary, out, client_name, native_bin=None):
    """One consumer (native or python) against one fixture process."""
    args = argparse.Namespace(bin=binary, out=out, client=client_name)
    home = Path(os.environ["HOME"])
    # Each fixture run gets its own channel inside the shared HOME.
    signal = home / ("places-signal-" + args.client)
    if signal.exists():
        raise RuntimeError("fixture directory already exists")
    signal.mkdir(mode=0o700)
    client_env = dict(os.environ)
    client_env["FNSYNC_PLACES_FIXTURE"] = str(signal)
    client_env["FNSYNC_FUSE_TEST"] = "1"
    client_log = (out / (args.client + "-client.log")).open("w")
    if args.client == "native":
        command = [native_bin] if native_bin else ["bash", str(Path(__file__).resolve().parents[1] / "desktop/nautilus/test-native.sh")]
        client = subprocess.Popen(command + ["-p", "/native/places/socket"], env=client_env, stdout=client_log, stderr=subprocess.STDOUT)
    else:
        client = subprocess.Popen([
            "/usr/bin/python3",
            "-m",
            "unittest",
            "test_fnsync.PlacesSocketTests",
            "-v",
        ], cwd=str(Path(__file__).resolve().parents[1] / "desktop/nautilus"),
            env=client_env, stdout=client_log, stderr=subprocess.STDOUT)
    env = dict(os.environ)
    env["FNSYNC_PLACES_FIXTURE"] = str(signal)
    env["FNSYNC_FUSE_TEST"] = "1"
    env["FNSYNC_PLACES_CONSUMER"] = args.client
    server = subprocess.Popen(
        [
            args.bin,
            "--ignored",
            "--exact",
            "sync::demand::tests::places_socket_fixture",
            "--nocapture",
        ],
        env=env,
    )
    log = (out / (args.client + "-bridge.log")).open("w")
    try:
        ready = wait_for(signal / "ready.json")
        log.write("ready %s\n" % json.dumps(ready))
        log.flush()
        initial = wait_for(signal / ("obs-%s-0-ready.json" % args.client))
        assert initial["shadowed"] == [False] and initial["owned"] == [0], initial
        sequence = [
            ("1-on", True),
            ("2-off", False),
            ("3-on", True),
            ("4-stop", None),
        ]
        for index, (name, expected) in enumerate(sequence, start=1):
            write_atomic(signal / ("cmd-" + name), {"step": index})
            ack = wait_for(signal / ("ack-" + name + ".json"))
            log.write("ack %s %s\n" % (name, json.dumps(ack)))
            log.flush()
            # The daemon's answer is the truth this step must reproduce.
            if expected is not None and ack["places"] != expected:
                raise SystemExit("daemon published %r at %s" % (ack, name))
            # Wait for this client to observe the step before the next one.
            observed = wait_for(signal / ("obs-%s-%s.json" % (args.client, name)))
            log.write("obs %s %s\n" % (name, json.dumps(observed)))
            log.flush()
            if observed["shadowed"][-1] != (False if expected is None else expected):
                raise SystemExit("client saw %r, daemon published %r" % (observed, expected))
            if observed["owned"][-1] != (1 if expected else 0):
                raise SystemExit("owned count mismatch: %r" % (observed,))
        client_code = client.wait(timeout=15)
        log.write("client exit %d\n" % client_code)
        if client_code != 0: raise RuntimeError("consumer failed")
        return_code = server.wait(timeout=TOTAL_TIMEOUT)
        log.write("server exit %d\n" % return_code)
        if return_code != 0:
            raise SystemExit("fixture failed")
    finally:
        (signal / "abort").write_text("stop")
        if server.poll() is None:
            server.wait(timeout=30)
        if client.poll() is None: client.terminate()
        try:
            client.wait(timeout=30)
        except subprocess.TimeoutExpired:
            client.kill()
            client.wait(timeout=10)
        log.write("client exit %d\n" % client.returncode)
        log.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", required=True, help="cargo test binary")
    parser.add_argument("--out", required=True, help="evidence directory")
    parser.add_argument("--native-bin")
    parser.add_argument("--client", choices=("native", "python", "both"), default="both")
    options = parser.parse_args()
    out = Path(options.out)
    names = ("native", "python") if options.client == "both" else (options.client,)
    for name in names:
        run_client(options.bin, out, name, options.native_bin)
        print("bridge ok: %s" % name)


if __name__ == "__main__":
    main()
