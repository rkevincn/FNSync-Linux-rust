"""GUI integration witness; caller owns and cleans the UUID NAS root.

No secrets appear in command arguments or output. Uses the real application,
its persistent task files, ordinary Python file I/O, and independent CLI reads.
"""
import argparse
import errno
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
import uuid


def wait_for(check, label, seconds=45):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(0.15)
    raise RuntimeError("GUI验收超时：" + label)


def owned_mount(path):
    target = str(path).replace(" ", "\\040")
    return any(line.split()[4] == target and
               line.split(" - ", 1)[1].split()[1] == "fnsync"
               for line in Path("/proc/self/mountinfo").read_text().splitlines())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--credentials", required=True, type=Path)
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True)
    parser.add_argument("--root", required=True)
    parser.add_argument("--workdir", required=True, type=Path)
    parser.add_argument("--http", action="store_true")
    args = parser.parse_args()
    assert args.root.rsplit("/", 1)[1].startswith("sync-acceptance-")
    uuid.UUID(args.root.rsplit("/", 1)[1].removeprefix("sync-acceptance-"))
    creds = dict(line.split("=", 1) for line in args.credentials.read_text().splitlines()
                 if "=" in line)
    args.workdir.mkdir(parents=True, exist_ok=True)
    binary = str(args.binary.resolve())
    base = [binary, "--host", args.host, "--port", args.port,
            "--credentials", str(args.credentials.resolve())]
    if args.http:
        base.append("--http")

    def cli(command, root, *extra):
        result = subprocess.run(base + ["--transfer", command, "--root", root] + list(extra),
                                capture_output=True, timeout=90,
                                env={**os.environ, "XDG_CONFIG_HOME": str(args.workdir / "cli-config")})
        if result.returncode:
            raise RuntimeError("GUI独立CLI核验失败：" + result.stderr.decode(errors="replace"))
        return result.stdout

    results = {}
    for demand in [False, True]:
        label = "gui-demand" if demand else "gui-normal"
        print("GUI验收：" + label, flush=True)
        remote = args.root + "/" + label
        cli("mkdir", args.root, "--file", label)
        work = args.workdir / label
        work.mkdir()
        pc = work / "local"
        pc.mkdir()
        cfg = work / "config" / "fn-sync-client"
        cfg.mkdir(parents=True, mode=0o700)
        settings = dict(conn_type="FnLan", address=args.host, username=creds["user"],
                        password=creds["password"], https=not args.http, port=int(args.port),
                        accept_self_signed=True, language="zh-CN")
        with os.fdopen(os.open(cfg / "settings.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                               0o600), "w") as file:
            json.dump(settings, file)
        task = dict(id=1, nas_id=1, name="真实同步验收", mode="TwoWay", nas_path=remote,
                    pc_path=str(pc), status="Completed", open_cloud=demand,
                    is_init_sync=False, local=[], remote=[],
                    filter=dict(ignore_dotfiles=True, enable_ignore_ext=True,
                                ignore_extensions="log, dmg", enable_size_lower=False,
                                size_lower_bound=0, enable_size_upper=False, size_upper_bound=0))
        state = dict(nas=dict(name="验收 NAS", address=args.host, conn_type="LAN",
                             username=creds["user"], https=True, port=int(args.port)),
                     connected=False, tasks=[task], logs=[],
                     settings=dict(auto_start=False, auto_update=False, language="zh-CN",
                                   upload_limit_kb=0, download_limit_kb=0,
                                   log_retention_days=360, log_retention_count=1000000))
        (cfg / "tasks.json").write_text(json.dumps(state, ensure_ascii=False))
        original = b"GUI initial NAS content\n" * 512
        local_edit = original[:2048] + b"PC EDIT\n" + original[2056:]
        nas_edit = local_edit[:4096] + b"NAS EDIT\n" + local_edit[4105:]
        source = work / "source.bin"
        source.write_bytes(original)
        cli("upload", remote, "--file", "doc.bin", "--input", str(source))
        env = os.environ.copy()
        env["XDG_CONFIG_HOME"] = str(cfg.parent)
        env.pop("FNSYNC_TRACE", None)
        env.pop("FNSYNC_TRACE_FILE", None)

        def saved():
            try:
                return json.loads((cfg / "tasks.json").read_text())
            except (ValueError, OSError):
                return state

        def ready():
            current = saved()["tasks"][0]
            return current["status"] == "Completed" and current["is_init_sync"] and \
                any(f["path"] == "doc.bin" and f["placeholder"] == demand
                    for f in current["local"])

        log = open(work / "app.log", "wb")
        child = subprocess.Popen([binary, "--auto-connect", "--auto-scan"],
                                 env=env, stdout=log, stderr=log)
        try:
            wait_for(ready, label + "任务首次完成")
            assert child.poll() is None
            assert list(pc.iterdir())[0].name == "doc.bin"
            assert (pc / "doc.bin").stat().st_size == len(original)
            cache = cfg / "tasks" / "task-1" / "cache"
            if demand:
                assert owned_mount(pc)
                assert list((cache / "objects").iterdir()) == []
            assert (pc / "doc.bin").read_bytes() == original
            if demand:
                objects = list((cache / "objects").iterdir())
                assert len(objects) == 1
                mtimes = [p.stat().st_mtime_ns for p in objects]
                assert (pc / "doc.bin").read_bytes() == original
                assert mtimes == [p.stat().st_mtime_ns for p in objects]
            with open(pc / "doc.bin", "wb") as file:
                file.write(local_edit)
                file.flush()
                os.fsync(file.fileno())
            if not demand:
                wait_for(lambda: any(row["action"] == "up" and row["file"] == "doc.bin"
                                     for row in saved()["logs"]), label + "电脑更新写回")
            output = work / "readback.bin"
            cli("download", remote, "--file", "doc.bin", "--output", str(output))
            assert output.read_bytes() == local_edit
            source.write_bytes(nas_edit)
            cli("update", remote, "--file", "doc.bin", "--input", str(source))
            wait_for(lambda: (pc / "doc.bin").read_bytes() == nas_edit,
                     label + "NAS更新到电脑")
            snapshot = saved()
            assert snapshot["tasks"][0]["is_init_sync"]
            # Exercise actual GUI crash/restart. The second run must recover
            # its owned dead FUSE mount and close via the app's screenshot path.
            child.kill()
            child.wait(timeout=10)
            shot = args.workdir / (label + ".png")
            child = subprocess.Popen([binary, "--auto-connect", "--auto-scan",
                                      "--screenshot", str(shot)],
                                     env=env, stdout=log, stderr=log)
            code = child.wait(timeout=60)
            assert code == 0 and shot.is_file(), "GUI重启/截图退出失败"
            assert not owned_mount(pc), "GUI退出留下挂载"
            assert (pc / "doc.bin").read_bytes() == nas_edit
            assert saved()["tasks"][0]["is_init_sync"]
            shot_copy = Path(__file__).parents[1] / "app" / "shots" / ("complete-sync-" + label + ".png")
            shot_copy.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(shot, shot_copy)
            results[label] = dict(initial_sync=True, metadata_only=demand,
                                  ordinary_read_write=True, nas_update=True,
                                  persisted_task=True, restart=True, unmounted=True)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=10)
            log.close()
            if owned_mount(pc):
                try:
                    pc.stat()
                except OSError as error:
                    if error.errno == errno.ENOTCONN:
                        subprocess.run(["fusermount3", "-u", str(pc)], check=True, timeout=10)
            if owned_mount(pc):
                raise RuntimeError("GUI测试挂载未卸载：" + str(pc))
            # Keep screenshots and sanitized logs; erase the isolated secrets.
            shutil.rmtree(cfg)
    destination = Path(__file__).parent / "gui-sync-results.json"
    destination.write_text(json.dumps(results, ensure_ascii=False, indent=2))
    print(json.dumps(results, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
