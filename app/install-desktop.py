#!/usr/bin/env python3
"""Install per-user FNSync launcher, emblems, and Nautilus 4 integration."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

app = Path(__file__).resolve().parent
binary = app / "target/release/fnsync"
if not binary.is_file():
    raise SystemExit("Build first with cargo build --release --manifest-path app/Cargo.toml")

share = Path(os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share")
destination = share / "fnsync/bin/fnsync"
destination.parent.mkdir(parents=True, exist_ok=True)
with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as staged:
    try:
        with binary.open("rb") as source:
            shutil.copyfileobj(source, staged)
        os.fchmod(staged.fileno(), 0o755)
        staged.flush()
        os.fsync(staged.fileno())
        os.replace(staged.name, destination)
    finally:
        Path(staged.name).unlink(missing_ok=True)
binary = destination

icons = share / "icons/hicolor/256x256/apps"
icons.mkdir(exist_ok=True, parents=True)
icon = icons / "fnsync.png"
shutil.copyfile(app / "assets/fnsync.png", icon)

# Install scalable Nautilus status emblems (.svg + .icon metadata).
emblems_src = app / "desktop/nautilus/emblems"
emblems_dst = share / "icons/hicolor/scalable/emblems"
if emblems_src.is_dir():
    emblems_dst.mkdir(exist_ok=True, parents=True)
    for pattern in ("*.svg", "*.icon"):
        for item in emblems_src.glob(pattern):
            shutil.copyfile(item, emblems_dst / item.name)
    if shutil.which("gtk-update-icon-cache"):
        subprocess.run(
            ["gtk-update-icon-cache", "-q", "-f", "-t", str(share / "icons/hicolor")],
            check=False,
        )

# Build and install native Nautilus 4 extension when C compiler + GLib dev headers exist.
build_nautilus = app / "desktop/nautilus/build-nautilus.sh"
if build_nautilus.is_file() and shutil.which("cc"):
    env = os.environ.copy()
    env["XDG_DATA_HOME"] = str(share)
    res = subprocess.run([str(build_nautilus)], env=env, check=False)
    if res.returncode != 0:
        print("Warning: skipped native Nautilus 4 extension build (install libglib2.0-dev to enable).")

applications = share / "applications"
applications.mkdir(exist_ok=True, parents=True)
# The desktop entry value and the quoted Exec argument each interpret escapes.
escaped = str(binary).replace("%", "%%")
for char in ('\\', '"', '`', '$'):
    escaped = escaped.replace(char, '\\' + char)
escaped = escaped.replace('\\', '\\\\')
entry = applications / "fnsync.desktop"
# A file icon also works when the user's icon-theme cache predates this install.
icon_path = str(icon.resolve()).replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r")
entry.write_text(
    "[Desktop Entry]\nType=Application\nName=FNSync\nName[zh_CN]=飞牛同步\n"
    f'Exec="{escaped}"\nIcon={icon_path}\nTerminal=false\nStartupWMClass=fnsync\n'
    "StartupNotify=true\nCategories=Network;FileTransfer;\n",
    encoding="utf-8",
)
print(entry)
