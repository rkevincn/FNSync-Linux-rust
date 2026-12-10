# SPDX-License-Identifier: GPL-3.0-only
# Portions adapted from xmlijian/fn-sync-linux-unofficial commit
# 9c2a0d59c6fc39acb568a35344146ae743c2d38a (GPL-3.0):
# fn-sync-linux-generic/scripts/desktop/{fnsync_ipc,fnsync_menu,fnsync_status}.py.
# Changes 2026-12-02: use mount-owned URI batches, operation IDs, push subscribe
# with anti-flicker grace merging, Nautilus 4.1/4.0/3.0 compatibility, and
# quiet-on-success / banner-aware failure feedback.
# Changes 2026-12-03: structured FNSync submenu with state summary and icons,
# list-view status column, native Nautilus 4 PropertiesModelProvider, app open
# shortcut, and automatic deduplication against native libfnsync-nautilus.so.
"""Nautilus integration for a running FNSync desktop instance."""
from concurrent.futures import ThreadPoolExecutor
from glob import glob
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
import threading
import time

_NAUTILUS_API = None
try:
    import gi

    for _ver in ("4.1", "4.0", "3.0"):
        try:
            gi.require_version("Nautilus", _ver)
            _NAUTILUS_API = _ver
            break
        except ValueError:
            continue
    from gi.repository import Gio, GLib, GObject, Nautilus

    _HAS_NAUTILUS = _NAUTILUS_API is not None
except (ImportError, ValueError):
    Gio = GLib = GObject = Nautilus = None
    _HAS_NAUTILUS = False


def has_native_extension():
    """Return True when the native C Nautilus 4 extension is installed."""
    data_home = Path(os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share")
    candidates = [
        str(data_home / "nautilus/extensions-4/libfnsync-nautilus.so"),
        "/usr/lib/nautilus/extensions-4/libfnsync-nautilus.so",
    ]
    candidates.extend(glob("/usr/lib/*/nautilus/extensions-4/libfnsync-nautilus.so"))
    return any(os.path.isfile(p) for p in candidates)


def socket_path():
    config_home = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    config = (Path(config_home) / "fn-sync-client").resolve()
    key = hashlib.sha256(os.fsencode(config)).hexdigest()[:16]
    runtime = os.environ.get("XDG_RUNTIME_DIR") or f"/run/user/{os.geteuid()}"
    return str(Path(runtime) / f"fnsync-{key}.sock")


def _connect(path=None, timeout=2.0):
    sock_path = path or socket_path()
    connection = socket.socket(socket.AF_UNIX)
    connection.settimeout(timeout)
    connection.connect(sock_path)
    credentials = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
    if struct.unpack("3i", credentials)[1] != os.geteuid():
        connection.close()
        raise OSError("Unexpected FNSync socket owner")
    return connection


def request(method, sock_path=None, **fields):
    with _connect(sock_path, timeout=2.0) as connection:
        connection.sendall(json.dumps(dict(v=1, method=method, **fields)).encode() + b"\n")
        with connection.makefile("rb") as incoming:
            line = incoming.readline(1024 * 1024)
        if not line.endswith(b"\n"):
            raise OSError("Incomplete FNSync response")
        response = json.loads(line)
        if response.get("v") != 1 or not response.get("ok"):
            raise OSError(response.get("error", "Unsupported FNSync response"))
        return response


def watch(on_event, stop_event, sock_path=None, timeout=30.0):
    """Subscribe to daemon revision change events until stop_event or disconnect."""
    with _connect(sock_path, timeout=timeout) as connection:
        connection.sendall(json.dumps({"v": 1, "method": "subscribe"}).encode() + b"\n")
        # SocketIO's makefile buffer becomes unusable after a read timeout.
        # Keep partial JSON lines ourselves, and check shutdown even when idle.
        connection.settimeout(min(timeout, 0.2))
        pending = bytearray()
        acknowledged = False
        while not stop_event.is_set():
            try:
                chunk = connection.recv(8192)
            except socket.timeout:
                continue
            if not chunk:
                if not acknowledged:
                    raise OSError("Incomplete FNSync subscribe ack")
                break
            pending.extend(chunk)
            while b"\n" in pending:
                end = pending.index(b"\n") + 1
                if end > 64 * 1024:
                    raise OSError("FNSync subscribe message too long")
                line = bytes(pending[:end])
                del pending[:end]
                if not acknowledged:
                    ack = json.loads(line)
                    if ack.get("v") != 1 or not ack.get("ok"):
                        raise OSError(ack.get("error", "FNSync subscribe rejected"))
                    acknowledged = True
                    continue
                try:
                    msg = json.loads(line)
                except ValueError:
                    continue
                on_event(msg)
            if len(pending) >= 64 * 1024:
                raise OSError("FNSync subscribe message too long")


LABELS = {
    "delete": ("删除并同步到 NAS", "Delete and Sync to NAS", "削除して NAS に同期"),
    "delete_tip": ("先确认，再删除选中项及目录树", "Confirm deletion of selected files and trees", "選択ファイルとツリーの削除を確認"),
    "delete_warning": ("未下载项无本地回收副本；删除同步到 NAS；目录恢复仅包含本地保存的子集", "Undownloaded items have no local trash copy; deletion syncs to NAS; directory recovery contains only the locally saved subset", "未ダウンロード項目のローカル復元用コピーはありません。削除は NAS に同期されます。フォルダーの復元はローカル保存済みの部分のみです"),
    "delete_done": ("本地删除已登记 {} 项，等待同步到 NAS；跳过 {}，失败 {}", "{} local deletions registered, pending sync to NAS; {} skipped, {} failed", "ローカル削除 {} 件を登録、NAS への同期待ち。スキップ {}、失敗 {}"),
    "delete_counts": ("未下载 {}，本地文件 {}，受阻 {}，目录 {}", "{} undownloaded, {} local files, {} blocked, {} directories", "未ダウンロード {}、ローカルファイル {}、不可 {}、フォルダー {}"),
    "brand": ("飞牛同步", "FNSync", "FNSync"),
    "brand_tip": (
        "管理飞牛同步按需云文件与本地缓存",
        "Manage FNSync on-demand cloud files and local cache",
        "FNSync オンデマンドファイルとローカルキャッシュを管理",
    ),
    "hydrate": ("下载到本机", "Download to This Device", "このデバイスにダウンロード"),
    "hydrate_tip": (
        "立即下载选中文件的完整内容到本地缓存",
        "Download full content of selected cloud placeholders now",
        "選択したクラウドファイルをローカルキャッシュにダウンロード",
    ),
    "pin": ("始终保留在本机", "Always Keep on This Device", "常にこのデバイスに保持"),
    "pin_tip": (
        "下载并固定本地副本，不会被自动回收空间",
        "Download and pin locally so cache cleanup will not evict it",
        "ダウンロードして固定し、自動容量解放の対象外にする",
    ),
    "unpin": ("取消固定（允许自动释放）", "Unpin (Allow Auto-Free)", "固定を解除（自動解放を許可）"),
    "unpin_tip": (
        "取消固定，允许空间不足或闲置时自动释放本地缓存",
        "Allow automatic eviction when cache space is needed",
        "固定を解除し、必要に応じて自動解放できるようにする",
    ),
    "evict": ("释放本地空间", "Free Up Local Space", "ローカル容量を解放"),
    "evict_tip": (
        "移除本地缓存内容，仅保留云端按需占位符",
        "Remove local cached content and keep a cloud placeholder",
        "ローカルデータを削除してクラウドプレースホルダーのみ残す",
    ),
    "open_app": ("打开飞牛同步", "Open FNSync", "FNSync を開く"),
    "open_app_tip": (
        "切换到飞牛同步主界面查看任务与日志",
        "Bring up the FNSync desktop window",
        "FNSync デスクトップウィンドウを表示",
    ),
    "state_online": ("仅云端", "Cloud Only", "クラウドのみ"),
    "state_cached": ("已缓存本地", "Cached Locally", "ローカルキャッシュ"),
    "state_pinned": ("已固定本地", "Pinned Locally", "ローカル固定"),
    "state_transferring": ("正在传输", "Syncing", "同期中"),
    "state_loading": ("正在加载", "Loading", "読み込み中"),
    "phase_preparing": ("准备传输", "Preparing", "準備中"),
    "phase_downloading": ("正在下载", "Downloading", "ダウンロード中"),
    "phase_uploading": ("正在上传", "Uploading", "アップロード中"),
    "phase_verifying": ("正在校验", "Verifying", "検証中"),
    "phase_saving": ("正在保存", "Saving", "保存中"),
    "state_dirty": ("待上传", "Pending Upload", "アップロード待ち"),
    "state_waiting": ("等待同步", "Queued", "同期待ち"),
    "state_conflict": ("同步冲突", "Conflict", "競合"),
    "status_prefix": ("状态：{}", "Status: {}", "状態：{}"),
    "selected_count": ("{}（已选 {} 项）", "{} ({} selected)", "{}（{} 件選択）"),
    "selected_summary": ("已选 {} 项：{}", "{} items: {}", "{} 件選択：{}"),
    "col_status": ("飞牛同步状态", "FNSync Status", "FNSync 状態"),
    "col_status_desc": (
        "飞牛同步按需文件的本地/云端同步状态",
        "Synchronization status for FNSync managed files",
        "FNSync 管理対象ファイルの同期状態",
    ),
    "prop_status": ("同步状态", "Sync Status", "同期状態"),
    "prop_progress": ("传输进度", "Transfer Progress", "転送進捗"),
    "prop_policy": ("存储策略", "Storage Policy", "保存ポリシー"),
    "prop_policy_pinned": ("始终保留在本机", "Always keep on this device", "常にこのデバイスに保持"),
    "prop_policy_auto": ("按需自动管理", "On-demand (auto-reclaimable)", "オンデマンド自動管理"),
    "prop_size": ("云端大小", "File Size", "ファイルサイズ"),
    "prop_root": ("同步根目录", "Sync Root", "同期ルート"),
    "prop_rel": ("相对路径", "Relative Path", "相対パス"),
    "prop_kind": ("项目类型", "Item Type", "種類"),
    "prop_kind_dir": ("同步文件夹", "Synced Folder", "同期フォルダー"),
    "prop_kind_file": ("云同步文件", "Synced File", "同期ファイル"),
    "summary": ("成功 {}，跳过 {}，失败 {}", "{} succeeded, {} skipped, {} failed", "成功 {}、スキップ {}、失敗 {}"),
    "batch_done": ("操作已完成（共 {} 项）", "Completed ({} items)", "操作が完了しました（全 {} 件）"),
    "offline": ("客户端连接已断开", "FNSync disconnected", "クライアントとの接続が切れました"),
    "failed_title": ("飞牛同步操作失败", "FNSync action failed", "FNSync 操作に失敗しました"),
}
EMBLEMS = {"online", "cached", "pinned", "waiting", "transferring", "dirty", "conflict", "loading"}
# States whose files are asked for their state more often than the revision poll.
ACTIVE_STATES = ("transferring", "loading")
ACTIVE_PHASES = ("preparing", "downloading", "uploading", "verifying", "saving")
# Rings are installed every two percent, and for the loading frames.
PROGRESS_STEP = 2
ACTION_ICONS = {
    "hydrate": "fnsync-cached",
    "pin": "fnsync-pinned",
    "unpin": "fnsync-online",
    "evict": "fnsync-online",
}
DISCONNECT_GRACE_SECS = 10.0
PARTIAL_MISS_GRACE_SECS = 3.0
BATCH_NOTIFY_THRESHOLD = 5
ACTIVITY_REFRESH_MS = 300


def _lang_index(language=None):
    if language is None:
        if GLib is not None:
            names = GLib.get_language_names()
            language = names[0] if names else "en"
        else:
            language = os.environ.get("LC_ALL") or os.environ.get("LANG") or "en"
    if language.startswith("zh"):
        return 0
    if language.startswith("ja"):
        return 2
    return 1


def label(key, language=None):
    return LABELS[key][_lang_index(language)]


def state_label(state, language=None):
    if not state:
        return ""
    key = "state_" + state
    return label(key, language) if key in LABELS else str(state)


def emblem_name(entry):
    """The emblem for an entry: a ring at the share that arrived, or the state icon.

    This provider does not animate, so a loading file shows the ring at its
    first frame and a download moves in steps as its state is asked for again.
    """
    state = _display_key(entry)
    phase = _active_phase(entry)
    progress = _download_percent(entry)
    if (phase and (phase not in ("downloading", "uploading") or progress is None)) or (not phase and state == "loading"):
        return "fnsync-loading-0"
    if progress is not None:
        return "fnsync-progress-{}".format(progress // PROGRESS_STEP * PROGRESS_STEP)
    return "fnsync-" + state if state in EMBLEMS else "fnsync"


def format_bytes(size):
    try:
        n = int(size)
    except (TypeError, ValueError):
        return ""
    if n < 0:
        return ""
    units = ("B", "KB", "MB", "GB", "TB")
    val = float(n)
    idx = 0
    while val >= 1024.0 and idx < len(units) - 1:
        val /= 1024.0
        idx += 1
    if idx == 0:
        return f"{n} B"
    return f"{val:.1f} {units[idx]}"


def _banners_enabled():
    gsettings = shutil.which("gsettings")
    if not gsettings:
        return True
    try:
        out = subprocess.check_output(
            [gsettings, "get", "org.gnome.desktop.notifications", "show-banners"],
            stderr=subprocess.DEVNULL,
            timeout=1.0,
            text=True,
        ).strip()
        return out != "false"
    except (OSError, subprocess.SubprocessError):
        return True


def notify(body, is_error=False):
    title = label("failed_title") if is_error else label("brand")
    if is_error and not _banners_enabled():
        zenity = shutil.which("zenity")
        if zenity:
            try:
                subprocess.Popen(
                    [zenity, "--error", "--no-wrap", f"--title={title}", f"--text={body}"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                return
            except OSError:
                pass
    if Gio is not None:
        application = Gio.Application.get_default()
        if application:
            message = Gio.Notification.new(title)
            message.set_body(body)
            icon_name = "fnsync-conflict" if is_error else "fnsync"
            message.set_icon(Gio.ThemedIcon.new(icon_name))
            if is_error and hasattr(Gio, "NotificationPriority"):
                message.set_priority(Gio.NotificationPriority.HIGH)
            application.send_notification(None, message)
            return
    notify_send = shutil.which("notify-send")
    if notify_send:
        try:
            cmd = [
                notify_send,
                "-a",
                label("brand"),
                "-i",
                "fnsync-conflict" if is_error else "fnsync",
            ]
            if is_error:
                cmd.extend(["-u", "critical"])
            cmd.extend([title, body])
            subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except OSError:
            pass


def _unique(entries):
    seen = set()
    out = []
    for entry in entries:
        path = entry.get("path")
        if not path or path in seen:
            continue
        seen.add(path)
        out.append(entry)
    return out


def _spec(key, text, action, targets, language=None):
    return {
        "key": key,
        "label": text,
        "tip": label(f"{action}_tip", language),
        "icon": ACTION_ICONS.get(action, "fnsync"),
        "action": action,
        "targets": list(targets),
    }


def menu_specs(entries, language=None):
    """Choose applicable actions per selected item, including mixed selections."""
    entries = [e for e in _unique(entries) if e.get("state") is not None]
    dirs = [e["path"] for e in entries if e["directory"]]
    files = [e for e in entries if not e["directory"]]

    download = [e["path"] for e in files if e["state"] in ("online", "waiting", "loading")]
    free = [e["path"] for e in files if e["state"] == "cached" and not e.get("pinned")]
    pin = [e["path"] for e in files if not e.get("pinned")]
    unpin = [e["path"] for e in files if e.get("pinned")]
    specs = [
        _spec(action, label(action, language), action, targets + dirs, language=language)
        for action, targets in (("hydrate", download), ("evict", free), ("pin", pin), ("unpin", unpin))
        if targets or dirs
    ]
    delete = [e["path"] for e in entries if e.get("delete_allowed") is True and e.get("rel_path")]
    if delete:
        specs.append(_spec("delete", label("delete", language), "delete", delete, language))
    return specs


def confirm_delete(preview):
    zenity = shutil.which("zenity")
    if not zenity:
        return False
    body = label("delete_counts").format(*(preview[k] for k in ("placeholders", "local_files", "blocked", "dirs")))
    body += "\n\n" + label("delete_warning")
    try:
        return subprocess.run([zenity, "--question", "--no-markup", "--no-wrap",
                               "--default-cancel", "--title=" + label("delete"),
                               "--text=" + body], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
    except OSError:
        return False


def send_delete(uris):
    # One preview and one confirmation for the complete selection, before any apply.
    preview = request("delete_preview", uris=uris)
    if not confirm_delete(preview):
        return [], True
    return [request("apply", action="delete", uris=uris)["id"]], True


def menu_summary(entries, language=None):
    """Build top-level menu title, status header line, and emblem icon name."""
    entries = [e for e in _unique(entries) if e.get("state") is not None]
    brand = label("brand", language)
    if not entries:
        return brand, "", "fnsync"
    if len(entries) == 1:
        entry = entries[0]
        st_text = status_text(entry, language)
        icon = emblem_name(entry)
        if entry.get("directory"):
            return brand, label("status_prefix", language).format(st_text), icon
        return f"{brand} · {st_text}", label("status_prefix", language).format(st_text), icon

    counts = {}
    for entry in entries:
        st = entry.get("state")
        counts[st] = counts.get(st, 0) + 1
    parts = [f"{state_label(st, language)} {cnt}" for st, cnt in counts.items()]
    summary = label("selected_summary", language).format(len(entries), " / ".join(parts))
    top = label("selected_count", language).format(brand, len(entries))
    only_state = next(iter(counts)) if len(counts) == 1 else None
    icon = emblem_name({"state": only_state}) if only_state in EMBLEMS else "fnsync"
    return top, summary, icon


def properties_rows(entry, language=None):
    """Return ordered (name, value) pairs for Nautilus PropertiesModelProvider."""
    if not entry or not entry.get("state"):
        return []
    is_dir = bool(entry.get("directory"))
    rows = [
        (label("prop_status", language), status_text(entry, language)),
        (
            label("prop_kind", language),
            label("prop_kind_dir" if is_dir else "prop_kind_file", language),
        ),
        (
            label("prop_policy", language),
            label("prop_policy_pinned" if entry.get("pinned") else "prop_policy_auto", language),
        ),
    ]
    progress = _download_percent(entry)
    if progress is not None:
        rows.insert(1, (label("prop_progress", language), f"{progress}%"))
    if not is_dir and entry.get("size") is not None:
        formatted = format_bytes(entry.get("size"))
        if formatted:
            rows.append((label("prop_size", language), formatted))
    if entry.get("root"):
        rows.append((label("prop_root", language), str(entry["root"])))
    if entry.get("rel_path"):
        rows.append((label("prop_rel", language), str(entry["rel_path"])))
    return rows


def _display_key(state):
    return state.get("state") if state else None


def _active_phase(entry):
    phase = (entry or {}).get("phase")
    return phase if phase in ACTIVE_PHASES else None


def _download_percent(entry):
    phase = _active_phase(entry)
    if phase in ("downloading", "uploading") or (not phase and _display_key(entry) == "transferring"):
        progress = (entry or {}).get("progress")
        if isinstance(progress, int) and not isinstance(progress, bool):
            return min(max(progress, 0), 100)
    return None


def status_text(entry, language=None):
    phase = _active_phase(entry)
    text = label("phase_" + phase, language) if phase else state_label(_display_key(entry), language)
    progress = _download_percent(entry)
    return f"{text} {progress}%" if progress is not None else text


def _display_signature(entry):
    if not entry:
        return None
    return (_display_key(entry), _active_phase(entry), _download_percent(entry),
            bool(entry.get("directory")), bool(entry.get("pinned")), entry.get("size"),
            entry.get("root"), entry.get("rel_path"), entry.get("delete_allowed"))


def _is_active(entry):
    return _active_phase(entry) is not None or _display_key(entry) in ACTIVE_STATES


def has_active_state(states):
    return any(_is_active(entry) for entry in states.values())


def queue_active(tracker, files, pending):
    """Ask again for every tracked file whose state is active.

    A ring only moves while the client is asked again. A file whose window is
    gone is forgotten instead. Returns whether anything is left to ask for,
    which is what keeps the refresh timer alive.
    """
    active = False
    for uri, entry in list(tracker.states.items()):
        if not _is_active(entry):
            continue
        reference = files.get(uri)
        file = reference() if reference else None
        if file is None:
            files.pop(uri, None)
            tracker.drop(uri)
            continue
        pending[uri] = file
        active = True
    return active


class StateTracker:
    """Keeps managed file states with grace windows to avoid emblem flicker on reconnect."""

    def __init__(self, disconnect_grace=DISCONNECT_GRACE_SECS, miss_grace=PARTIAL_MISS_GRACE_SECS):
        self.states = {}
        self.missed_since = {}
        self.disconnected_since = None
        self.disconnect_grace = disconnect_grace
        self.miss_grace = miss_grace

    def merge(self, items, now):
        """Apply status batch items; return list of URIs whose displayed state changed."""
        self.disconnected_since = None
        changed = []
        for item in items:
            uri = item["uri"]
            state = item if item.get("state") else None
            if state is not None:
                self.missed_since.pop(uri, None)
                prev = self.states.get(uri)
                self.states[uri] = state
                if _display_signature(prev) != _display_signature(state):
                    changed.append(uri)
            elif uri in self.states:
                first_miss = self.missed_since.setdefault(uri, now)
                if now - first_miss >= self.miss_grace:
                    self.states.pop(uri, None)
                    self.missed_since.pop(uri, None)
                    changed.append(uri)
        return changed

    def mark_disconnected(self, now):
        """Keep previous states briefly during daemon restart; clear after grace expires."""
        if not self.states:
            return []
        if self.disconnected_since is None:
            self.disconnected_since = now
            return []
        if now - self.disconnected_since < self.disconnect_grace:
            return []
        cleared = list(self.states.keys())
        self.states.clear()
        self.missed_since.clear()
        return cleared

    def drop(self, uri):
        self.states.pop(uri, None)
        self.missed_since.pop(uri, None)


_SHOULD_REGISTER = _HAS_NAUTILUS and not (
    _NAUTILUS_API in ("4.1", "4.0") and has_native_extension()
)

if _SHOULD_REGISTER:
    _BASES = [GObject.GObject, Nautilus.InfoProvider, Nautilus.MenuProvider]
    if hasattr(Nautilus, "ColumnProvider"):
        _BASES.append(Nautilus.ColumnProvider)
    if hasattr(Nautilus, "PropertiesModelProvider"):
        _BASES.append(Nautilus.PropertiesModelProvider)

    class FNSync(*_BASES):
        def __init__(self):
            super().__init__()
            self.files = {}  # URI -> GObject weak reference; never hold a directory open
            self.tracker = StateTracker()
            self.pending = {}
            self.operations = set()
            self.revision = None
            self.busy = False
            self.flush_id = 0
            self.activity_id = 0
            self.stop_event = threading.Event()
            self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="fnsync-nautilus")
            self._start_subscriber()
            GLib.timeout_add_seconds(2, self.poll)

        def _start_subscriber(self):
            def loop():
                while not self.stop_event.is_set():
                    try:
                        watch(lambda msg: GLib.idle_add(self._on_push, msg), self.stop_event)
                    except (OSError, ValueError):
                        pass
                    self.stop_event.wait(2.0)

            threading.Thread(target=loop, name="fnsync-nautilus-sub", daemon=True).start()

        def _on_push(self, msg):
            rev = msg.get("revision")
            if rev and rev != self.revision:
                self.revision = rev
                self._queue_all_tracked()
            return False

        def _queue_all_tracked(self):
            for uri, reference in list(self.files.items()):
                file = reference()
                if file is None:
                    del self.files[uri]
                    self.tracker.drop(uri)
                else:
                    self.pending[uri] = file
            self.schedule()

        def submit(self, work, complete):
            future = self.worker.submit(work)

            def deliver(finished):
                try:
                    result = finished.result()
                except (OSError, ValueError, KeyError):
                    result = None
                GLib.idle_add(complete, result)

            future.add_done_callback(deliver)

        def track(self, file):
            uri = file.get_uri()
            if not uri or not uri.startswith("file://"):
                return None
            new = uri not in self.files or self.files[uri]() is None
            self.files[uri] = file.weak_ref()
            if new:
                self.pending[uri] = file
                self.schedule()
            return uri

        def get_columns(self):
            return [
                Nautilus.Column(
                    name="FNSync::status",
                    attribute="fnsync_status",
                    label=label("col_status"),
                    description=label("col_status_desc"),
                )
            ]

        def update_file_info(self, file):
            uri = self.track(file)
            entry = self.tracker.states.get(uri)
            state = _display_key(entry)
            if state in EMBLEMS:
                file.add_emblem(emblem_name(entry))
            file.add_string_attribute("fnsync_status", status_text(entry))
            return Nautilus.OperationResult.COMPLETE

        def get_models(self, files):
            if not files or len(files) != 1:
                return []
            uri = self.track(files[0])
            entry = self.tracker.states.get(uri)
            if entry is None and uri:
                try:
                    resp = request("status", uris=[uri])
                    items = resp.get("items") or []
                    if items and items[0].get("state"):
                        entry = items[0]
                except (OSError, ValueError):
                    entry = None
            rows = properties_rows(entry)
            if not rows:
                return []
            store = Gio.ListStore.new(Nautilus.PropertiesItem)
            for name, value in rows:
                store.append(Nautilus.PropertiesItem(name=name, value=value))
            return [Nautilus.PropertiesModel(title=label("brand"), model=store)]

        def schedule(self):
            if self.pending and not self.flush_id and not self.busy:
                self.flush_id = GLib.timeout_add(35, self.flush)

        def _ensure_activity(self):
            # A ring only moves while the client is asked again, which the
            # revision poll does too rarely for a download.
            if not self.activity_id and has_active_state(self.tracker.states):
                self.activity_id = GLib.timeout_add(ACTIVITY_REFRESH_MS, self.activity)

        def activity(self):
            self.activity_id = 0
            active = queue_active(self.tracker, self.files, self.pending)
            self.schedule()
            if active:
                self.activity_id = GLib.timeout_add(ACTIVITY_REFRESH_MS, self.activity)
            return False

        def flush(self):
            self.flush_id = 0
            if self.busy or not self.pending:
                return False
            self.busy = True
            # Keep wrappers alive until Nautilus receives its invalidation.
            files = {uri: self.pending.pop(uri) for uri in list(self.pending)[:128]}

            def complete(response):
                self.busy = False
                now = time.monotonic()
                if response is None:
                    self.disconnected(now)
                else:
                    changed = self.tracker.merge(response["items"], now)
                    for uri in changed:
                        if uri in files:
                            files[uri].invalidate_extension_info()
                    if changed:
                        self.emit("items-updated")
                    self._ensure_activity()
                self.schedule()
                return False

            self.submit(lambda: request("status", uris=list(files)), complete)
            return False

        def disconnected(self, now=None):
            if now is None:
                now = time.monotonic()
            self.revision = None
            self.pending.clear()
            cleared = self.tracker.mark_disconnected(now)
            for uri in cleared:
                file = self.files.get(uri, lambda: None)()
                if file:
                    file.invalidate_extension_info()
            if cleared:
                self.emit("items-updated")

        def poll(self):
            if self.busy:
                return True
            for uri in list(self.files):
                if self.files[uri]() is None:
                    del self.files[uri]
                    self.tracker.drop(uri)
            if not self.files and not self.operations:
                return True
            self.busy = True
            operations = list(self.operations)

            def read():
                revision = request("changes")["revision"]
                results = {}
                for op in operations:
                    try:
                        results[op] = request("operation", id=op)
                    except OSError as error:
                        if str(error) != "unknown operation":
                            raise
                        results[op] = None
                return revision, results

            def complete(result):
                self.busy = False
                if result is None:
                    self.disconnected()
                else:
                    revision, results = result
                    if self.revision != revision:
                        self.revision = revision
                        self._queue_all_tracked()
                    for op, status in results.items():
                        if status is None or status["done"]:
                            self.operations.discard(op)
                            if status is None:
                                notify(label("offline"), is_error=True)
                                continue
                            if status.get("action") == "delete":
                                notify(label("delete_done").format(status["succeeded"], status["skipped"], status["failed"]), is_error=status["failed"] > 0)
                            elif status["failed"] > 0:
                                summary = label("summary").format(
                                    status["succeeded"], status["skipped"], status["failed"]
                                )
                                reason = next((r["reason"] for r in status["items"] if r.get("reason")), "")
                                notify(summary + ("\n" + reason if reason else ""), is_error=True)
                            elif status["succeeded"] >= BATCH_NOTIFY_THRESHOLD:
                                notify(label("batch_done").format(status["succeeded"]), is_error=False)
                self.schedule()
                return False

            self.submit(read, complete)
            return True

        def apply(self, item, action, uris):
            def send():
                if action == "delete":
                    try:
                        return send_delete(uris)
                    except (OSError, ValueError):
                        return [], False
                ids = []
                for start in range(0, len(uris), 256):
                    try:
                        result = request("apply", action=action, uris=uris[start : start + 256])
                    except (OSError, ValueError):
                        return ids, False
                    ids.append(result["id"])
                return ids, True

            def complete(result):
                ids, connected = result or ([], False)
                self.operations.update(ids)
                if not connected:
                    self.disconnected()
                    notify(label("offline"), is_error=True)
                return False

            self.submit(send, complete)

        def open_app(self, item):
            def send():
                try:
                    request("activate")
                    return True
                except (OSError, ValueError):
                    return False

            def complete(ok):
                if not ok:
                    notify(label("offline"), is_error=True)
                return False

            self.submit(send, complete)

        def _build_submenu(self, entries):
            specs = menu_specs(entries)
            if not specs:
                return []
            top_label, summary_line, status_icon = menu_summary(entries)
            root = Nautilus.MenuItem(
                name="FNSync::Root",
                label=top_label,
                tip=label("brand_tip"),
                icon="fnsync",
            )
            submenu = Nautilus.Menu()
            if summary_line:
                header = Nautilus.MenuItem(
                    name="FNSync::StatusHeader",
                    label=summary_line,
                    tip=summary_line,
                    icon=status_icon,
                    sensitive=False,
                )
                submenu.append_item(header)
            for spec in specs:
                item = Nautilus.MenuItem(
                    name="FNSync::" + spec["key"],
                    label=spec["label"],
                    tip=spec["tip"],
                    icon=spec["icon"],
                )
                item.connect("activate", self.apply, spec["action"], spec["targets"])
                submenu.append_item(item)
            open_item = Nautilus.MenuItem(
                name="FNSync::OpenApp",
                label=label("open_app"),
                tip=label("open_app_tip"),
                icon="fnsync",
            )
            open_item.connect("activate", self.open_app)
            submenu.append_item(open_item)
            root.set_submenu(submenu)
            return [root]

        def get_file_items(self, *args):
            # Nautilus 4.x passes (files,); Nautilus 3.0 passes (window, files).
            files = args[-1]
            uris = [self.track(file) for file in files]
            if not uris or any(uri not in self.tracker.states for uri in uris):
                return []
            entries = [dict(self.tracker.states[uri], path=uri) for uri in uris]
            return self._build_submenu(entries)

        def get_background_items(self, *args):
            folder = args[-1]
            return self.get_file_items([folder])
