"""Unit tests for the FNSync Nautilus extension pure logic and Unix IPC client."""
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fnsync


class DeleteTests(unittest.TestCase):
    def test_delete_requires_explicit_capability_and_non_root(self):
        base = {"path": "file:///sync/a", "state": "online", "directory": False, "rel_path": "a"}
        self.assertNotIn("delete", [s["action"] for s in fnsync.menu_specs([base])])
        self.assertIn("delete", [s["action"] for s in fnsync.menu_specs([dict(base, delete_allowed=True)])])
        self.assertNotIn("delete", [s["action"] for s in fnsync.menu_specs([dict(base, delete_allowed=True, rel_path="")])])

    def test_delete_cancel_never_applies(self):
        from unittest.mock import patch
        with patch.object(fnsync, "request", return_value={"placeholders": 1, "local_files": 0, "blocked": 0, "dirs": 0}) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=False):
                self.assertEqual(fnsync.send_delete(["file:///sync/a"]), ([], True))
        self.assertEqual(ipc.call_args_list[0].args, ("delete_preview",))
        self.assertEqual(ipc.call_count, 1)

    def test_confirmed_selection_applies_once_after_preview(self):
        from unittest.mock import patch, call
        with patch.object(fnsync, "request", side_effect=[{"placeholders": 1}, {"id": 9}]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True):
                self.assertEqual(fnsync.send_delete(["file:///sync/tree", "file:///sync/tree/a"]), ([9], True))
        self.assertEqual(ipc.call_args_list, [
            call("delete_preview", uris=["file:///sync/tree", "file:///sync/tree/a"]),
            call("apply", action="delete", uris=["file:///sync/tree", "file:///sync/tree/a"])])

    def test_no_confirmation_tool_never_deletes(self):
        from unittest.mock import patch
        with patch.object(fnsync.shutil, "which", return_value=None):
            self.assertFalse(fnsync.confirm_delete({"placeholders": 1, "local_files": 0, "blocked": 0, "dirs": 0}))


class MenuSpecsTests(unittest.TestCase):
    def test_online_file_offers_hydrate_and_pin_with_icons_and_tips(self):
        specs = fnsync.menu_specs(
            [{"path": "file:///sync/a.bin", "state": "online", "directory": False, "pinned": False}],
            language="zh_CN",
        )
        self.assertEqual([s["action"] for s in specs], ["hydrate", "pin"])
        self.assertEqual(specs[0]["icon"], "fnsync-cached")
        self.assertEqual(specs[1]["icon"], "fnsync-pinned")
        self.assertTrue(all(s["tip"] for s in specs))

    def test_cached_unpinned_file_offers_evict_and_pin(self):
        specs = fnsync.menu_specs([
            {"path": "file:///sync/a.bin", "state": "cached", "directory": False, "pinned": False}
        ])
        self.assertEqual([s["action"] for s in specs], ["evict", "pin"])

    def test_pinned_file_offers_only_unpin(self):
        specs = fnsync.menu_specs([
            {"path": "file:///sync/a.bin", "state": "pinned", "directory": False, "pinned": True}
        ])
        self.assertEqual([s["action"] for s in specs], ["unpin"])

    def test_directory_offers_all_four_actions(self):
        specs = fnsync.menu_specs([
            {"path": "file:///sync/dir", "state": "online", "directory": True, "pinned": False}
        ])
        self.assertEqual([s["action"] for s in specs], ["hydrate", "evict", "pin", "unpin"])
        for spec in specs:
            self.assertEqual(spec["targets"], ["file:///sync/dir"])

    def test_mixed_selection_deduplicates_and_filters_unmanaged(self):
        specs = fnsync.menu_specs([
            {"path": "file:///sync/a.bin", "state": "online", "directory": False, "pinned": False},
            {"path": "file:///sync/a.bin", "state": "online", "directory": False, "pinned": False},
            {"path": "file:///sync/b.bin", "state": "cached", "directory": False, "pinned": False},
            {"path": "file:///other/c.bin", "state": None, "directory": False, "pinned": False},
        ])
        by_action = {s["action"]: s["targets"] for s in specs}
        self.assertEqual(by_action["hydrate"], ["file:///sync/a.bin"])
        self.assertEqual(by_action["evict"], ["file:///sync/b.bin"])
        self.assertEqual(by_action["pin"], ["file:///sync/a.bin", "file:///sync/b.bin"])
        self.assertNotIn("unpin", by_action)

    def test_menu_summary_and_properties_rows(self):
        top, summary, icon = fnsync.menu_summary(
            [{"path": "file:///sync/a.bin", "state": "online", "directory": False, "pinned": False}],
            language="zh_CN",
        )
        self.assertIn("飞牛同步", top)
        self.assertIn("仅云端", top)
        self.assertIn("仅云端", summary)
        self.assertEqual(icon, "fnsync-online")

        top_multi, summary_multi, icon_multi = fnsync.menu_summary(
            [
                {"path": "file:///sync/a.bin", "state": "online", "directory": False, "pinned": False},
                {"path": "file:///sync/b.bin", "state": "cached", "directory": False, "pinned": False},
            ],
            language="en_US",
        )
        self.assertIn("2 selected", top_multi)
        self.assertIn("Cloud Only 1", summary_multi)
        self.assertEqual(icon_multi, "fnsync")

        rows = fnsync.properties_rows(
            {
                "state": "pinned",
                "directory": False,
                "pinned": True,
                "size": 2048,
                "root": "/home/me/NAS",
                "rel_path": "docs/plan.pdf",
            },
            language="zh_CN",
        )
        row_map = dict(rows)
        self.assertEqual(row_map["同步状态"], "已固定本地")
        self.assertEqual(row_map["存储策略"], "始终保留在本机")
        self.assertEqual(row_map["云端大小"], "2.0 KB")
        self.assertEqual(row_map["同步根目录"], "/home/me/NAS")
        self.assertEqual(row_map["相对路径"], "docs/plan.pdf")

    def test_emblems_follow_progress_and_loading(self):
        emblem = fnsync.emblem_name
        self.assertEqual(emblem({"state": "transferring"}), "fnsync-transferring")
        self.assertEqual(emblem({"state": "transferring", "progress": None}), "fnsync-transferring")
        self.assertEqual(emblem({"state": "transferring", "progress": "57"}), "fnsync-transferring")
        # Text keeps the exact share while the ring rounds down to two percent.
        self.assertEqual(emblem({"state": "transferring", "progress": 57}), "fnsync-progress-56")
        self.assertEqual(emblem({"state": "transferring", "progress": 100}), "fnsync-progress-100")

        self.assertEqual(emblem({"state": "loading"}), "fnsync-loading-0")
        self.assertEqual(emblem({"state": "cached"}), "fnsync-cached")
        self.assertEqual(emblem({"state": "unknown"}), "fnsync")
        self.assertEqual(emblem(None), "fnsync")
        self.assertEqual(fnsync.label("state_loading", language="zh_CN"), "正在加载")
        actions = fnsync.menu_specs([{"path": "file:///a", "state": "loading", "directory": False, "pinned": False}])
        self.assertIn("hydrate", [item["action"] for item in actions])

        top, summary, icon = fnsync.menu_summary(
            [{"path": "file:///sync/a.bin", "state": "transferring", "progress": 57, "directory": False, "pinned": False}],
            language="en_US",
        )
        self.assertEqual(top, "FNSync · Syncing 57%")
        self.assertEqual(summary, "Status: Syncing 57%")
        self.assertEqual(icon, "fnsync-progress-56")

        rows = dict(
            fnsync.properties_rows(
                {"state": "transferring", "progress": 57, "directory": True, "pinned": False},
                language="zh_CN",
            )
        )
        self.assertEqual(rows["同步状态"], "正在传输 57%")
        self.assertEqual(rows["传输进度"], "57%")
        # Without a known share there is no share to show.
        rows = dict(fnsync.properties_rows({"state": "loading", "directory": True}, language="en_US"))
        self.assertEqual(rows["Sync Status"], "Loading")
        self.assertNotIn("Transfer Progress", rows)
        # A summary icon goes through the same rule as a file's emblem.
        _, _, icon = fnsync.menu_summary(
            [
                {"path": "file:///sync/a.bin", "state": "loading", "directory": False},
                {"path": "file:///sync/b.bin", "state": "loading", "directory": False},
            ],
            language="en_US",
        )
        self.assertEqual(icon, "fnsync-loading-0")

    def test_upload_progress_uses_a_percentage_ring_and_localized_phase(self):
        entry = {"state": "transferring", "phase": "uploading", "progress": 57}
        self.assertEqual(fnsync.emblem_name(entry), "fnsync-progress-56")
        self.assertEqual(fnsync.status_text(entry, "en"), "Uploading 57%")
        self.assertEqual(fnsync.status_text(entry, "zh_CN"), "正在上传 57%")
        entry["progress"] = None
        self.assertEqual(fnsync.emblem_name(entry), "fnsync-loading-0")

    def test_download_phases_show_stage_without_claiming_cached_at_100_percent(self):
        for phase, text in (("preparing", "Preparing"), ("verifying", "Verifying"), ("saving", "Saving")):
            with self.subTest(phase=phase):
                entry = {"path": "file:///sync/a.bin", "state": "transferring", "phase": phase,
                         "progress": 100, "directory": False, "pinned": True}
                self.assertEqual(fnsync.emblem_name(entry), "fnsync-loading-0")
                self.assertEqual(fnsync.menu_summary([entry], "en_US"),
                                 (f"FNSync · {text}", f"Status: {text}", "fnsync-loading-0"))
                rows = dict(fnsync.properties_rows(entry, "en_US"))
                self.assertEqual(rows["Sync Status"], text)
                self.assertNotIn("Transfer Progress", rows)
        entry = {"path": "file:///sync/a.bin", "state": "transferring", "phase": "downloading",
                 "progress": 57, "directory": False}
        self.assertEqual(fnsync.menu_summary([entry], "en_US"),
                         ("FNSync · Downloading 57%", "Status: Downloading 57%", "fnsync-progress-56"))
        entry.update(state="loading", progress=None)
        self.assertEqual(fnsync.menu_summary([entry], "en_US"),
                         ("FNSync · Downloading", "Status: Downloading", "fnsync-loading-0"))
        for state, emblem in (("cached", "fnsync-cached"), ("pinned", "fnsync-pinned"), ("online", "fnsync-online")):
            self.assertEqual(fnsync.emblem_name({"state": state, "phase": None, "progress": 100}), emblem)

    def test_phase_labels_are_localized_and_unknown_phase_keeps_legacy_display(self):
        entry = {"path": "file:///sync/a.bin", "state": "transferring", "phase": "downloading", "progress": 57}
        self.assertEqual(fnsync.menu_summary([entry], "zh_CN")[1], "状态：正在下载 57%")
        self.assertEqual(fnsync.menu_summary([entry], "ja_JP")[1], "状態：ダウンロード中 57%")
        entry["phase"] = "future-phase"
        self.assertEqual(fnsync.menu_summary([entry], "en_US")[1], "Status: Syncing 57%")

    def test_every_emblem_this_provider_names_has_an_icon(self):
        emblems = Path(fnsync.__file__).resolve().parent / "emblems"
        names = {fnsync.emblem_name({"state": state}) for state in fnsync.EMBLEMS}
        names |= {fnsync.emblem_name({"state": "transferring", "progress": p}) for p in range(-5, 106)}
        names |= set(fnsync.ACTION_ICONS.values())
        missing = sorted(name for name in names if not (emblems / f"{name}.svg").is_file())
        self.assertEqual(missing, [])


class StateTrackerAntiFlickerTests(unittest.TestCase):
    def test_disconnect_grace_preserves_then_clears(self):
        tracker = fnsync.StateTracker(disconnect_grace=10.0, miss_grace=3.0)
        changed = tracker.merge(
            [{"uri": "file:///sync/a.txt", "state": "cached", "directory": False, "pinned": False}],
            now=100.0,
        )
        self.assertEqual(changed, ["file:///sync/a.txt"])
        # Within grace window: no emblems cleared.
        self.assertEqual(tracker.mark_disconnected(now=102.0), [])
        self.assertEqual(tracker.mark_disconnected(now=108.0), [])
        self.assertIn("file:///sync/a.txt", tracker.states)
        # Past grace window: cleared.
        self.assertEqual(tracker.mark_disconnected(now=113.0), ["file:///sync/a.txt"])
        self.assertEqual(tracker.states, {})

    def test_partial_missing_entry_waits_for_grace(self):
        tracker = fnsync.StateTracker(disconnect_grace=10.0, miss_grace=3.0)
        tracker.merge(
            [{"uri": "file:///sync/a.txt", "state": "online", "directory": False, "pinned": False}],
            now=10.0,
        )
        self.assertEqual(tracker.merge([{"uri": "file:///sync/a.txt", "state": None}], now=11.0), [])
        self.assertIn("file:///sync/a.txt", tracker.states)
        self.assertEqual(tracker.merge([{"uri": "file:///sync/a.txt", "state": None}], now=14.1), ["file:///sync/a.txt"])
        self.assertNotIn("file:///sync/a.txt", tracker.states)

    def test_reconnect_restores_state_without_stale_disconnect(self):
        tracker = fnsync.StateTracker(disconnect_grace=10.0, miss_grace=3.0)
        tracker.merge(
            [{"uri": "file:///sync/a.txt", "state": "cached", "directory": False, "pinned": False}],
            now=10.0,
        )
        self.assertEqual(tracker.mark_disconnected(now=12.0), [])
        changed = tracker.merge(
            [{"uri": "file:///sync/a.txt", "state": "online", "directory": False, "pinned": False}],
            now=15.0,
        )
        self.assertEqual(changed, ["file:///sync/a.txt"])
        self.assertIsNone(tracker.disconnected_since)

    def test_new_share_of_a_download_is_a_change(self):
        tracker = fnsync.StateTracker()
        item = {"uri": "file:///sync/a.txt", "state": "transferring", "progress": 40}
        self.assertEqual(tracker.merge([item], now=10.0), ["file:///sync/a.txt"])
        self.assertEqual(tracker.merge([item], now=10.5), [])
        self.assertEqual(tracker.merge([dict(item, progress=45)], now=11.0), ["file:///sync/a.txt"])

    def test_phase_changes_refresh_even_when_state_and_progress_do_not(self):
        tracker = fnsync.StateTracker()
        item = {"uri": "file:///sync/a.txt", "state": "transferring", "phase": "verifying", "progress": 100}
        self.assertEqual(tracker.merge([item], 10.0), ["file:///sync/a.txt"])
        self.assertEqual(tracker.merge([dict(item)], 10.1), [])
        self.assertEqual(tracker.merge([dict(item, progress=99)], 10.15), [])
        self.assertEqual(tracker.merge([dict(item, phase="saving")], 10.2), ["file:///sync/a.txt"])

    def test_metrics_that_are_not_displayed_do_not_invalidate_file_info(self):
        tracker = fnsync.StateTracker()
        item = {"uri": "file:///sync/a.txt", "state": "transferring", "phase": "downloading",
                "progress": 57, "received": 570, "total": 1000, "speed_bps": 200}
        tracker.merge([item], 10.0)
        self.assertEqual(tracker.merge([dict(item, received=579, speed_bps=210)], 10.1), [])
        self.assertEqual(tracker.states[item["uri"]]["received"], 579)
        self.assertEqual(tracker.merge([dict(item, size=1024)], 10.2), ["file:///sync/a.txt"])


class ActivityRefreshTests(unittest.TestCase):
    def test_indeterminate_phases_are_queried_even_with_online_state(self):
        for phase in ("preparing", "verifying", "saving"):
            tracker = fnsync.StateTracker()
            tracker.states["file:///sync/a.bin"] = {"state": "online", "phase": phase}
            file = object()
            pending = {}
            self.assertTrue(fnsync.has_active_state(tracker.states))
            self.assertTrue(fnsync.queue_active(tracker, {"file:///sync/a.bin": lambda: file}, pending))
            self.assertIs(pending["file:///sync/a.bin"], file)
            tracker.states["file:///sync/a.bin"] = {"state": "cached", "phase": None}
            self.assertFalse(fnsync.has_active_state(tracker.states))

    def test_only_active_files_are_asked_again_until_they_settle(self):
        tracker = fnsync.StateTracker()
        tracker.states["file:///sync/a.bin"] = {"state": "transferring", "progress": 20}
        tracker.states["file:///sync/b.bin"] = {"state": "loading"}
        tracker.states["file:///sync/c.bin"] = {"state": "cached"}
        downloading = object()
        files = {
            "file:///sync/a.bin": lambda: downloading,
            "file:///sync/b.bin": lambda: None,  # its window was closed
            "file:///sync/c.bin": lambda: object(),
        }
        pending = {}
        self.assertTrue(fnsync.has_active_state(tracker.states))
        self.assertTrue(fnsync.queue_active(tracker, files, pending))
        self.assertEqual(list(pending), ["file:///sync/a.bin"])
        self.assertIs(pending["file:///sync/a.bin"], downloading)
        self.assertNotIn("file:///sync/b.bin", tracker.states)
        self.assertNotIn("file:///sync/b.bin", files)
        self.assertIn("file:///sync/c.bin", tracker.states)

        tracker.states["file:///sync/a.bin"] = {"state": "cached", "progress": 100}
        self.assertFalse(fnsync.has_active_state(tracker.states))
        pending.clear()
        self.assertFalse(fnsync.queue_active(tracker, files, pending))
        self.assertEqual(pending, {})


class SubscribeClientTests(unittest.TestCase):
    def test_watch_receives_ack_and_pushed_revision_events(self):
        with tempfile.TemporaryDirectory(prefix="fnsync-sub-") as tmp:
            sock_path = os.path.join(tmp, "test.sock")
            server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            server.bind(sock_path)
            server.listen(1)

            def serve():
                conn, _ = server.accept()
                with conn:
                    req = json.loads(conn.makefile("rb").readline())
                    assert req == {"v": 1, "method": "subscribe"}
                    conn.sendall(b'{"v":1,"ok":true,"revision":"1:0"}\n')
                    conn.sendall(b'{"v":1,"event":"changes","revision":"1:1"}\n')

            thread = threading.Thread(target=serve, daemon=True)
            thread.start()

            events = []
            stop = threading.Event()
            fnsync.watch(events.append, stop, sock_path=sock_path, timeout=2.0)
            thread.join(timeout=2.0)
            server.close()

            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["revision"], "1:1")



class WatchRegressionTests(unittest.TestCase):
    def exercise_watch(self, fragments):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "watch.sock")
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(path)
                listener.listen()
                def serve():
                    connection, _ = listener.accept()
                    with connection:
                        connection.recv(4096)
                        connection.sendall(b'{"v":1,"ok":true,"revision":"idle"}\n')
                        for delay, fragment in fragments:
                            time.sleep(delay)
                            try:
                                connection.sendall(fragment)
                            except BrokenPipeError:
                                break
                server = threading.Thread(target=serve)
                server.start()
                events = []
                try:
                    fnsync.watch(events.append, threading.Event(), sock_path=path, timeout=0.03)
                except OSError as error:
                    self.fail(f"subscription could not resume after timeout: {error}")
                finally:
                    server.join(timeout=2)
                self.assertFalse(server.is_alive())
                return events

    def test_idle_timeout_keeps_subscription_usable(self):
        events = self.exercise_watch([(0.12, b'{"v":1,"event":"changes","revision":"new"}\n')])
        self.assertEqual([event["revision"] for event in events], ["new"])


    def test_one_packet_can_contain_multiple_events(self):
        events = self.exercise_watch([(0, b'{"v":1,"event":"changes","revision":"one"}\n'
                                           b'{"v":1,"event":"changes","revision":"two"}\n')])
        self.assertEqual([event["revision"] for event in events], ["one", "two"])

    def test_stop_interrupts_idle_subscription(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "watch.sock")
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(path)
                listener.listen()
                stop = threading.Event()
                def serve():
                    connection, _ = listener.accept()
                    with connection:
                        connection.settimeout(2)
                        connection.recv(4096)
                        connection.sendall(b'{"v":1,"ok":true,"revision":"idle"}\n')
                        stop.set()
                        try:
                            connection.recv(1)
                        except socket.timeout:
                            pass
                server = threading.Thread(target=serve)
                server.start()
                started = time.monotonic()
                try:
                    fnsync.watch(lambda _: None, stop, sock_path=path)
                finally:
                    server.join(timeout=3)
                self.assertFalse(server.is_alive())
                self.assertLess(time.monotonic() - started, 1)

    def test_partial_line_survives_timeout(self):
        events = self.exercise_watch([
            (0, b'{"v":1,"event":"changes",'),
            (0.12, b'"revision":"new"}\n'),
        ])
        self.assertEqual([event["revision"] for event in events], ["new"])

if __name__ == "__main__":
    unittest.main()
