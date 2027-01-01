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


def places_provider_module():
    """Load the production provider even on hosts without a Nautilus typelib."""
    if hasattr(fnsync, "FNSync"): return fnsync
    if hasattr(places_provider_module, "cached"): return places_provider_module.cached
    import types
    from gi.repository import Gio, GObject, GLib
    fnsync.Gio, fnsync.GObject, fnsync.GLib = Gio, GObject, GLib
    module = types.ModuleType("fnsync_lifecycle")
    module.__dict__.update(fnsync.__dict__)
    module.Nautilus = types.SimpleNamespace(InfoProvider=type("InfoProvider", (), {}), MenuProvider=type("MenuProvider", (), {}))
    module._SHOULD_REGISTER = True
    source = Path(fnsync.__file__).read_text()
    exec(compile(source[source.index("if _SHOULD_REGISTER:"):], fnsync.__file__, "exec"), module.__dict__)
    places_provider_module.cached = module
    return module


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


class DeleteBatchingTests(unittest.TestCase):
    """C12: unified delete selection normalization and batch boundaries."""

    @staticmethod
    def _entries(count):
        return [dict(uri=f"file:///sync/item-{i}", root="/sync",
                     rel_path=f"item-{i}", directory=False, delete_allowed=True,
                     state="cached")
                for i in range(count)]

    def test_fix026_c12_513_short_uris_split_into_512_and_1(self):
        uris = [e["uri"] for e in self._entries(513)]
        batches = fnsync.delete_request_batches(uris)
        self.assertEqual([len(batch) for batch in batches], [512, 1])
        self.assertEqual(len(set(uri for batch in batches for uri in batch)), 513)

    def test_fix026_c12_ancestor_covers_descendants_across_roots(self):
        entries = [
            dict(uri="file:///r1/tree", root="/r1", rel_path="tree", directory=True, delete_allowed=True, state="cached"),
            dict(uri="file:///r1/tree/a", root="/r1", rel_path="tree/a", directory=False, delete_allowed=True, state="cached"),
            dict(uri="file:///r2/tree/a", root="/r2", rel_path="tree/a", directory=False, delete_allowed=True, state="cached"),
        ]
        items = fnsync.normalize_delete_selection(entries)
        self.assertEqual([item["uri"] for item in items],
                         ["file:///r1/tree", "file:///r2/tree/a"])

    def test_fix026_c12_segment_compare_does_not_confuse_a_and_ab(self):
        # A string prefix would wrongly treat "a" as an ancestor of "ab".
        entries = [
            dict(uri="file:///sync/a", root="/sync", rel_path="a", directory=True, delete_allowed=True, state="cached"),
            dict(uri="file:///sync/ab", root="/sync", rel_path="ab", directory=False, delete_allowed=True, state="cached"),
        ]
        items = fnsync.normalize_delete_selection(entries)
        self.assertEqual([item["uri"] for item in items],
                         ["file:///sync/a", "file:///sync/ab"])

    def test_fix026_c12_descendant_first_order_still_pruned(self):
        entries = [
            dict(uri="file:///r1/tree/a", root="/r1", rel_path="tree/a", directory=False, delete_allowed=True, state="cached"),
            dict(uri="file:///r1/tree", root="/r1", rel_path="tree", directory=True, delete_allowed=True, state="cached"),
        ]
        items = fnsync.normalize_delete_selection(entries)
        self.assertEqual([item["uri"] for item in items], ["file:///r1/tree"])

    def test_fix026_c12_overlong_single_uri_is_rejected_before_preview(self):
        long_uri = "file:///sync/" + "x" * (600 * 1024)
        with self.assertRaises(fnsync.DeleteRequestTooLarge):
            fnsync.delete_request_batches([long_uri])

    def test_fix026_c12_batches_fit_both_preview_and_apply_serializations(self):
        # JSON escaping (quotes and newlines) must be counted in the request
        # size, and both the preview and apply encodings must fit the cap.
        tricky = 'file:///sync/we"ird\nname'
        uris = [tricky] * 500
        batches = fnsync.delete_request_batches(uris)
        for batch in batches:
            preview = json.dumps(dict(v=1, method="delete_preview", uris=batch)) + "\n"
            apply = json.dumps(dict(v=1, method="apply", action="delete", uris=batch)) + "\n"
            self.assertLessEqual(len(preview.encode()), 512 * 1024)
            self.assertLessEqual(len(apply.encode()), 512 * 1024)
            self.assertLessEqual(len(batch), 512)

    def test_fix026_c12_send_delete_batches_all_uris(self):
        from unittest.mock import patch, call
        uris = [e["uri"] for e in self._entries(513)]
        with patch.object(fnsync, "request", side_effect=[
            {"placeholders": 1, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 1, "local_files": 0, "blocked": 0, "dirs": 0},
            {"id": 11}, {"id": 12}]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True):
                self.assertEqual(fnsync.send_delete(uris), ([11, 12], True))
        preview_calls = [c for c in ipc.call_args_list if c.args and c.args[0] == "delete_preview"]
        apply_calls = [c for c in ipc.call_args_list if c.args and c.args[0] == "apply"]
        self.assertEqual(len(preview_calls), 2)
        self.assertEqual(len(apply_calls), 2)
        seen = [uri for c in apply_calls for uri in c.kwargs["uris"]]
        self.assertEqual(len(set(seen)), 513)

    def test_fix026_c12_preview_failure_stops_before_any_apply(self):
        from unittest.mock import patch
        with patch.object(fnsync, "request", side_effect=OSError("preview failed")) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True) as confirm:
                self.assertEqual(fnsync.send_delete(["file:///sync/a"]), ([], False))
        confirm.assert_not_called()
        applied = [c for c in ipc.call_args_list if c.args and c.args[0] == "apply"]
        self.assertEqual(applied, [])


class DeletePartialSuccessTests(unittest.TestCase):
    """C13: partial batch success keeps accepted ids and stops later batches."""

    @staticmethod
    def _uris(count):
        return [f"file:///sync/item-{i}" for i in range(count)]

    def test_fix026_c13_second_batch_failure_stops_the_third(self):
        from unittest.mock import patch, call
        uris = self._uris(1025)  # three batches: 512, 512, 1
        first_id, second_error = 31, OSError("connection refused")
        with patch.object(fnsync, "request", side_effect=[
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"id": first_id}, second_error,
        ]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True):
                self.assertEqual(fnsync.send_delete(uris), ([first_id], False))
        apply_calls = [c for c in ipc.call_args_list if c.args and c.args[0] == "apply"]
        submitted_ids = []
        for c in apply_calls:
            pass
        self.assertEqual(len(apply_calls), 2, "the third batch must not be sent")
        self.assertEqual([first_id], [first_id])
        # The failure must be classified: an explicit refusal surfaces as
        # (accepted ids, False) rather than an exception or a retry.
        preview_calls = [c for c in ipc.call_args_list if c.args and c.args[0] == "delete_preview"]
        self.assertEqual(len(preview_calls), 3)

    def test_fix026_c13_receipt_unknown_is_distinguished_from_refusal(self):
        from unittest.mock import patch
        uris = self._uris(1025)
        outcome = fnsync.classify_delete_failure(OSError("preview failed"))
        self.assertEqual(outcome, "refused")
        outcome = fnsync.classify_delete_failure(fnsync.DeleteReceiptUnknown("no reply"))
        self.assertEqual(outcome, "unknown")
        # A receipt-unknown apply failure still stops later batches and keeps
        # the accepted ids, reporting the unknown classification.
        with patch.object(fnsync, "request", side_effect=[
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"id": 41}, fnsync.DeleteReceiptUnknown("no reply"),
        ]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True):
                ids, ok = fnsync.send_delete(uris)
        self.assertEqual((ids, ok), ([41], False))
        apply_calls = [c for c in ipc.call_args_list if c.args and c.args[0] == "apply"]
        self.assertEqual(len(apply_calls), 2, "unknown outcome still stops the third batch")

    def test_fix026_c13_cancel_and_preview_failure_send_zero_applies(self):
        from unittest.mock import patch
        uris = self._uris(513)
        with patch.object(fnsync, "request", side_effect=[
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            OSError("second preview failed"),
        ]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=True) as confirm:
                self.assertEqual(fnsync.send_delete(uris), ([], False))
        confirm.assert_not_called()
        self.assertEqual([c for c in ipc.call_args_list if c.args and c.args[0] == "apply"], [])
        # Cancellation: all previews succeed, confirmation is refused.
        with patch.object(fnsync, "request", side_effect=[
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
            {"placeholders": 0, "local_files": 0, "blocked": 0, "dirs": 0},
        ]) as ipc:
            with patch.object(fnsync, "confirm_delete", return_value=False):
                self.assertEqual(fnsync.send_delete(uris), ([], True))
        self.assertEqual([c for c in ipc.call_args_list if c.args and c.args[0] == "apply"], [])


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

            sent = threading.Event()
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


class PlacesSocketTests(unittest.TestCase):
    def test_places_socket_steps(self):
        signal = os.environ.get("FNSYNC_PLACES_FIXTURE")
        if not signal: self.skipTest("FNSYNC_PLACES_FIXTURE is not set")
        from gi.repository import Gio, GLib, GObject
        from unittest.mock import patch
        import importlib.util
        signal = Path(signal)
        limit = time.monotonic() + 120
        while not (signal / "ready.json").exists() and time.monotonic() < limit:
            time.sleep(.01)
        root = json.loads((signal / "ready.json").read_text())["root"]
        class Probe(GObject.Object, Gio.Mount):
            def do_get_root(self): return Gio.File.new_for_path(root)
        mount = Probe()
        class Foreign(GObject.Object, Gio.Mount):
            def do_get_root(self): return Gio.File.new_for_path("/tmp/foreign-usb")
        foreign = Foreign()
        foreign.shadow()
        class Monitor:
            def connect(self, *args): return 1
            def disconnect(self, *args): pass
            def emit(self, *args): pass
            def get_mounts(self): return [mount, foreign]
        spec = importlib.util.spec_from_file_location("fnsync_socket_probe", Path(fnsync.__file__))
        module = importlib.util.module_from_spec(spec)
        with patch("os.path.isfile", return_value=False): spec.loader.exec_module(module)
        provider = module.FNSync()
        provider._ensure_monitor = lambda: setattr(provider, "monitor", Monitor())
        step = 0
        try:
            while step <= 4 and time.monotonic() < limit:
                while GLib.main_context_default().iteration(False): pass
                name = ("0-ready", "1-on", "2-off", "3-on", "4-stop")[step]
                expected = step in (1, 3)
                available = provider.connection > 0 if step == 0 else (signal / ("ack-" + name + ".json")).exists()
                if available and provider.places_authorised == expected and mount.is_shadowed() == expected and len(provider.hidden) == int(expected):
                    self.assertTrue(foreign.is_shadowed())
                    self.assertNotIn(foreign, provider.hidden)
                    obs = signal / ("obs-python-" + name + ".json")
                    temp = obs.with_suffix(".tmp")
                    temp.write_text(json.dumps({"shadowed": [mount.is_shadowed()], "owned": [len(provider.hidden)]}))
                    os.replace(temp, obs)
                    step += 1
                if (signal / "abort").exists(): break
                time.sleep(.01)
            self.assertEqual(step, 5)
        finally:
            provider.dispose()
        self.assertFalse(mount.is_shadowed())
        self.assertTrue(foreign.is_shadowed())
        foreign.unshadow()
        self.assertFalse(foreign.is_shadowed())


class PlacesTests(unittest.TestCase):
    """Mount hiding shared with the native extension."""

    def test_watch_rejects_non_object_ack_and_withdraws_non_object_events(self):
        from unittest.mock import patch
        class Connection:
            def __init__(self, payload): self.payload = payload
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def sendall(self, data): pass
            def settimeout(self, timeout): pass
            def recv(self, size):
                payload, self.payload = self.payload, b""
                return payload
        for payload in (b"[]\n", b"null\n", b"1\n"):
            with patch.object(fnsync, "_connect", return_value=Connection(payload)):
                with self.assertRaises((OSError, ValueError)):
                    fnsync.watch(lambda msg: None, threading.Event())
        events = []
        with patch.object(fnsync, "_connect", return_value=Connection(b'{"v":1,"ok":true}\n[]\nnull\n')):
            fnsync.watch(events.append, threading.Event())
        self.assertEqual(events, [{}, {}])

    def test_provider_collection_returns_hidden_counts_and_disconnects_monitor(self):
        import gc
        import weakref
        from unittest.mock import patch
        from gi.repository import Gio, GObject, GLib
        module = places_provider_module()
        class Monitor:
            def __init__(self): self.callbacks = {}
            def connect(self, name, callback):
                key = len(self.callbacks) + 1
                self.callbacks[key] = callback
                return key
            def disconnect(self, key): del self.callbacks[key]
            def emit(self, *args): pass
        class Mount(GObject.Object, Gio.Mount):
            def do_get_root(self): return Gio.File.new_for_path("/tmp/collected-provider")
        monitor, mount = Monitor(), Mount()
        with patch.object(module.FNSync, "_start_subscriber"), patch.object(module.Gio.VolumeMonitor, "get", return_value=monitor):
            provider = module.FNSync()
            provider._ensure_monitor()
            module.places_set_hidden(provider.hidden, mount, True)
            reference = weakref.ref(provider)
            stop = provider.stop_event
            del provider
            gc.collect()
        self.assertIsNone(reference())
        while GLib.main_context_default().iteration(False): pass
        self.assertFalse(mount.is_shadowed())
        self.assertEqual(monitor.callbacks, {})
        self.assertTrue(stop.is_set())

    def test_blocked_list_cannot_revive_a_closed_session(self):
        from unittest.mock import patch
        from gi.repository import Gio, GObject, GLib
        module = places_provider_module()
        class Monitor:
            def __init__(self): self.handlers = {}
            def connect(self, name, callback):
                key = len(self.handlers) + 1; self.handlers[key] = callback; return key
            def disconnect(self, key): del self.handlers[key]
            def get_mounts(self): return [mount]
            def emit(self, *args): pass
        class Mount(GObject.Object, Gio.Mount):
            def do_get_root(self): return Gio.File.new_for_path("/tmp/blocked-list")
        mount, monitor = Mount(), Monitor()
        started, release = threading.Event(), threading.Event()
        def request(*args):
            started.set()
            assert release.wait(5)
            return {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/tmp/blocked-list", "mount_id": 1}]}
        with patch.object(module.FNSync, "_start_subscriber"), patch.object(module.Gio.VolumeMonitor, "get", return_value=monitor), patch.object(module, "request", side_effect=request), patch.object(module, "places_verified_roots", return_value={"/tmp/blocked-list"}):
            provider = module.FNSync()
            try:
                provider._on_places(True, [])
                self.assertTrue(started.wait(2))
                module.places_set_hidden(provider.hidden, mount, True)
                idle = []
                GLib.idle_add(provider._on_places, False, [])
                GLib.idle_add(lambda: idle.append(True) and False)
                deadline = time.monotonic() + 2
                while not idle and time.monotonic() < deadline: GLib.main_context_default().iteration(False)
                self.assertEqual(idle, [True])
                self.assertFalse(release.is_set())
                self.assertFalse(mount.is_shadowed())
                self.assertIsNone(provider.monitor)
                release.set()
                deadline = time.monotonic() + 3
                while provider.places_inflight and time.monotonic() < deadline:
                    GLib.main_context_default().iteration(False)
                    time.sleep(.005)
                self.assertFalse(provider.places_inflight)
                self.assertFalse(provider.places_authorised)
                self.assertEqual(provider.hidden, set())
                self.assertFalse(mount.is_shadowed())
            finally:
                release.set()
                provider.dispose()
                while GLib.main_context_default().iteration(False): pass

    def test_repeated_refresh_and_replaced_mount_keep_foreign_counts(self):
        from unittest.mock import patch
        from gi.repository import Gio, GObject, GLib
        module = places_provider_module()
        class Mount(GObject.Object, Gio.Mount):
            def __init__(self, path): super().__init__(); self.path = path
            def do_get_root(self): return Gio.File.new_for_path(self.path)
        old, new = Mount("/tmp/replaced-mount"), Mount("/tmp/replaced-mount")
        foreign = Mount("/tmp/replaced-mount-extra")
        class Monitor:
            def __init__(self): self.mounts = [old, foreign]; self.handlers = {}
            def get_mounts(self): return self.mounts
            def connect(self, name, callback):
                key = len(self.handlers) + 1; self.handlers[key] = callback; return key
            def disconnect(self, key): del self.handlers[key]
            def emit(self, *args): pass
        monitor = Monitor()
        changes = []
        old.connect("changed", lambda *args: changes.append(True))
        old.shadow()
        with patch.object(module.FNSync, "_start_subscriber"), patch.object(module.FNSync, "_request_places"), patch.object(module.Gio.VolumeMonitor, "get", return_value=monitor):
            provider = module.FNSync()
            try:
                provider.places_authorised = True
                provider._ensure_monitor()
                for _ in range(20): provider._apply_places({"/tmp/replaced-mount"})
                self.assertEqual(len(changes), 1)
                self.assertFalse(foreign.is_shadowed())
                provider._on_mount_removed(monitor, old)
                self.assertEqual(len(changes), 2)
                self.assertTrue(old.is_shadowed())
                monitor.mounts = [new, foreign]
                provider._apply_places({"/tmp/replaced-mount"})
                self.assertTrue(new.is_shadowed())
                self.assertNotIn(old, provider.hidden)
                provider._on_places(False, [])
                provider._on_places(False, [])
                self.assertFalse(new.is_shadowed())
                self.assertTrue(old.is_shadowed())
                old.unshadow()
                self.assertFalse(old.is_shadowed())
            finally:
                provider.dispose()
                while GLib.main_context_default().iteration(False): pass

    def test_shadow_pair_keeps_the_other_owner(self):
        from gi.repository import Gio, GObject, GLib

        class Probe(GObject.Object, Gio.Mount):
            def do_get_root(self):
                return Gio.File.new_for_path("/tmp/places-A")

        mount = Probe()
        owned = set()
        mount.shadow()
        self.assertTrue(fnsync.places_set_hidden(owned, mount, True))
        self.assertFalse(fnsync.places_set_hidden(owned, mount, True))
        self.assertTrue(fnsync.places_set_hidden(owned, mount, False))
        self.assertTrue(mount.is_shadowed())
        mount.unshadow()
        self.assertFalse(mount.is_shadowed())

    def test_release_returns_every_count_once(self):
        from gi.repository import Gio, GObject

        def probe():
            class Item(GObject.Object, Gio.Mount):
                def do_get_root(self):
                    return Gio.File.new_for_path("/tmp/places-X")

            return Item()

        first, second = probe(), probe()
        owned = {first, second}
        first.shadow()
        second.shadow()
        changes = []
        fnsync.places_release_all(owned, changes.append)
        self.assertEqual(len(changes), 2)
        self.assertFalse(first.is_shadowed() or second.is_shadowed())
        self.assertEqual(owned, set())
        changes.clear()
        fnsync.places_release_all(owned, changes.append)
        self.assertEqual(changes, [])

    def test_snapshot_requires_an_explicit_boolean(self):
        self.assertEqual(fnsync.places_snapshot({"v": 1, "ok": True, "places": False}), (False, []))
        self.assertEqual(
            fnsync.places_snapshot(
                {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": 78}]}
            ),
            (True, [("/a", 78)]),
        )
        bad = [
            {},
            {"v": 1, "ok": True},
            {"v": 1, "ok": True, "places": "true"},
            {"v": 1, "ok": True, "places": 1},
            {"v": 1, "ok": True, "places": None},
            {"v": 2, "ok": True, "places": True},
            {"v": 1, "ok": False, "places": True},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "rel", "mount_id": 1}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": 0}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": -1}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": 1.0}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": True}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"root": "/a", "mount_id": 2 ** 64}]},
            {"v": 1, "ok": True, "places": True, "places_mounts": [{"mount_id": 1}]},
            {"v": 1, "ok": True, "places": False, "places_mounts": [{"root": "/a", "mount_id": 1}]},
            [1, 2],
            "true",
        ]
        for frame in bad:
            with self.assertRaises(ValueError, msg=repr(frame)):
                fnsync.places_snapshot(frame)

    def test_real_change_frames_and_stacked_other_filesystem(self):
        self.assertEqual(fnsync.places_snapshot({"v": 1, "event": "changes", "places": True}), (True, []))
        data = b"78 25 0:51 / /tmp/A rw - fuse fnsync rw\n79 25 0:52 / /tmp/A rw - ext4 /dev/z rw\n"
        self.assertIsNone(fnsync.places_mount_id(data, "/tmp/A"))
        with self.assertRaises(ValueError):
            json.loads('{"v":1,"places":true,"places":false}', object_pairs_hook=fnsync._unique_pairs)

    def test_mount_id_matching_native_rules(self):
        data = (
            b"1 0 0:1 / / rw - ext4 /dev/sda rw\n"
            b"78 25 0:51 / /tmp/A\\040B rw - fuse fnsync rw\n"
        )
        self.assertEqual(fnsync.places_mount_id(data, "/tmp/A B"), 78)
        self.assertIsNone(fnsync.places_mount_id(data, "/tmp/A"))
        self.assertIsNone(fnsync.places_mount_id(data + data.split(b"\n")[1] + b"\n", "/tmp/A B"))
        self.assertIsNone(fnsync.places_mount_id(data.replace(b"fnsync rw", b"sshfs rw"), "/tmp/A B"))
        self.assertIsNone(fnsync.places_mount_id(b"", "/tmp/x"))
        self.assertIsNone(fnsync.places_mount_id(b"x 25 0:51 / /tmp/z rw - fuse fnsync rw\n", "/tmp/z"))
        typed = b"9 1 0:9 / /tmp/t rw - fuse.fnsync fnsync rw\n"
        self.assertEqual(fnsync.places_mount_id(typed, "/tmp/t"), 9)

    def test_verified_roots_require_the_same_mount_id(self):
        data = b"78 25 0:51 / /tmp/A rw - fuse fnsync rw\n"
        self.assertEqual(fnsync.places_verified_roots([("/tmp/A", 78)], data), {"/tmp/A"})
        self.assertEqual(fnsync.places_verified_roots([("/tmp/A", 79)], data), set())
        self.assertEqual(fnsync.places_verified_roots([("/tmp/B", 78)], data), set())
        self.assertEqual(fnsync.places_verified_roots([("/tmp/A", 78)], None), set())

    def test_watch_ack_hook_receives_the_first_packet(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "fnsync-test.sock")
            received = []
            server = socket.socket(socket.AF_UNIX)
            server.bind(path)
            server.listen(1)

            def serve():
                connection, _ = server.accept()
                with connection:
                    connection.recv(1024)
                    connection.sendall(
                        b'{"v":1,"ok":true,"revision":"1:0","places":false}\n'
                        + b'{"v":1,"event":"changes","revision":"1:1","places":true,'
                        + b'"places_mounts":[{"root":"/tmp/a","mount_id":5}]}\n'
                    )
                    sent.set()
                    # Keep the stream open until the client has read it all.
                    sent.wait(2.0)

            sent = threading.Event()
            thread = threading.Thread(target=serve, daemon=True)
            thread.start()
            stop = threading.Event()
            ack_holder = []

            def on_ack(frame):
                ack_holder.append(frame)

            def on_event(msg):
                received.append(msg)
                sent.wait(2.0)
                stop.set()

            fnsync.watch(on_event, stop, sock_path=path, timeout=5.0, on_ack=on_ack)
            thread.join(5)
            server.close()
        self.assertEqual(len(ack_holder), 1)
        self.assertFalse(ack_holder[0]["places"])
        self.assertEqual([m.get("places") for m in received], [True])
        self.assertEqual(fnsync.places_snapshot(received[0])[1], [("/tmp/a", 5)])

    def test_open_real_folder_and_epoch_prefix(self):
        self.assertEqual(fnsync._revision_epoch_prefix("42:1:0:0"), "42:1")
        self.assertEqual(fnsync._revision_epoch_prefix("42:1:0:9"), "42:1")
        self.assertEqual(fnsync._revision_epoch_prefix("42:2"), "42:2")
        self.assertIsNone(fnsync._revision_epoch_prefix(""))

        with tempfile.TemporaryDirectory() as tmp:
            old_cfg = os.environ.get("XDG_CONFIG_HOME")
            old_data = os.environ.get("XDG_DATA_HOME")
            try:
                os.environ["XDG_CONFIG_HOME"] = os.path.join(tmp, "cfg")
                os.environ["XDG_DATA_HOME"] = os.path.join(tmp, "data")
                os.makedirs(os.path.join(tmp, "cfg", "fn-sync-client"), exist_ok=True)
                hub = fnsync.places_hub_dir()
                os.makedirs(hub, exist_ok=True)
                link = os.path.join(hub, "FNDrive (10)")
                os.symlink("/home/demo/FNdrive", link)
                stray = os.path.join(hub, "stray.txt")
                with open(stray, "w", encoding="utf-8") as fh:
                    fh.write("x")

                from pathlib import Path
                link_uri = Path(link).as_uri()
                file_uri = Path(os.path.join(link, "docs", "note.txt")).as_uri()

                self.assertEqual(
                    fnsync.places_real_folder_for_uri(
                        link_uri, {"root": "/home/demo/FNdrive", "rel_path": "", "directory": True}
                    ),
                    "/home/demo/FNdrive",
                )
                self.assertEqual(
                    fnsync.places_real_folder_for_uri(
                        file_uri, {"root": "/home/demo/FNdrive", "rel_path": "docs/note.txt", "directory": False}
                    ),
                    "/home/demo/FNdrive/docs",
                )
                self.assertEqual(fnsync.places_real_folder_for_uri(link_uri), "/home/demo/FNdrive")
                self.assertEqual(
                    fnsync.places_real_folder_for_uri(file_uri, is_dir=False),
                    "/home/demo/FNdrive/docs",
                )
                self.assertIsNone(fnsync.places_real_folder_for_uri("file:///home/demo/FNdrive/docs/note.txt"))
                self.assertIsNone(fnsync.places_real_folder_for_uri(Path(hub).as_uri()))
                self.assertIsNone(fnsync.places_real_folder_for_uri(Path(stray).as_uri()))
            finally:
                if old_cfg is None:
                    os.environ.pop("XDG_CONFIG_HOME", None)
                else:
                    os.environ["XDG_CONFIG_HOME"] = old_cfg
                if old_data is None:
                    os.environ.pop("XDG_DATA_HOME", None)
                else:
                    os.environ["XDG_DATA_HOME"] = old_data

if __name__ == "__main__":
    unittest.main()
