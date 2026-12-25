#!/usr/bin/env python3
"""
Isolated tests for vodsync's opt-in ASMR/variety routing (smizzles).

No network, no subprocess, no real state: urlopen/Popen/run are patched to
raise, every path points into a temp dir, and the real config.json is only
READ (never printed) for the "stays disabled" checks.

    python3 -I tests/test_smizzles_routing.py            # tests /opt/vodsync/vodsync.py
    VODSYNC_PATH=/tmp/x/vodsync.py python3 -I tests/test_smizzles_routing.py
"""
import copy
import importlib.util
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
VODSYNC = Path(os.environ.get("VODSYNC_PATH", HERE.parent / "vodsync.py"))
REAL_CONFIG = VODSYNC.parent / "config.json"

spec = importlib.util.spec_from_file_location("vodsync_under_test", VODSYNC)
vs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vs)

ASMR, GAMING = "smizzlesasmrVODS26", "SmizzlesGaming26"
SMIZ = {
    "channel": "smizzles", "syncFromTwitch": True, "needsAuth": True, "syncMaxPerPass": 50,
    "deleteAfterUpload": True, "workDir": None,
    "collections": {"asmr": ASMR, "gaming": GAMING}, "defaultItemId": ASMR,
    "routing": {"asmrCollection": "asmr", "varietyCollection": "gaming",
                "asmrCategories": ["ASMR"], "asmrTitleKeywords": ["asmr"]},
}
PLAIN = {   # a channel like feefu: no routing block
    "channel": "feefu", "syncFromTwitch": True, "needsAuth": True, "syncMaxPerPass": 50,
    "deleteAfterUpload": True, "workDir": None,
    "collections": {"asmr": "FeefuASMR-2026", "featured": "FeefuASMR-Featured"},
    "defaultItemId": "FeefuASMR-2026",
}
CFG = {"twitchAuthToken": "test-token-not-real", "ffmpegExe": "x", "streamlinkExe": "x",
       "iaExe": "x", "reserveGB": 0, "timezone": "America/Mexico_City"}


def vod(vid, title, category="__absent__", hours_old=48):
    v = {"id": vid, "title": title, "seconds": 3600.0,
         "published": datetime.now(timezone.utc) - timedelta(hours=hours_old)}
    if category != "__absent__":
        v["category"] = category
    return v


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name) / "work"
        self.work.mkdir()
        boom = mock.Mock(side_effect=AssertionError("network/subprocess is not allowed in tests"))
        for target in ("urllib.request.urlopen", "subprocess.Popen", "subprocess.run"):
            p = mock.patch(target, boom)
            p.start()
            self.addCleanup(p.stop)
        self.uploads, self.confirms, self.hooks = [], [], []

    def channel(self, base):
        ch = copy.deepcopy(base)
        ch["workDir"] = str(self.work)
        return ch

    def patch_pipeline(self, vods, remote=None, upload_ok=True, confirm_ok=True):
        """Mock every outward-facing call; remote = {item: {filename: size}}."""
        self.vods_kwargs = {}

        def fake_vods(login, token=None, tries=4, with_category=False):
            self.vods_kwargs = {"with_category": with_category}
            return vods

        def fake_download(v, out_path, cfg, token=None, dry_run=False):
            out_path.write_bytes(b"x" * 10)
            return True

        def fake_upload(item, path, cfg):
            self.uploads.append((item, path.name))
            return upload_ok

        def fake_confirm(item, name, timeout_min=45):
            self.confirms.append((item, name))
            return confirm_ok

        remote = remote if remote is not None else {}
        patches = {
            "twitch_vods": fake_vods, "is_live": lambda *a, **k: False,
            "ia_files": lambda item: [], "ia_file_sizes": lambda item: remote.get(item, {}),
            "download_and_remux": fake_download, "ia_upload": fake_upload,
            "ia_confirms": fake_confirm, "recording_in_progress": lambda cfg: False,
            "free_gb": lambda p: 1000.0, "fire_hook": lambda url, why: self.hooks.append(url),
        }
        for name, fn in patches.items():
            p = mock.patch.object(vs, name, fn)
            p.start()
            self.addCleanup(p.stop)

    def files(self):
        return sorted(p.name for p in self.work.iterdir())


class RouteDecision(unittest.TestCase):
    def route(self, title, category=None, ch=SMIZ):
        return vs.route_item(ch, title, category)[0]

    def test_asmr_category_goes_to_asmr_collection(self):
        self.assertEqual(self.route("late night", "ASMR"), ASMR)
        self.assertEqual(self.route("late night", "asmr"), ASMR)        # case-insensitive

    def test_other_category_goes_to_variety(self):
        self.assertEqual(self.route("Minecraft night", "Minecraft"), GAMING)
        self.assertEqual(self.route("hang out", "Just Chatting"), GAMING)

    def test_category_beats_title_and_says_so(self):
        item, why = vs.route_item(SMIZ, "ASMR but really chatting", "Just Chatting")
        self.assertEqual(item, GAMING)
        self.assertIn("category wins", why)

    def test_title_fallback_only_without_category(self):
        self.assertEqual(self.route("ASMR triggers", None), ASMR)
        self.assertEqual(self.route("whispered asmr", ""), ASMR)
        self.assertEqual(self.route("Elden Ring blind", None), GAMING)

    def test_channel_without_routing_always_uses_default(self):
        self.assertEqual(vs.route_item(PLAIN, "ASMR", "ASMR"), (PLAIN["defaultItemId"], "default"))
        self.assertEqual(vs.route_item(PLAIN, "Minecraft", "Minecraft")[0], PLAIN["defaultItemId"])

    def test_bad_routing_block_is_reported(self):
        bad = copy.deepcopy(SMIZ)
        bad["routing"]["varietyCollection"] = "nope"
        self.assertIn("varietyCollection", vs.routing_problem(bad))
        self.assertIsNone(vs.routing_problem(SMIZ))
        self.assertIsNone(vs.routing_problem(PLAIN))


class TwitchQuery(unittest.TestCase):
    def node(self, **extra):
        return {"id": "1", "title": "t", "publishedAt": "2026-01-01T00:00:00Z",
                "lengthSeconds": 60, **extra}

    def reply(self, nodes):
        return {"data": {"user": {"videos": {"edges": [{"node": n} for n in nodes]}}}}

    def test_default_query_is_unchanged_and_has_no_category(self):
        seen = []
        with mock.patch.object(vs, "gql", lambda q, v, t=None: seen.append(q) or self.reply([self.node()])):
            out = vs.twitch_vods("feefu")
        self.assertNotIn("game", seen[0])
        self.assertNotIn("category", out[0])
        self.assertTrue(seen[0].endswith("lengthSeconds}}}}}"))

    def test_category_query_returns_category_or_none(self):
        seen = []
        nodes = [self.node(id="1", game={"name": "ASMR"}), self.node(id="2", game=None)]
        with mock.patch.object(vs, "gql", lambda q, v, t=None: seen.append(q) or self.reply(nodes)):
            out = vs.twitch_vods("smizzles", with_category=True)
        self.assertIn("game{name}", seen[0])
        self.assertEqual([v["category"] for v in out], ["ASMR", None])

    def test_schema_rejection_retries_without_category(self):
        seen = []

        def gql(q, v, t=None):
            seen.append(q)
            if "game" in q:
                return {"errors": [{"message": "Cannot query field game"}], "data": None}
            return self.reply([self.node()])
        with mock.patch.object(vs, "gql", gql):
            out = vs.twitch_vods("smizzles", with_category=True)
        self.assertEqual(len(seen), 2)
        self.assertEqual(out[0]["title"], "t")
        self.assertNotIn("category", out[0])     # -> title routing downstream

    def test_service_error_still_retried_not_treated_as_schema_error(self):
        calls = []

        def gql(q, v, t=None):
            calls.append(q)
            if len(calls) == 1:
                return {"data": {"user": {"videos": {"edges": []}}},
                        "errors": [{"message": "service error"}]}
            return self.reply([self.node(game={"name": "ASMR"})])
        with mock.patch.object(vs, "gql", gql), mock.patch.object(vs.time, "sleep", lambda s: None):
            out = vs.twitch_vods("smizzles", with_category=True)
        self.assertTrue(all("game{name}" in q for q in calls))     # category never dropped
        self.assertEqual(out[0]["category"], "ASMR")


class SyncRouting(Base):
    def run_sync(self, base, vods, state=None, **kw):
        ch = self.channel(base)
        self.patch_pipeline(vods, **kw)
        state = state if state is not None else {}
        errors = []
        result = vs.sync_channel("k", ch, dict(CFG), state, False, errors)
        return result, state, errors

    def test_asmr_and_variety_go_to_their_own_items_end_to_end(self):
        result, state, errors = self.run_sync(SMIZ, [
            vod("101", "quiet triggers", "ASMR"),
            vod("102", "Elden Ring", "Elden Ring"),
            vod("103", "no category but ASMR title", None),
            vod("104", "no category, plain title", None),
        ])
        self.assertEqual((result, errors), (4, []))
        by_title = {name.split("- ", 1)[1]: item for item, name in self.uploads}
        self.assertEqual(by_title["quiet triggers.mp4"], ASMR)
        self.assertEqual(by_title["Elden Ring.mp4"], GAMING)
        self.assertEqual(by_title["no category but ASMR title.mp4"], ASMR)
        self.assertEqual(by_title["no category, plain title.mp4"], GAMING)
        self.assertEqual(sorted(self.uploads), sorted(self.confirms))   # confirm polls the SAME item
        self.assertEqual({state[k] for k in state}, {"archived"})
        self.assertEqual(self.files(), [])           # local copies and .dest markers cleaned up
        self.assertEqual(self.vods_kwargs, {"with_category": True})

    def test_marker_written_before_download_names_the_routed_item(self):
        seen = {}
        orig = vs.download_and_remux

        def spy(v, out_path, cfg, token=None, dry_run=False):
            seen["marker"] = vs.dest_marker(out_path).read_text().strip()
            return True
        self.patch_pipeline([vod("201", "Minecraft", "Minecraft")])
        with mock.patch.object(vs, "download_and_remux", spy):
            vs.sync_channel("k", self.channel(SMIZ), dict(CFG), {}, False, [])
        self.assertEqual(seen["marker"], GAMING)

    def test_failed_download_leaves_no_marker(self):
        self.patch_pipeline([vod("202", "Minecraft", "Minecraft")])
        with mock.patch.object(vs, "download_and_remux", lambda *a, **k: False):
            state = {}
            vs.sync_channel("k", self.channel(SMIZ), dict(CFG), state, False, [])
        self.assertEqual(self.files(), [])
        self.assertEqual(state["202"], 1)

    def test_failed_upload_keeps_file_and_destination_for_recovery(self):
        result, state, errors = self.run_sync(SMIZ, [vod("301", "Minecraft", "Minecraft")], upload_ok=False)
        self.assertIn("upload of VOD 301 failed", errors)
        self.assertEqual(self.uploads[0][0], GAMING)
        name = self.uploads[0][1]
        self.assertEqual(self.files(), [name, name + ".dest"])
        # next pass: reconcile retries into the SAME item even though the VOD list is empty now
        self.uploads.clear()
        self.patch_pipeline([], remote={})
        vs.sync_channel("k", self.channel(SMIZ), dict(CFG), {}, False, [])
        self.assertEqual(self.uploads, [(GAMING, name)])
        self.assertEqual(self.files(), [])

    def test_dry_run_downloads_and_writes_nothing(self):
        ch = self.channel(SMIZ)
        self.patch_pipeline([vod("401", "x", "ASMR")])
        vs.sync_channel("k", ch, dict(CFG), {}, True, [])
        self.assertEqual((self.uploads, self.confirms, self.files()), ([], [], []))

    def test_misconfigured_routing_downloads_nothing(self):
        bad = copy.deepcopy(SMIZ)
        bad["routing"]["asmrCollection"] = "typo"
        result, state, errors = self.run_sync(bad, [vod("501", "x", "ASMR")])
        self.assertEqual((result, self.uploads, self.files()), (0, [], []))
        self.assertEqual(len(errors), 1)

    def test_item_claimed_in_either_collection_is_not_downloaded_again(self):
        ch = self.channel(SMIZ)
        self.patch_pipeline([vod("601", "quiet triggers", "ASMR")])
        when = vs.local_stamp(CFG, vod("601", "t")["published"])
        archived = {GAMING: [(f"[{when}] smizzles - quiet triggers.mp4", 3600.0)]}
        with mock.patch.object(vs, "ia_files", lambda item: archived.get(item, [])):
            state = {}
            vs.sync_channel("k", ch, dict(CFG), state, False, [])
        self.assertEqual(self.uploads, [])
        self.assertEqual(state["601"], "archived")


class Recovery(Base):
    def leftover(self, name, marker=None, size=10):
        p = self.work / name
        p.write_bytes(b"x" * size)
        if marker:
            (self.work / (name + ".dest")).write_text(marker + "\n")
        return p

    def reconcile(self, base, remote=None):
        self.patch_pipeline([], remote=remote)
        errors = []
        vs.reconcile_workdir(self.channel(base), dict(CFG), errors)
        return errors

    def test_marker_decides_destination(self):
        self.leftover("[10-01-26] smizzles - a.mp4", marker=GAMING)
        self.leftover("[10-02-26] smizzles - b.mp4", marker=ASMR)
        self.reconcile(SMIZ)
        self.assertEqual(sorted(self.uploads), sorted([(ASMR, "[10-02-26] smizzles - b.mp4"),
                                                       (GAMING, "[10-01-26] smizzles - a.mp4")]))
        self.assertEqual(self.files(), [])

    def test_marker_beats_title_even_when_title_says_asmr(self):
        self.leftover("[10-01-26] smizzles - ASMR but gaming category.mp4", marker=GAMING)
        self.reconcile(SMIZ)
        self.assertEqual(self.uploads[0][0], GAMING)

    def test_no_marker_falls_back_to_title_rule(self):
        self.leftover("[10-01-26] smizzles - ASMR triggers.mp4")
        self.leftover("[10-02-26] smizzles - Elden Ring.mp4")
        self.reconcile(SMIZ)
        got = dict((n, i) for i, n in self.uploads)
        self.assertEqual(got["[10-01-26] smizzles - ASMR triggers.mp4"], ASMR)
        self.assertEqual(got["[10-02-26] smizzles - Elden Ring.mp4"], GAMING)

    def test_unusable_marker_falls_back_to_title_rule(self):
        self.leftover("[10-01-26] smizzles - Elden Ring.mp4", marker="SomeOtherItem")
        self.reconcile(SMIZ)
        self.assertEqual(self.uploads[0][0], GAMING)

    def test_already_in_any_item_is_deleted_not_reuploaded(self):
        name = "[10-01-26] smizzles - a.mp4"
        self.leftover(name, marker=ASMR, size=10)           # marker says ASMR...
        self.reconcile(SMIZ, remote={GAMING: {name: 10}})   # ...but it is already in gaming
        self.assertEqual(self.uploads, [])
        self.assertEqual(self.files(), [])

    def test_size_mismatch_reuploads_to_marker_item(self):
        name = "[10-01-26] smizzles - a.mp4"
        self.leftover(name, marker=GAMING, size=10)
        self.reconcile(SMIZ, remote={GAMING: {name: 3}})
        self.assertEqual(self.uploads, [(GAMING, name)])

    def test_unconfirmed_reupload_keeps_file_and_marker(self):
        name = "[10-01-26] smizzles - a.mp4"
        self.leftover(name, marker=GAMING)
        self.patch_pipeline([], confirm_ok=False)
        vs.reconcile_workdir(self.channel(SMIZ), dict(CFG), [])
        self.assertEqual(self.files(), [name, name + ".dest"])

    def test_failed_reupload_is_an_error_and_kept(self):
        name = "[10-01-26] smizzles - a.mp4"
        self.leftover(name, marker=GAMING)
        self.patch_pipeline([], upload_ok=False)
        errors = []
        vs.reconcile_workdir(self.channel(SMIZ), dict(CFG), errors)
        self.assertEqual(len(errors), 1)
        self.assertEqual(self.files(), [name, name + ".dest"])

    def test_unreadable_item_leaves_everything(self):
        name = "[10-01-26] smizzles - a.mp4"
        self.leftover(name, marker=GAMING)
        self.patch_pipeline([])
        with mock.patch.object(vs, "ia_file_sizes", lambda item: None if item == ASMR else {}):
            vs.reconcile_workdir(self.channel(SMIZ), dict(CFG), [])
        self.assertEqual((self.uploads, self.files()), ([], [name, name + ".dest"]))

    def test_orphan_marker_and_partial_download_cleaned(self):
        (self.work / "[10-01-26] smizzles - gone.mp4.dest").write_text(GAMING)
        (self.work / "[10-01-26] smizzles - half.part.mp4").write_bytes(b"x")
        self.reconcile(SMIZ)
        self.assertEqual(self.files(), [])

    def test_channel_without_routing_unchanged(self):
        calls = []
        self.leftover("[10-01-26] feefu - ASMR thing.mp4")
        self.patch_pipeline([])
        with mock.patch.object(vs, "ia_file_sizes", lambda item: calls.append(item) or {}):
            vs.reconcile_workdir(self.channel(PLAIN), dict(CFG), [])
        self.assertEqual(calls, ["FeefuASMR-2026"])                 # one lookup, default item only
        self.assertEqual(self.uploads, [("FeefuASMR-2026", "[10-01-26] feefu - ASMR thing.mp4")])
        self.assertEqual(self.files(), [])


class OtherChannelsUnchanged(Base):
    def test_plain_channel_ignores_category_and_title(self):
        self.patch_pipeline([vod("1", "ASMR whispers", "ASMR"), vod("2", "Minecraft", "Minecraft")])
        errors = []
        result = vs.sync_channel("feefu", self.channel(PLAIN), dict(CFG), {}, False, errors)
        self.assertEqual((result, errors), (2, []))
        self.assertEqual({i for i, _ in self.uploads}, {"FeefuASMR-2026"})
        self.assertEqual(sorted(self.uploads), sorted(self.confirms))
        self.assertEqual(self.vods_kwargs, {"with_category": False})   # same query as before
        self.assertEqual(self.files(), [])                              # no .dest markers either

    def test_plain_channel_never_writes_markers(self):
        self.patch_pipeline([vod("1", "x", "ASMR")])
        seen = []
        with mock.patch.object(vs, "remember_destination", lambda *a: seen.append(a)):
            vs.sync_channel("feefu", self.channel(PLAIN), dict(CFG), {}, False, [])
        self.assertEqual(seen, [])


class DisabledConfig(Base):
    def real(self):
        with open(REAL_CONFIG, encoding="utf-8") as fh:
            return json.load(fh)

    def test_real_smizzles_stays_disabled_and_authenticated(self):
        ch = self.real()["channels"]["smizzles"]
        self.assertIs(ch["syncFromTwitch"], False)
        self.assertIs(ch["needsAuth"], True)
        self.assertIsNone(vs.routing_problem(ch))
        self.assertEqual(ch["collections"][ch["routing"]["asmrCollection"]], ASMR)
        self.assertEqual(ch["collections"][ch["routing"]["varietyCollection"]], GAMING)
        self.assertEqual(vs.route_item(ch, "x", "ASMR")[0], ASMR)
        self.assertEqual(vs.route_item(ch, "x", "Just Chatting")[0], GAMING)

    def test_only_smizzles_has_routing_in_real_config(self):
        chans = self.real()["channels"]
        self.assertEqual([k for k, c in chans.items() if "routing" in c], ["smizzles"])
        for k, c in chans.items():
            if k != "smizzles":
                self.assertEqual(vs.route_item(c, "ASMR", "ASMR")[0], c["defaultItemId"], k)

    def test_main_skips_disabled_smizzles_and_writes_no_ledger(self):
        cfg = self.real()
        cfg["stateDir"] = str(Path(self.tmp.name) / "state")
        cfg["lockFile"] = str(Path(self.tmp.name) / "lock")
        for k in list(cfg["channels"]):
            if k != "smizzles":
                del cfg["channels"][k]
        ledger = Path(self.tmp.name) / "synced-vods.json"
        touched = []
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "STATE_PATH", ledger), \
                mock.patch.object(vs, "sync_channel", lambda *a, **k: touched.append(a[0])), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once"]):
            self.assertEqual(vs.main(), 0)
        self.assertEqual(touched, [])
        self.assertFalse(ledger.exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
