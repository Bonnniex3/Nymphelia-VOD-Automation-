#!/usr/bin/env python3
"""
Comprehensive unit test suite for vodsync.py fixes, optimizations, and contracts.
Runs fully offline on both Windows and Linux with zero real network/subprocess calls.
"""
import copy
import errno
import gzip
import http.client
import importlib.util
import io
import json
import logging
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
VODSYNC_PATH = ROOT / "vodsync.py"

spec = importlib.util.spec_from_file_location("vodsync_fixes_under_test", VODSYNC_PATH)
vs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vs)


def make_vod(vid, title, hours_old=48, seconds=3600.0, category="__absent__"):
    v = {
        "id": str(vid),
        "title": title,
        "published": datetime.now(timezone.utc) - timedelta(hours=hours_old),
        "seconds": float(seconds),
    }
    if category != "__absent__":
        v["category"] = category
    return v


def make_channel(work_dir, channel="feefu", item="FeefuASMR-2026", **extra):
    ch = {
        "channel": channel,
        "syncFromTwitch": True,
        "needsAuth": False,
        "syncMaxPerPass": 10,
        "deleteAfterUpload": True,
        "workDir": str(work_dir),
        "collections": {"main": item},
        "defaultItemId": item,
    }
    ch.update(extra)
    return ch


def make_cfg(tmp_dir, **extra):
    cfg = {
        "twitchAuthToken": "fake-oauth-token",
        "ffmpegExe": "ffmpeg",
        "streamlinkExe": "streamlink",
        "iaExe": "ia",
        "reserveGB": 2,
        "timezone": "America/Mexico_City",
        "stateDir": str(Path(tmp_dir) / "state"),
        "lockFile": str(Path(tmp_dir) / "recording.lock"),
        "streamlinkAuthFile": str(Path(tmp_dir) / ".streamlink-auth"),
        "confirmTimeoutMin": 1,
    }
    cfg.update(extra)
    return cfg


class FakeUrlResp:
    def __init__(self, body, status=200, headers=None):
        self._body = body if isinstance(body, bytes) else body.encode("utf-8")
        self.status = status
        self.headers = headers or {}

    def read(self):
        return self._body

    def getcode(self):
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeRequestsResp:
    def __init__(self, status_code=200, body=b"{}", headers=None):
        self.status_code = status_code
        self.content = body if isinstance(body, bytes) else body.encode("utf-8")
        self.headers = headers or {}


class TestHttpTransport(unittest.TestCase):
    def test_urllib_fallback_gzip_and_retry_on_http_exception(self):
        calls = []
        payload = gzip.compress(json.dumps({"ok": True}).encode("utf-8"))

        def fake_urlopen(req, timeout=60):
            calls.append(dict(req.header_items()))
            if len(calls) == 1:
                raise http.client.IncompleteRead(b"partial")
            if len(calls) == 2:
                return FakeUrlResp(b"\xff\xfe", headers={})  # UnicodeDecodeError
            return FakeUrlResp(payload, headers={"Content-Encoding": "gzip"})

        with mock.patch("urllib.request.urlopen", fake_urlopen), \
                mock.patch.object(vs.time, "sleep", lambda s: None):
            out = vs.http_json("https://example.test/data", tries=3)

        self.assertEqual(out, {"ok": True})
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0].get("Accept-encoding"), "gzip")

    def test_permanent_4xx_never_retried_urllib(self):
        for code in (400, 401, 403, 404, 410):
            calls = []

            def fake_urlopen(req, timeout=60, _code=code):
                calls.append(1)
                raise urllib.error.HTTPError(req.full_url, _code, "err", {}, None)

            with mock.patch("urllib.request.urlopen", fake_urlopen), \
                    mock.patch.object(vs.time, "sleep", lambda s: None):
                with self.assertRaises(urllib.error.HTTPError):
                    vs.http_json("https://example.test/x", tries=4)
            self.assertEqual(len(calls), 1, f"HTTP {code} should not retry")

    def test_429_and_503_honor_retry_after(self):
        sleeps = []
        calls = []

        def fake_urlopen(req, timeout=60):
            calls.append(1)
            if len(calls) == 1:
                raise urllib.error.HTTPError(req.full_url, 429, "slow", {"Retry-After": "17"}, None)
            if len(calls) == 2:
                raise urllib.error.HTTPError(req.full_url, 503, "busy", {"Retry-After": "23"}, None)
            return FakeUrlResp(b'{"done": 1}')

        with mock.patch("urllib.request.urlopen", fake_urlopen), \
                mock.patch.object(vs.time, "sleep", lambda s: sleeps.append(s)):
            out = vs.http_json("https://example.test/x", tries=3)

        self.assertEqual(out, {"done": 1})
        self.assertEqual(sleeps, [17.0, 23.0])

    def test_tries_guard_never_raises_none(self):
        def fake_urlopen(req, timeout=60):
            raise urllib.error.URLError("down")

        with mock.patch("urllib.request.urlopen", fake_urlopen):
            with self.assertRaises(urllib.error.URLError):
                vs.http_json("https://example.test/x", tries=0)

    def test_requests_session_thread_local_and_4xx_no_retry(self):
        if vs.requests is None:
            self.skipTest("requests not installed")
        created = []

        class FakeSession:
            def __init__(self):
                self.headers = {}
                self.calls = []
                created.append(self)

            def get(self, url, headers=None, timeout=60):
                self.calls.append(("GET", url))
                if "notfound" in url:
                    return FakeRequestsResp(404, b"nope")
                return FakeRequestsResp(200, b'{"v": 42}')

            def post(self, url, data=None, headers=None, timeout=60):
                self.calls.append(("POST", url))
                return FakeRequestsResp(200, b'{"posted": true}')

        # Clear any existing thread-local session
        if hasattr(vs._THREAD_LOCAL, "session"):
            delattr(vs._THREAD_LOCAL, "session")

        with mock.patch.object(vs.requests, "Session", FakeSession):
            # Same thread reuses session
            self.assertEqual(vs.http_json("https://example.test/1"), {"v": 42})
            self.assertEqual(vs.http_json("https://example.test/2", data={"a": 1}), {"posted": True})
            self.assertEqual(len(created), 1)
            self.assertEqual(len(created[0].calls), 2)

            # 404 does not retry
            with self.assertRaises(vs.requests.HTTPError):
                vs.http_json("https://example.test/notfound", tries=3)
            self.assertEqual(len(created[0].calls), 3)

            # Separate thread gets its own session
            other_res = []
            t = threading.Thread(target=lambda: other_res.append(vs.http_json("https://example.test/t")))
            t.start()
            t.join()
            self.assertEqual(other_res, [{"v": 42}])
            self.assertEqual(len(created), 2)

        if hasattr(vs._THREAD_LOCAL, "session"):
            delattr(vs._THREAD_LOCAL, "session")

    def test_fire_hook_accepts_non_json_2xx_without_retry(self):
        for status, body in ((200, b"OK"), (201, b"<html>created</html>"), (204, b"")):
            calls = []

            def fake_urlopen(req, timeout=30, _s=status, _b=body):
                calls.append(req.full_url)
                return FakeUrlResp(_b, status=_s)

            with mock.patch("urllib.request.urlopen", fake_urlopen):
                vs.fire_hook("https://hooks.example.test/deploy", "test")
            self.assertEqual(len(calls), 1, f"2xx ({status}) must not retry on non-JSON body")


class TestStateDurabilityAndLocking(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_load_state_corrupt_json_backs_up_and_raises(self):
        state_file = Path(self.tmp.name) / "synced-vods.json"
        state_file.write_text("{corrupt json", encoding="utf-8")
        with mock.patch.object(vs, "STATE_PATH", state_file):
            with self.assertRaises(RuntimeError):
                vs.load_state()
        backups = list(Path(self.tmp.name).glob("synced-vods.json.corrupt-*"))
        self.assertEqual(len(backups), 1)
        self.assertEqual(backups[0].read_text(encoding="utf-8"), "{corrupt json")

    def test_load_state_non_dict_backs_up_and_raises(self):
        state_file = Path(self.tmp.name) / "synced-vods.json"
        state_file.write_text('["not", "a", "dict"]', encoding="utf-8")
        with mock.patch.object(vs, "STATE_PATH", state_file):
            with self.assertRaises(RuntimeError):
                vs.load_state()
        backups = list(Path(self.tmp.name).glob("synced-vods.json.corrupt-*"))
        self.assertEqual(len(backups), 1)

    def test_save_state_atomic_and_clean(self):
        state_file = Path(self.tmp.name) / "synced-vods.json"
        with mock.patch.object(vs, "STATE_PATH", state_file):
            vs.save_state({"123": "archived"})
        self.assertEqual(json.loads(state_file.read_text(encoding="utf-8")), {"123": "archived"})
        self.assertEqual(list(Path(self.tmp.name).glob("*.tmp")), [])

    def test_write_state_cleans_stale_tmp_only(self):
        cfg = make_cfg(self.tmp.name)
        state_dir = Path(cfg["stateDir"])
        state_dir.mkdir(parents=True)
        stale = state_dir / "vodsync.json.old.tmp"
        fresh = state_dir / "vodsync.json.new.tmp"
        stale.write_text("x", encoding="utf-8")
        fresh.write_text("y", encoding="utf-8")
        old_time = time.time() - 120
        os.utime(stale, (old_time, old_time))

        self.assertTrue(vs.write_state(cfg, "vodsync.json", {"ok": True}))
        self.assertFalse(stale.exists())
        self.assertTrue(fresh.exists())
        self.assertEqual(json.loads((state_dir / "vodsync.json").read_text(encoding="utf-8")), {"ok": True})

    def test_state_persisted_before_remove_local(self):
        work = Path(self.tmp.name) / "work"
        work.mkdir()
        state_file = Path(self.tmp.name) / "synced-vods.json"
        ch = make_channel(work)
        cfg = make_cfg(self.tmp.name)
        events = []

        orig_save = vs.save_state
        orig_remove = vs.remove_local

        def spy_save(s):
            events.append(("save", dict(s)))
            orig_save(s)

        def spy_remove(p):
            # At the moment remove_local runs, state MUST already be on disk!
            on_disk = json.loads(state_file.read_text(encoding="utf-8"))
            events.append(("remove", on_disk))
            orig_remove(p)

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            out_path.write_bytes(b"video-bytes")
            return True

        with mock.patch.object(vs, "STATE_PATH", state_file), \
                mock.patch.object(vs, "save_state", spy_save), \
                mock.patch.object(vs, "remove_local", spy_remove), \
                mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("901", "stream")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", lambda *a, **k: True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            state = {}
            vs.sync_channel("feefu", ch, cfg, state, False, [], persist=True)

        self.assertEqual([e[0] for e in events], ["save", "remove"])
        self.assertEqual(events[1][1].get("901"), "archived")

    def test_recording_in_progress_only_blocking_io(self):
        lock_file = Path(self.tmp.name) / "rec.lock"
        lock_file.write_text("", encoding="utf-8")
        cfg = make_cfg(self.tmp.name, lockFile=str(lock_file))

        class FakeFcntl:
            LOCK_EX = 2
            LOCK_NB = 4
            LOCK_UN = 8

            def __init__(self, exc):
                self.exc = exc

            def flock(self, fh, flags):
                if self.exc is not None:
                    raise self.exc

        with mock.patch.object(vs, "fcntl", FakeFcntl(BlockingIOError())):
            self.assertTrue(vs.recording_in_progress(cfg))

        with mock.patch.object(vs, "fcntl", FakeFcntl(OSError(errno.EAGAIN, "busy"))):
            self.assertTrue(vs.recording_in_progress(cfg))

        with mock.patch.object(vs, "fcntl", FakeFcntl(OSError(errno.EACCES, "perm"))):
            self.assertFalse(vs.recording_in_progress(cfg))

        with mock.patch.object(vs, "fcntl", FakeFcntl(None)):
            self.assertFalse(vs.recording_in_progress(cfg))


class TestArchiveMetadataAndConfirm(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_ia_metadata_rejects_empty_dict_and_filters_deleted_old_version(self):
        with mock.patch.object(vs, "http_json", lambda *a, **k: {}):
            self.assertIsNone(vs._ia_metadata("item1"))
            self.assertIsNone(vs.ia_files("item1"))
            self.assertIsNone(vs.ia_file_sizes("item1"))

        meta = {
            "files": [
                {"name": "good.mp4", "source": "original", "size": "1234", "length": "01:00:00"},
                {"name": "bad_size.mp4", "source": "original", "size": "not-an-int", "length": "120"},
                {"name": "del1.mp4", "source": "original", "size": "99", "deleted": True},
                {"name": "del2.mp4", "source": "original", "size": "99", "deleted": "true"},
                {"name": "old.mp4", "source": "original", "size": "99", "old_version": "1"},
                {"name": "deriv.mp4", "source": "derivative", "size": "50"},
                {"name": "meta.xml", "source": "original", "size": "10"},
            ]
        }
        with mock.patch.object(vs, "http_json", lambda *a, **k: meta):
            files, sizes = vs._ia_metadata("item2")
        self.assertEqual(files, [("good.mp4", 3600.0), ("bad_size.mp4", 120.0)])
        self.assertEqual(sizes, {"good.mp4": 1234, "bad_size.mp4": 0, "meta.xml": 10})

    def test_shared_metadata_cache_and_invalidation(self):
        work = Path(self.tmp.name) / "work"
        work.mkdir()
        # Put a leftover already on archive.org so reconcile fetches metadata
        leftover_name = "[10-01-26] feefu - already.mp4"
        (work / leftover_name).write_bytes(b"0123456789")
        ch = make_channel(work)
        cfg = make_cfg(self.tmp.name)

        meta_calls = []

        def fake_http_json(url, *a, **k):
            meta_calls.append(url)
            return {
                "files": [
                    {"name": leftover_name, "source": "original", "size": "10", "length": "60"}
                ]
            }

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            out_path.write_bytes(b"newbytes")
            return True

        meta_cache = {}
        with mock.patch.object(vs, "http_json", fake_http_json), \
                mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("501", "brand new")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", lambda *a, **k: True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            vs.sync_channel("feefu", ch, cfg, {}, False, [], meta_cache=meta_cache)

        # reconcile_workdir fetched once, sync_channel reused cache -> only 1 metadata call!
        self.assertEqual(len(meta_calls), 1)
        # And cache entry was invalidated after upload!
        self.assertNotIn("FeefuASMR-2026", meta_cache)

    def test_prefilter_skips_ia_metadata_when_all_archived_or_gaveup(self):
        work = Path(self.tmp.name) / "work"
        work.mkdir()
        ch = make_channel(work)
        cfg = make_cfg(self.tmp.name)
        ia_calls = []

        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("1", "a"), make_vod("2", "b")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: ia_calls.append(item) or []), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False):
            res = vs.sync_channel("feefu", ch, cfg, {"1": "archived", "2": "gaveup"}, False, [])

        self.assertEqual(res, 0)
        self.assertEqual(ia_calls, [])

    def test_ia_confirms_backoff_monotonic_size_and_no_trailing_sleep(self):
        now = [1000.0]
        sleeps = []

        def fake_monotonic():
            return now[0]

        def fake_sleep(s):
            sleeps.append(s)
            now[0] += s

        responses = [
            {"files": []},
            {"files": [{"name": "v.mp4", "source": "original", "size": "50"}]},  # wrong size!
            {"files": [{"name": "v.mp4", "source": "original", "size": "100"}]},  # matches!
        ]
        idx = [0]

        def fake_http(*a, **k):
            r = responses[min(idx[0], len(responses) - 1)]
            idx[0] += 1
            return r

        with mock.patch.object(vs, "http_json", fake_http), \
                mock.patch.object(vs.time, "monotonic", fake_monotonic), \
                mock.patch.object(vs.time, "sleep", fake_sleep):
            ok = vs.ia_confirms("item", "v.mp4", timeout_min=2, expected_size=100)

        self.assertTrue(ok)
        self.assertEqual(sleeps, [15, 30])

        # Timeout test: no trailing sleep past deadline!
        now[0] = 2000.0
        sleeps.clear()
        with mock.patch.object(vs, "http_json", lambda *a, **k: {"files": []}), \
                mock.patch.object(vs.time, "monotonic", fake_monotonic), \
                mock.patch.object(vs.time, "sleep", fake_sleep):
            ok = vs.ia_confirms("item", "missing.mp4", timeout_min=1, expected_size=100)

        self.assertFalse(ok)
        # 15 + 30 + remaining 15 = 60s total, then returns False without extra sleep
        self.assertEqual(sleeps, [15, 30, 15.0])
        self.assertEqual(now[0], 2060.0)


class TestIaUpload(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.video = Path(self.tmp.name) / "[10-01-26] ch - my vid.mp4"
        self.video.write_bytes(b"a" * 4096)

    def test_curl_upload_passes_auth_only_on_stdin_and_sets_flags(self):
        ia_ini = Path(self.tmp.name) / "ia.ini"
        ia_ini.write_text("[s3]\naccess = MY_ACCESS_KEY\nsecret = MY_SUPER_SECRET\n", encoding="utf-8")
        cfg = make_cfg(self.tmp.name, noDerive=True, curlExe="/usr/bin/curl")
        seen = {}

        def fake_run(cmd, timeout, stdin_bytes=None):
            seen["cmd"] = cmd
            seen["timeout"] = timeout
            seen["stdin"] = stdin_bytes.decode("utf-8") if stdin_bytes else ""
            return 0, [], [], False

        with mock.patch.dict(os.environ, {"IA_CONFIG_FILE": str(ia_ini)}), \
                mock.patch.object(vs, "_run_bounded_command", fake_run):
            ok = vs.ia_upload("MyItem", self.video, cfg)

        self.assertTrue(ok)
        cmd_str = " ".join(seen["cmd"])
        # Credentials MUST NEVER appear on argv!
        self.assertNotIn("MY_ACCESS_KEY", cmd_str)
        self.assertNotIn("MY_SUPER_SECRET", cmd_str)
        self.assertNotIn("Authorization", cmd_str)
        # Credentials and headers ARE in stdin for -K -
        self.assertIn("-K", seen["cmd"])
        self.assertIn("Authorization: LOW MY_ACCESS_KEY:MY_SUPER_SECRET", seen["stdin"])
        self.assertIn("x-archive-size-hint: 4096", seen["stdin"])
        self.assertIn("x-archive-queue-derive: 0", seen["stdin"])
        self.assertIn("--globoff", seen["cmd"])
        self.assertIn("--upload-file", seen["cmd"])
        self.assertIn("--http1.1", seen["cmd"])
        self.assertIn("--speed-limit", seen["cmd"])
        self.assertIn("--retry-all-errors", seen["cmd"])
        self.assertIn("--fail-with-body", seen["cmd"])
        self.assertTrue(seen["cmd"][-1].startswith("https://s3.us.archive.org/MyItem/"))
        self.assertIn("%5B10-01-26%5D", seen["cmd"][-1])
        self.assertEqual(seen["timeout"], 1800)

    def test_ia_cli_fallback_when_engine_ia_or_no_keys(self):
        cfg = make_cfg(self.tmp.name, uploadEngine="ia", noDerive=True)
        seen = {}

        def fake_run(cmd, timeout, stdin_bytes=None):
            seen["cmd"] = cmd
            seen["stdin"] = stdin_bytes
            return 0, [], [], False

        with mock.patch.object(vs, "_run_bounded_command", fake_run):
            ok = vs.ia_upload("MyItem", self.video, cfg)

        self.assertTrue(ok)
        self.assertIsNone(seen["stdin"])
        self.assertEqual(seen["cmd"][:4], ["ia", "upload", "MyItem", str(self.video)])
        self.assertIn("--retries=10", seen["cmd"])
        self.assertIn("--retries-sleep=30", seen["cmd"])
        self.assertIn("--size-hint=4096", seen["cmd"])
        self.assertIn("--no-derive", seen["cmd"])

    def test_upload_timeout_returns_false(self):
        cfg = make_cfg(self.tmp.name, uploadEngine="ia")
        with mock.patch.object(vs, "_run_bounded_command", lambda *a, **k: (-1, [], [], True)):
            self.assertFalse(vs.ia_upload("MyItem", self.video, cfg))


class TestDownloadAndRemux(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name) / "work"
        self.work.mkdir()

    def test_moov_size_and_fallback_to_faststart(self):
        cfg = make_cfg(self.tmp.name)
        out_path = self.work / "test.mp4"
        seen_cmds = []

        def fake_pipe(sl, ff, tmp, work, c, stop_event=None):
            seen_cmds.append((sl, ff))
            if len(seen_cmds) == 1:
                return 0, 1, [], ["Error setting option moov_size: too small"], None
            tmp.write_bytes(b"mp4data")
            return 0, 0, [], [], None

        with mock.patch.object(vs, "_run_download_pipe", fake_pipe):
            ok = vs.download_and_remux(make_vod("10", "t", seconds=7200), out_path, cfg, token="tok")

        self.assertTrue(ok)
        self.assertTrue(out_path.exists())
        self.assertEqual(len(seen_cmds), 2)
        # Streamlink flags present
        sl0 = seen_cmds[0][0]
        self.assertIn("--stream-segment-threads", sl0)
        self.assertIn("--ringbuffer-size", sl0)
        self.assertIn("--stream-timeout", sl0)
        self.assertIn("--stream-segment-attempts", sl0)
        # First ffmpeg attempt uses -moov_size, second falls back to +faststart
        self.assertIn("-moov_size", seen_cmds[0][1])
        self.assertIn(str(7200 * 2048), seen_cmds[0][1])
        self.assertIn("+faststart", seen_cmds[1][1])
        # Auth file was created atomically with token
        auth_file = Path(cfg["streamlinkAuthFile"])
        self.assertTrue(auth_file.exists())
        self.assertIn("OAuth tok", auth_file.read_text(encoding="utf-8"))

    def test_dry_run_does_not_write_auth_or_delete_part(self):
        cfg = make_cfg(self.tmp.name)
        out_path = self.work / "test.mp4"
        part = out_path.with_suffix(".part.mp4")
        part.write_bytes(b"keep-me")
        ok = vs.download_and_remux(make_vod("11", "t"), out_path, cfg, token="tok", dry_run=True)
        self.assertFalse(ok)
        self.assertTrue(part.exists())
        self.assertFalse(Path(cfg["streamlinkAuthFile"]).exists())

    def test_watchdog_aborts_on_stall_and_reaps_processes(self):
        cfg = make_cfg(self.tmp.name, stallMinutes=0.001, watchdogIntervalSeconds=0.05)
        tmp_mp4 = self.work / "stall.part.mp4"
        # Spawn real tiny python sleep subprocesses to exercise full Popen + watchdog + cleanup
        sleeper = [sys.executable, "-c", "import time; time.sleep(30)"]
        with mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            p1_rc, p2_rc, sl_l, ff_l, aborted = vs._run_download_pipe(
                sleeper, sleeper, tmp_mp4, self.work, cfg
            )
        self.assertIsNotNone(aborted)
        self.assertIn("stalled", aborted)

    def test_watchdog_aborts_on_recording_low_disk_and_stop_event(self):
        cfg = make_cfg(self.tmp.name, stallMinutes=10, reserveGB=2, watchdogIntervalSeconds=0.05)
        tmp_mp4 = self.work / "abort.part.mp4"
        sleeper = [sys.executable, "-c", "import time; time.sleep(30)"]

        with mock.patch.object(vs, "recording_in_progress", lambda c: True), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            _, _, _, _, aborted = vs._run_download_pipe(sleeper, sleeper, tmp_mp4, self.work, cfg)
        self.assertIn("live recording", aborted)

        with mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 0.5):
            _, _, _, _, aborted = vs._run_download_pipe(sleeper, sleeper, tmp_mp4, self.work, cfg)
        self.assertIn("low disk", aborted)

        ev = threading.Event()
        ev.set()
        with mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            _, _, _, _, aborted = vs._run_download_pipe(sleeper, sleeper, tmp_mp4, self.work, cfg, stop_event=ev)
        self.assertIn("shutdown", aborted)

    def test_auth_failure_does_not_burn_attempts(self):
        ch = make_channel(self.work, needsAuth=True)
        cfg = make_cfg(self.tmp.name)

        def fake_pipe(sl, ff, tmp, work, c, stop_event=None):
            return 1, 0, ["error: 401 Client Error: Unauthorized for url"], [], None

        state = {}
        errors = []
        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("701", "sub1"), make_vod("702", "sub2")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "_run_download_pipe", fake_pipe), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            vs.sync_channel("feefu", ch, cfg, state, False, errors)

        self.assertNotIn("701", state)
        self.assertNotIn("702", state)
        self.assertEqual(len(errors), 1)
        self.assertIn("auth failed", errors[0])


class TestBugFixesAndEdgeCases(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = Path(self.tmp.name) / "work"
        self.work.mkdir()

    def test_safe_filename_control_chars_utf8_bytes_and_trailing_dots(self):
        # Control chars stripped
        self.assertEqual(vs.safe_filename("a\x00\x07\x1f\x7fb"), "ab")
        # Multi-byte UTF-8 truncated cleanly to <= 200 bytes
        cjk = "あ" * 100  # 300 UTF-8 bytes
        out = vs.safe_filename(cjk)
        self.assertLessEqual(len(out.encode("utf-8")), 200)
        self.assertEqual(out, "あ" * 66)
        # Trailing spaces and dots stripped AFTER truncation
        tricky = ("a" * 197) + " ... extra"
        out2 = vs.safe_filename(tricky)
        self.assertEqual(out2, "a" * 197)

    def test_same_day_same_title_collision_appends_counter(self):
        taken = {"[10-01-26] feefu - chill.mp4"}
        n1 = vs.pick_filename("10-01-26", "feefu", "chill", taken)
        self.assertEqual(n1, "[10-01-26](2) feefu - chill.mp4")
        taken.add(n1.lower())
        n2 = vs.pick_filename("10-01-26", "feefu", "chill", taken)
        self.assertEqual(n2, "[10-01-26](3) feefu - chill.mp4")
        # parse_filename parses (2) cleanly
        parsed = vs.parse_filename(n1)
        self.assertEqual(parsed[1], "feefu - chill")

    def test_is_live_fails_closed_and_protects_streams_over_24h(self):
        with mock.patch.object(vs, "gql", lambda *a, **k: {"errors": [{"message": "err"}], "data": None}):
            self.assertTrue(vs.is_live("feefu"))
        with mock.patch.object(vs, "gql", lambda *a, **k: {"data": {"user": None}}):
            self.assertTrue(vs.is_live("feefu"))
        with mock.patch.object(vs, "gql", mock.Mock(side_effect=OSError("net down"))):
            self.assertTrue(vs.is_live("feefu"))

        # Stream started 30 hours ago while STILL live must still be skipped!
        ch = make_channel(self.work)
        cfg = make_cfg(self.tmp.name)
        long_live_vod = make_vod("888", "30h subathon", hours_old=30)
        uploads = []
        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [long_live_vod]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: True), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "ia_upload", lambda *a: uploads.append(a) or True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False):
            vs.sync_channel("feefu", ch, cfg, {}, False, [])
        self.assertEqual(uploads, [])

    def test_twitch_vods_only_drops_category_on_schema_error_and_handles_null_nodes(self):
        # Generic data: None error must NOT drop category
        calls = []

        def fake_gql(q, v, t=None):
            calls.append(q)
            if len(calls) == 1:
                return {"errors": [{"message": "internal server error"}], "data": None}
            return {
                "data": {
                    "user": {
                        "videos": {
                            "edges": [
                                None,
                                {"node": None},
                                {"node": {"id": "bad", "title": "x", "publishedAt": None}},
                                {"node": {"id": "1", "title": "ok", "publishedAt": "2026-01-01T00:00:00Z",
                                          "lengthSeconds": 100, "game": {"name": "ASMR"}}},
                            ]
                        }
                    }
                }
            }

        with mock.patch.object(vs, "gql", fake_gql), mock.patch.object(vs.time, "sleep", lambda s: None):
            out = vs.twitch_vods("smizzles", with_category=True, tries=2)
        self.assertTrue(all("game{name}" in q for q in calls))
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["id"], "1")

        # Schema error works even when tries=1!
        seen = []

        def fake_gql_schema(q, v, t=None):
            seen.append(q)
            if "game" in q:
                return {"errors": [{"message": "Cannot query field game on type Video"}], "data": None}
            return {"data": {"user": {"videos": {"edges": [
                {"node": {"id": "2", "title": "ok", "publishedAt": "2026-01-01T00:00:00Z", "lengthSeconds": 60}}
            ]}}}}

        with mock.patch.object(vs, "gql", fake_gql_schema):
            out2 = vs.twitch_vods("smizzles", with_category=True, tries=1)
        self.assertEqual(len(seen), 2)
        self.assertEqual(out2[0]["id"], "2")

    def test_claim_vod_timezone_unclaimed_preference_duration_and_cjk(self):
        tz = ZoneInfo("America/Mexico_City")
        # 2026-10-02T03:00:00Z is still 2026-10-01 in America/Mexico_City (UTC-6)
        pub = datetime(2026, 10, 2, 3, 0, 0, tzinfo=timezone.utc)
        v1 = {"id": "1", "title": "cozy whispers", "published": pub, "seconds": 3600.0}
        v2 = {"id": "2", "title": "cozy whispers", "published": pub, "seconds": 3600.0}
        # Prefers unclaimed v2 over already-archived v1
        vid = vs.claim_vod([v1, v2], "feefu - cozy whispers", datetime(2026, 10, 1).date(),
                           3600.0, "feefu", tz=tz, state={"1": "archived"})
        self.assertEqual(vid, "2")

        # Duration sanity rejects 10-min file matching 5-hour VOD
        v_long = {"id": "3", "title": "marathon stream", "published": pub, "seconds": 18000.0}
        self.assertIsNone(vs.claim_vod([v_long], "feefu - marathon stream",
                                       datetime(2026, 10, 1).date(), 600.0, "feefu", tz=tz))

        # CJK / emoji-only title matches via exact normalized fallback
        v_cjk = {"id": "4", "title": "雑談🌙✨", "published": pub, "seconds": 1800.0}
        self.assertEqual(
            vs.claim_vod([v_cjk], "feefu - 雑談🌙✨", datetime(2026, 10, 1).date(), 1800.0, "feefu", tz=tz),
            "4",
        )

    def test_recall_destination_strips_channel_prefix(self):
        ch = {
            "channel": "asmr_queen",
            "collections": {"asmr": "AQ-ASMR", "gaming": "AQ-GAME"},
            "defaultItemId": "AQ-ASMR",
            "routing": {
                "asmrCollection": "asmr",
                "varietyCollection": "gaming",
                "asmrCategories": ["ASMR"],
                "asmrTitleKeywords": ["asmr"],
            },
        }
        p = self.work / "[10-01-26] asmr_queen - Elden Ring.mp4"
        item, _ = vs.recall_destination(ch, p)
        self.assertEqual(item, "AQ-GAME")

    def test_dry_run_is_completely_side_effect_free(self):
        missing_work = Path(self.tmp.name) / "nonexistent_work"
        # Also test with an existing workdir full of leftovers
        (self.work / "partial.part.mp4").write_bytes(b"123")
        (self.work / "orphan.mp4.dest").write_text("FeefuASMR-2026\n", encoding="utf-8")
        (self.work / "zero.mp4").write_bytes(b"")
        (self.work / "[10-01-26] feefu - left.mp4").write_bytes(b"12345")

        cfg = make_cfg(self.tmp.name)
        ch = make_channel(self.work, vercelDeployHook="https://hooks.test/x")
        hooks = []
        uploads = []
        state = {"100": "uploaded:2026-01-01T00:00:00+00:00"}
        orig_state = dict(state)

        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("100", "old"), make_vod("101", "new")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: [("[10-01-26] feefu - old.mp4", 3600.0)]), \
                mock.patch.object(vs, "ia_file_sizes", lambda item: {}), \
                mock.patch.object(vs, "ia_upload", lambda *a: uploads.append(a) or True), \
                mock.patch.object(vs, "fire_hook", lambda *a: hooks.append(a)), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            vs.sync_channel("feefu", ch, cfg, state, dry_run=True, errors=[])

            # Nonexistent workDir must NOT be created in dry-run!
            ch2 = make_channel(missing_work)
            vs.sync_channel("feefu", ch2, cfg, {}, dry_run=True, errors=[])

        self.assertFalse(missing_work.exists())
        self.assertEqual(state, orig_state)
        self.assertEqual(hooks, [])
        self.assertEqual(uploads, [])
        self.assertTrue((self.work / "partial.part.mp4").exists())
        self.assertTrue((self.work / "orphan.mp4.dest").exists())
        self.assertTrue((self.work / "zero.mp4").exists())
        self.assertFalse((Path(cfg["stateDir"]) / "discovery-ledger.jsonl").exists())

    def test_skip_redownload_when_target_exists_and_stop_on_upload_fail(self):
        ch = make_channel(self.work)
        cfg = make_cfg(self.tmp.name)
        v1 = make_vod("1", "First VOD")
        v2 = make_vod("2", "Second VOD")
        stamp = vs.local_stamp(cfg, v1["published"])
        preexisting = self.work / (vs.safe_filename(f"[{stamp}] feefu - First VOD") + ".mp4")
        preexisting.write_bytes(b"already-downloaded-bytes")

        downloaded = []
        uploaded = []

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            downloaded.append(v["id"])
            out_path.write_bytes(b"dl")
            return True

        def fake_up(item, path, c):
            uploaded.append(path.name)
            return False  # fail upload on v1 -> must NOT download v2!

        with mock.patch.object(vs, "reconcile_workdir", lambda *a, **k: False), \
                mock.patch.object(vs, "twitch_vods", lambda *a, **k: [v1, v2]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", fake_up), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            errors = []
            vs.sync_channel("feefu", ch, cfg, {}, False, errors)

        self.assertEqual(downloaded, [])  # v1 skipped re-download, v2 stopped after v1 upload fail!
        self.assertEqual(uploaded, [preexisting.name])
        self.assertIn("upload of VOD 1 failed", errors)

    def test_low_disk_skips_oversized_vod_without_starving_smaller_vod(self):
        ch = make_channel(self.work)
        cfg = make_cfg(self.tmp.name, reserveGB=2)
        huge = make_vod("1", "Huge 6h", seconds=6 * 3600)    # needs ~23 GB
        small = make_vod("2", "Short 1h", seconds=3600)      # needs ~5.5 GB
        uploaded = []

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            out_path.write_bytes(b"small-data")
            return True

        fake_usage = mock.Mock(total=50 * vs.GB, free=10 * vs.GB)
        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [huge, small]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", lambda item, p, c: uploaded.append(p.name) or True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 10.0), \
                mock.patch.object(vs.shutil, "disk_usage", lambda p: fake_usage):
            errors = []
            res = vs.sync_channel("feefu", ch, cfg, {}, False, errors)

        self.assertEqual(res, 1)
        self.assertEqual(len(uploaded), 1)
        self.assertIn("Short 1h", uploaded[0])

    def test_reconcile_workdir_zero_byte_orphan_dest_no_loop_and_hook(self):
        ch = make_channel(self.work, deleteAfterUpload=False, vercelDeployHook="https://hooks.test/rec")
        cfg = make_cfg(self.tmp.name)
        (self.work / "empty.mp4").write_bytes(b"")
        (self.work / "orphan.mp4.dest").write_text("FeefuASMR-2026\n", encoding="utf-8")
        real = self.work / "[10-01-26] feefu - leftover.mp4"
        real.write_bytes(b"1234567890")

        uploads = []
        hooks = []
        state = {}

        # Pass 1: upload succeeds but not yet confirmed -> tracked in state, no delete
        with mock.patch.object(vs, "ia_file_sizes", lambda item: {}), \
                mock.patch.object(vs, "ia_upload", lambda item, p, c: uploads.append(p.name) or True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: False), \
                mock.patch.object(vs, "fire_hook", lambda u, r: hooks.append((u, r))), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False):
            vs.reconcile_workdir(ch, cfg, [], state=state)

        self.assertFalse((self.work / "empty.mp4").exists())
        self.assertFalse((self.work / "orphan.mp4.dest").exists())
        self.assertEqual(uploads, [real.name])
        self.assertEqual(hooks, [])

        # Pass 2: still not listed on IA -> MUST NOT re-upload loop!
        uploads.clear()
        with mock.patch.object(vs, "ia_file_sizes", lambda item: {}), \
                mock.patch.object(vs, "ia_upload", lambda item, p, c: uploads.append(p.name) or True), \
                mock.patch.object(vs, "fire_hook", lambda u, r: hooks.append((u, r))), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False):
            vs.reconcile_workdir(ch, cfg, [], state=state)
        self.assertEqual(uploads, [])

        # Pass 3: now listed on IA with matching size -> fires deploy hook, respects deleteAfterUpload=False!
        with mock.patch.object(vs, "ia_file_sizes", lambda item: {real.name: 10}), \
                mock.patch.object(vs, "fire_hook", lambda u, r: hooks.append((u, r))), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False):
            vs.reconcile_workdir(ch, cfg, [], state=state)
        self.assertTrue(real.exists())
        self.assertEqual(len(hooks), 1)
        self.assertEqual(state, {})

    def test_malformed_uploaded_timestamp_and_routing_null_safety(self):
        self.assertIsNone(vs._parse_uploaded_age_hours("uploaded:not-a-timestamp"))
        bad_ch = {"channel": "x", "defaultItemId": "D", "routing": "bad"}
        self.assertIsNotNone(vs.routing_problem(bad_ch))
        self.assertEqual(vs.route_item(bad_ch, "t", None), ("D", "default"))

        null_kw_ch = {
            "channel": "x", "defaultItemId": "D",
            "collections": {"a": "A", "v": "V"},
            "routing": {"asmrCollection": "a", "varietyCollection": "v",
                        "asmrCategories": None, "asmrTitleKeywords": None},
        }
        self.assertEqual(vs.route_item(null_kw_ch, "ASMR", "ASMR")[0], "V")

    def test_discovery_ledger_records_all_events(self):
        ch = make_channel(self.work)
        cfg = make_cfg(self.tmp.name)

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            out_path.write_bytes(b"bytes")
            return True

        with mock.patch.object(vs, "twitch_vods", lambda *a, **k: [make_vod("555", "Ledger Test")]), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", lambda *a, **k: True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0):
            vs.sync_channel("feefu", ch, cfg, {}, False, [])

        ledger_path = Path(cfg["stateDir"]) / "discovery-ledger.jsonl"
        lines = [json.loads(line) for line in ledger_path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([r["event"] for r in lines], ["download_started", "upload_accepted", "published"])
        for rec in lines:
            for k in ("channel", "vodId", "stamp", "publishedAt", "iaItem", "videoFile", "ts"):
                self.assertIn(k, rec)


class TestMainTwoPhaseAndContracts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def test_unknown_channel_exits_2(self):
        cfg = make_cfg(self.tmp.name, channels={"a": make_channel(Path(self.tmp.name) / "a")})
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once", "--channel", "nope"]):
            self.assertEqual(vs.main(), 2)

    def test_overlapping_process_lock_exits_0_without_touching_state(self):
        cfg = make_cfg(self.tmp.name, channels={"a": make_channel(Path(self.tmp.name) / "a")})
        state_file = Path(cfg["stateDir"]) / "vodsync.json"
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "_acquire_process_lock", lambda c: None), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once"]):
            self.assertEqual(vs.main(), 0)
        self.assertFalse(state_file.exists())

    def test_non_dict_prev_vodsync_json_handled_safely(self):
        cfg = make_cfg(self.tmp.name, channels={"a": make_channel(Path(self.tmp.name) / "a")})
        state_dir = Path(cfg["stateDir"])
        state_dir.mkdir(parents=True)
        (state_dir / "vodsync.json").write_text('["bad", "shape"]', encoding="utf-8")
        ledger = Path(self.tmp.name) / "synced-vods.json"
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "STATE_PATH", ledger), \
                mock.patch.object(vs, "twitch_vods", lambda *a, **k: []), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once"]):
            self.assertEqual(vs.main(), 0)
        status = json.loads((state_dir / "vodsync.json").read_text(encoding="utf-8"))
        self.assertTrue(status["ok"])
        self.assertFalse(status["running"])

    def test_channel_flag_merges_into_carried_and_recomputes_ok(self):
        w_a = Path(self.tmp.name) / "a"
        w_b = Path(self.tmp.name) / "b"
        cfg = make_cfg(self.tmp.name, channels={
            "a": make_channel(w_a, channel="a", item="ItemA"),
            "b": make_channel(w_b, channel="b", item="ItemB"),
        })
        state_dir = Path(cfg["stateDir"])
        state_dir.mkdir(parents=True)
        # Previous full pass had channel "a" failing
        (state_dir / "vodsync.json").write_text(json.dumps({
            "finishedAt": "2026-01-01T00:00:00+00:00",
            "ok": False,
            "channels": {
                "a": {"ok": False, "error": "still broken", "newVods": 0},
                "b": {"ok": True, "error": None, "newVods": 0},
            },
        }), encoding="utf-8")

        ledger = Path(self.tmp.name) / "synced-vods.json"
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "STATE_PATH", ledger), \
                mock.patch.object(vs, "twitch_vods", lambda *a, **k: []), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once", "--channel", "b"]):
            rc = vs.main()

        self.assertEqual(rc, 0)
        status = json.loads((state_dir / "vodsync.json").read_text(encoding="utf-8"))
        self.assertFalse(status["running"])
        # Overall ok stays False because carried channel "a" is still failing!
        self.assertFalse(status["ok"])
        self.assertIn("a", status["channels"])
        self.assertIn("b", status["channels"])
        self.assertFalse(status["channels"]["a"]["ok"])

    def test_finally_clears_running_on_crash(self):
        w_a = Path(self.tmp.name) / "a"
        cfg = make_cfg(self.tmp.name, channels={"a": make_channel(w_a, channel="a", item="ItemA")})
        ledger = Path(self.tmp.name) / "synced-vods.json"

        def boom(*a, **k):
            raise KeyboardInterrupt("simulated SIGINT")

        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "STATE_PATH", ledger), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "_prepare_channel", boom), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once"]):
            with self.assertRaises(KeyboardInterrupt):
                vs.main()

        status = json.loads((Path(cfg["stateDir"]) / "vodsync.json").read_text(encoding="utf-8"))
        self.assertFalse(status["running"])

    def test_two_phase_round_robin_and_chat_auto_journal_contract(self):
        """
        Verify:
        1) Phase 1 runs across ALL channels before Phase 2 starts downloading.
        2) Phase 2 downloads round-robin (1 VOD per channel per round).
        3) Emitted log lines parse cleanly in BOTH smizzles and kukuroneko chat_auto.py!
        """
        w_smiz = Path(self.tmp.name) / "smiz"
        w_kuku = Path(self.tmp.name) / "kuku"
        smiz_ch = make_channel(
            w_smiz, channel="smizzles", item="smizzlesasmrVODS26", needsAuth=True,
            collections={"asmr": "smizzlesasmrVODS26", "gaming": "SmizzlesGaming26"},
            routing={
                "asmrCollection": "asmr", "varietyCollection": "gaming",
                "asmrCategories": ["ASMR"], "asmrTitleKeywords": ["asmr"],
            },
        )
        kuku_ch = make_channel(w_kuku, channel="kukuroneko", item="kukuroneko-vods-2026")
        cfg = make_cfg(self.tmp.name, channels={"smizzles": smiz_ch, "kukuroneko": kuku_ch})

        base_time = datetime(2026, 11, 10, 20, 0, 0, tzinfo=timezone.utc)
        vods_by_login = {
            "smizzles": [
                {"id": "1001", "title": "ASMR whispers", "published": base_time, "seconds": 3600.0, "category": "ASMR"},
                {"id": "1002", "title": "Elden Ring", "published": base_time + timedelta(days=1), "seconds": 3600.0, "category": "Elden Ring"},
            ],
            "kukuroneko": [
                {"id": "2001", "title": "Cozy Stream 1", "published": base_time, "seconds": 3600.0},
                {"id": "2002", "title": "Cozy Stream 2", "published": base_time + timedelta(days=1), "seconds": 3600.0},
            ],
        }

        order = []

        def fake_vods(login, token=None, tries=4, with_category=False):
            order.append(("phase1", login))
            return copy.deepcopy(vods_by_login[login])

        def fake_dl(v, out_path, c, token=None, dry_run=False):
            order.append(("download", v["id"]))
            vs.log.info("    downloading + remuxing -> %s", out_path.name)
            out_path.write_bytes(b"video")
            return True

        # Capture formatted log lines exactly as vodsync logs them to systemd journal
        captured = []

        class CaptureHandler(logging.Handler):
            def emit(self, record):
                captured.append(self.format(record))

        handler = CaptureHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"))
        vs.log.addHandler(handler)
        vs.log.setLevel(logging.INFO)
        self.addCleanup(vs.log.removeHandler, handler)

        ledger = Path(self.tmp.name) / "synced-vods.json"
        with mock.patch.object(vs, "load_config", lambda: cfg), \
                mock.patch.object(vs, "STATE_PATH", ledger), \
                mock.patch.object(vs, "twitch_vods", fake_vods), \
                mock.patch.object(vs, "is_live", lambda *a, **k: False), \
                mock.patch.object(vs, "ia_files", lambda item: []), \
                mock.patch.object(vs, "download_and_remux", fake_dl), \
                mock.patch.object(vs, "ia_upload", lambda *a, **k: True), \
                mock.patch.object(vs, "ia_confirms", lambda *a, **k: True), \
                mock.patch.object(vs, "recording_in_progress", lambda c: False), \
                mock.patch.object(vs, "free_gb", lambda p: 100.0), \
                mock.patch.object(sys, "argv", ["vodsync.py", "--once"]):
            rc = vs.main()

        self.assertEqual(rc, 0)
        # Phase 1 completed for BOTH channels before ANY download started,
        # and Phase 2 alternated smizzles -> kukuroneko -> smizzles -> kukuroneko!
        self.assertEqual(order, [
            ("phase1", "smizzles"),
            ("phase1", "kukuroneko"),
            ("download", "1001"),
            ("download", "2001"),
            ("download", "1002"),
            ("download", "2002"),
        ])

        # Verify chat/chat_auto.py (Smizzles) parses the exact emitted journal lines!
        records = [{"_SYSTEMD_INVOCATION_ID": "inv-1", "MESSAGE": msg} for msg in captured]
        smiz_chat_dir = str(ROOT / "chat")
        sys.path.insert(0, smiz_chat_dir)
        try:
            smiz_spec = importlib.util.spec_from_file_location("smiz_chat_auto", ROOT / "chat" / "chat_auto.py")
            smiz_mod = importlib.util.module_from_spec(smiz_spec)
            smiz_spec.loader.exec_module(smiz_mod)
            smiz_entries = smiz_mod.derive_entries(records)
        finally:
            sys.path.remove(smiz_chat_dir)

        by_id = {e["twitchVodId"]: e for e in smiz_entries}
        self.assertEqual(set(by_id.keys()), {"1001", "1002"})
        self.assertEqual(by_id["1001"]["iaItem"], "smizzlesasmrVODS26")
        self.assertEqual(by_id["1002"]["iaItem"], "SmizzlesGaming26")

        # Verify chat-kukuroneko/chat_auto.py parses the exact emitted journal lines!
        # Purge cached helper module names before loading kukuroneko's copies
        for m in ("chat_job", "chat_sync", "forward_only"):
            sys.modules.pop(m, None)
        kuku_chat_dir = str(ROOT / "chat-kukuroneko")
        sys.path.insert(0, kuku_chat_dir)
        try:
            kuku_spec = importlib.util.spec_from_file_location("kuku_chat_auto", ROOT / "chat-kukuroneko" / "chat_auto.py")
            kuku_mod = importlib.util.module_from_spec(kuku_spec)
            kuku_spec.loader.exec_module(kuku_mod)
            policy = kuku_mod.Policy(
                items={"kukuroneko-vods-2026"},
                tz=ZoneInfo("America/Mexico_City"),
                watermark=datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc),
                channel="kukuroneko",
            )
            kuku_entries = kuku_mod.derive_entries(records, policy)
        finally:
            sys.path.remove(kuku_chat_dir)

        kuku_by_id = {e["twitchVodId"]: e for e in kuku_entries}
        self.assertEqual(set(kuku_by_id.keys()), {"2001", "2002"})
        self.assertEqual(kuku_by_id["2001"]["iaItem"], "kukuroneko-vods-2026")
        self.assertEqual(kuku_by_id["2002"]["iaItem"], "kukuroneko-vods-2026")

    def test_vodrec_module_api_contract(self):
        required = [
            "GB", "load_config", "gql", "ia_files", "ia_file_sizes", "ia_upload",
            "ia_confirms", "fire_hook", "safe_filename", "free_gb", "utc_iso",
            "write_state", "recording_in_progress",
        ]
        for attr in required:
            self.assertTrue(hasattr(vs, attr), f"missing vodrec contract symbol: {attr}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
