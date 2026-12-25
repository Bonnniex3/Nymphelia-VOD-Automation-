#!/usr/bin/env python3
"""
Comprehensive unit tests for vodrec.py fixes and optimizations.

Runs fully offline with zero real network calls or real subprocesses, on both
Windows (Python 3.10+, without fcntl) and Linux (with fcntl).
"""

import collections
import io
import json
import logging
import os
import queue
import signal
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# On Windows, vodsync.py may import fcntl unconditionally if not guarded yet.
# Stub fcntl only for importing vodsync, then remove so vodrec sees real platform fcntl.
_installed_fcntl_stub = False
try:
    import vodsync
except ModuleNotFoundError as _exc:
    if _exc.name == "fcntl":
        _stub = types.ModuleType("fcntl")
        _stub.LOCK_EX = 2
        _stub.LOCK_NB = 4
        _stub.LOCK_UN = 8
        _stub.flock = lambda fd, op: None
        sys.modules["fcntl"] = _stub
        _installed_fcntl_stub = True
        import vodsync
    else:
        raise

if _installed_fcntl_stub:
    sys.modules.pop("fcntl", None)

import vodrec  # noqa: E402


def make_cfg(tmp_dir, **overrides):
    base = {
        "stateDir": str(Path(tmp_dir) / "state"),
        "lockFile": str(Path(tmp_dir) / ".recording.lock"),
        "streamlinkAuthFile": str(Path(tmp_dir) / ".streamlink-auth"),
        "streamlinkExe": "streamlink",
        "ffmpegExe": "ffmpeg",
        "iaExe": "ia",
        "timezone": "America/Mexico_City",
        "reserveGB": 2,
        "diskResumeGB": 5,
        "quality": "best",
        "channels": {},
    }
    base.update(overrides)
    return base


def make_ch(tmp_dir, **overrides):
    work = Path(tmp_dir) / "work"
    work.mkdir(parents=True, exist_ok=True)
    base = {
        "channel": "nyaphelia",
        "liveRecord": True,
        "syncFromTwitch": False,
        "needsAuth": False,
        "workDir": str(work),
        "defaultItemId": "NyapheliaVODS",
        "deleteAfterUpload": True,
        "vercelDeployHook": "https://example.invalid/hook",
    }
    base.update(overrides)
    return base


class FakeProc:
    """Minimal fake Popen object for deterministic lifecycle & _drain tests."""

    def __init__(self, returncode=0, stderr_lines=(), wait_behavior=None,
                 terminate_sets_rc=-15, kill_sets_rc=-9, stay_alive=False):
        self.returncode = None if stay_alive else returncode
        self.stdin = io.BytesIO()
        self.stdout = io.BytesIO()
        raw_err = "".join(f"{line}\n" for line in stderr_lines).encode("utf-8")
        self.stderr = io.BytesIO(raw_err)
        self._wait_behavior = wait_behavior
        self._terminate_sets_rc = terminate_sets_rc
        self._kill_sets_rc = kill_sets_rc
        self.terminated = 0
        self.killed = 0
        self.wait_timeouts = []
        self._exit_event = threading.Event()
        if not stay_alive:
            self._exit_event.set()

    def poll(self):
        return self.returncode

    def terminate(self):
        self.terminated += 1
        if self._terminate_sets_rc is not None:
            self.returncode = self._terminate_sets_rc
            self._exit_event.set()

    def kill(self):
        self.killed += 1
        if self._kill_sets_rc is not None:
            self.returncode = self._kill_sets_rc
            self._exit_event.set()

    def wait(self, timeout=None):
        self.wait_timeouts.append(timeout)
        if self._wait_behavior is not None:
            return self._wait_behavior(self, timeout)
        if self.returncode is not None:
            return self.returncode
        if timeout is None:
            self._exit_event.wait()
            return self.returncode
        if self._exit_event.wait(timeout=timeout):
            return self.returncode
        raise subprocess.TimeoutExpired(cmd="fake", timeout=timeout)


class BaseVodrecTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cfg = make_cfg(self.tmp.name)
        self.ch = make_ch(self.tmp.name)
        self.work = Path(self.ch["workDir"])
        self.state_dir = Path(self.cfg["stateDir"])
        self.state_dir.mkdir(parents=True, exist_ok=True)
        boom = mock.Mock(side_effect=AssertionError("real network/subprocess forbidden in tests"))
        for target in ("urllib.request.urlopen", "subprocess.Popen", "subprocess.run"):
            p = mock.patch(target, boom)
            p.start()
            self.addCleanup(p.stop)


# --------------------------------------------------------------------------
# 1 & 2. Signal handler & stop_event responsiveness
# --------------------------------------------------------------------------
class TestSignalsAndStopEvent(BaseVodrecTest):
    def test_signal_handler_never_logs_and_sets_event(self):
        stop_ev = threading.Event()
        holder = [None]
        handler = vodrec.make_signal_handler(stop_ev, holder)

        with mock.patch.object(vodrec.log, "info", side_effect=AssertionError("must not log in signal handler")), \
             mock.patch.object(vodrec.log, "warning", side_effect=AssertionError("must not log in signal handler")):
            handler(signal.SIGTERM, None)

        self.assertTrue(stop_ev.is_set())
        self.assertEqual(holder[0], signal.SIGTERM)

    def test_watch_never_starts_recording_after_stop_during_live_info(self):
        stop_ev = threading.Event()
        rec_called = []

        def fake_live_info(login, token=None):
            # SIGTERM arrives while live_info is in flight
            stop_ev.set()
            return True, "Big Stream"

        with mock.patch.object(vodrec, "live_info", side_effect=fake_live_info), \
             mock.patch.object(vodrec.Recorder, "run", side_effect=lambda *a, **k: rec_called.append(1)), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]):
            vodrec.watch(self.ch, self.cfg, stop_event=stop_ev)

        self.assertEqual(rec_called, [], "must never start recording once stop_event is set")
        status_data = json.loads((self.state_dir / "vodrec-nyaphelia.json").read_text())
        self.assertEqual(status_data["detail"], "stopped")

    def test_watch_wakes_immediately_from_idle_poll_on_stop_event(self):
        stop_ev = threading.Event()
        self.ch["pollSeconds"] = 60

        def trigger_stop():
            time.sleep(0.05)
            stop_ev.set()

        t = threading.Thread(target=trigger_stop, daemon=True)
        t.start()
        t0 = time.monotonic()
        with mock.patch.object(vodrec, "live_info", return_value=(False, "offline")), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]):
            vodrec.watch(self.ch, self.cfg, stop_event=stop_ev)
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.0, "stop_event should wake poll sleep immediately")


# --------------------------------------------------------------------------
# 3. Graceful shutdown within TimeoutStopSec=180
# --------------------------------------------------------------------------
class TestGracefulShutdown(BaseVodrecTest):
    def test_shutdown_renames_part_without_enqueueing_and_writes_stopped(self):
        stop_ev = threading.Event()
        uploaded = []

        def fake_run(self_rec, login, tmp, first_attempt=True, dry_run=False, tick=None):
            tmp.write_bytes(b"x" * (vodrec.MIN_KEEP_BYTES + 1024))
            stop_ev.set()
            return "stopped", tmp.stat().st_size

        with mock.patch.object(vodrec, "live_info", return_value=(True, "Cozy Stream")), \
             mock.patch.object(vodrec.Recorder, "run", fake_run), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]), \
             mock.patch.object(vodsync, "ia_upload", side_effect=lambda *a, **k: uploaded.append(a) or True):
            vodrec.watch(self.ch, self.cfg, stop_event=stop_ev)

        self.assertEqual(uploaded, [], "must not enqueue/upload newly closed part during shutdown")
        mp4s = [p for p in self.work.glob("*.mp4") if not p.name.endswith(".part.mp4")]
        self.assertEqual(len(mp4s), 1, "valid .part.mp4 must be renamed to .mp4 for next recover()")
        self.assertEqual(list(self.work.glob("*.part.mp4")), [])
        status_data = json.loads((self.state_dir / "vodrec-nyaphelia.json").read_text())
        self.assertEqual(status_data["state"], "idle")
        self.assertEqual(status_data["detail"], "stopped")

    def test_shutdown_does_not_hang_on_stuck_upload(self):
        stop_ev = threading.Event()
        release_upload = threading.Event()
        upload_started = threading.Event()
        upload_exited = threading.Event()

        leftover = self.work / "[12-19-25] nyaphelia - Stuck.mp4"
        leftover.write_bytes(b"x" * 1024)

        def stuck_upload(item_id, path, cfg):
            upload_started.set()
            try:
                release_upload.wait(timeout=10.0)
                return False
            finally:
                upload_exited.set()

        def fake_live(login, token=None):
            upload_started.wait(timeout=2.0)
            stop_ev.set()
            return False, "offline"

        t0 = time.monotonic()
        with mock.patch.object(vodrec, "SHUTDOWN_UPLOAD_WAIT_SECONDS", 0.15), \
             mock.patch.object(vodrec, "live_info", side_effect=fake_live), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]), \
             mock.patch.object(vodsync, "ia_file_sizes", return_value={}), \
             mock.patch.object(vodsync, "ia_upload", side_effect=stuck_upload):
            try:
                vodrec.watch(self.ch, self.cfg, stop_event=stop_ev)
            finally:
                release_upload.set()
                upload_exited.wait(timeout=2.0)
                time.sleep(0.05)  # allow daemon thread to finish lock.release() before Windows tmpdir cleanup
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 2.0, "shutdown must bound uploader join instead of hanging on q.join()")
        status_data = json.loads((self.state_dir / "vodrec-nyaphelia.json").read_text())
        self.assertEqual(status_data["detail"], "stopped")


# --------------------------------------------------------------------------
# 4, 5, 6, 7. _drain, ended p1 reap, crash vs clean end, stderr, cleanup
# --------------------------------------------------------------------------
class TestRecorderLifecycle(BaseVodrecTest):
    def test_drain_terminates_then_kills_stuck_streamlink_then_waits_ffmpeg(self):
        rec = vodrec.Recorder(self.cfg, self.ch)
        events = []

        def p1_wait(proc, timeout):
            events.append(("p1.wait", timeout))
            if proc.killed == 0:
                raise subprocess.TimeoutExpired("sl", timeout)
            return proc.returncode

        def p2_wait(proc, timeout):
            events.append(("p2.wait", timeout))
            proc.returncode = 0
            return 0

        p1 = FakeProc(stay_alive=True, terminate_sets_rc=None, kill_sets_rc=-9, wait_behavior=p1_wait)
        p2 = FakeProc(stay_alive=True, wait_behavior=p2_wait)

        rec._drain(p1, p2, hard=False)
        self.assertEqual(p1.terminated, 1)
        self.assertEqual(p1.killed, 1)
        self.assertEqual(p2.killed, 0)
        self.assertEqual(events, [
            ("p1.wait", vodrec.DRAIN_STREAMLINK_TIMEOUT),
            ("p1.wait", vodrec.DRAIN_KILL_TIMEOUT),
            ("p2.wait", vodrec.DRAIN_FFMPEG_TIMEOUT),
        ])

    def test_ended_does_not_hang_on_stuck_streamlink_and_marks_crashed(self):
        rec = vodrec.Recorder(self.cfg, self.ch)
        tmp = self.work / "test.part.mp4"

        def p1_wait(proc, timeout):
            if proc.killed == 0:
                raise subprocess.TimeoutExpired("sl", timeout)
            return proc.returncode

        p1 = FakeProc(
            stay_alive=True,
            terminate_sets_rc=None,
            kill_sets_rc=-9,
            stderr_lines=["error: streamlink hung on segment"],
            wait_behavior=p1_wait,
        )
        p2 = FakeProc(returncode=0, stderr_lines=[])

        procs = iter([p1, p2])
        with mock.patch("subprocess.Popen", side_effect=lambda *a, **k: next(procs)), \
             mock.patch.object(vodrec, "DRAIN_KILL_TIMEOUT", 0.05), \
             self.assertLogs("vodrec", level="WARNING") as cm:
            reason, _ = rec.run("nyaphelia", tmp)

        self.assertEqual(p1.terminated, 1)
        self.assertEqual(p1.killed, 1)
        self.assertEqual(reason, "crashed")
        self.assertTrue(any("streamlink hung on segment" in m for m in cm.output))

    def test_stderr_bounded_and_token_redacted(self):
        secret = "super-secret-oauth-token-123"
        rec = vodrec.Recorder(self.cfg, self.ch, token=secret)
        tmp = self.work / "test.part.mp4"
        long_lines = [f"line-{i} token={secret} " + ("A" * 400) for i in range(35)]
        p1 = FakeProc(returncode=1, stderr_lines=long_lines)
        p2 = FakeProc(returncode=0, stderr_lines=["ffmpeg mux error"])

        procs = iter([p1, p2])
        with mock.patch("subprocess.Popen", side_effect=lambda *a, **k: next(procs)), \
             self.assertLogs("vodrec", level="WARNING") as cm:
            reason, _ = rec.run("nyaphelia", tmp)

        self.assertEqual(reason, "crashed")
        sl_logs = [m for m in cm.output if "streamlink:" in m]
        self.assertEqual(len(sl_logs), vodrec.STDERR_TAIL_LINES)
        self.assertTrue(any("line-34" in m for m in sl_logs))
        self.assertFalse(any("line-0 " in m for m in sl_logs))
        for msg in cm.output:
            self.assertNotIn(secret, msg)

    def test_popen_ff_failure_cleans_up_p1_and_pipes(self):
        rec = vodrec.Recorder(self.cfg, self.ch)
        tmp = self.work / "test.part.mp4"
        p1 = FakeProc(stay_alive=True, kill_sets_rc=-9)

        calls = {"n": 0}

        def fake_popen(*a, **k):
            calls["n"] += 1
            if calls["n"] == 1:
                return p1
            raise OSError("ffmpeg missing")

        with mock.patch("subprocess.Popen", side_effect=fake_popen):
            with self.assertRaises(OSError):
                rec.run("nyaphelia", tmp)

        self.assertEqual(p1.killed, 1)
        self.assertTrue(p1.stdout.closed)
        self.assertTrue(p1.stderr.closed)

    def test_wait_slices_detect_stop_event_quickly(self):
        stop_ev = threading.Event()
        rec = vodrec.Recorder(self.cfg, self.ch, stop_event=stop_ev)
        tmp = self.work / "test.part.mp4"

        p1 = FakeProc(stay_alive=True, terminate_sets_rc=0)
        p2 = FakeProc(stay_alive=True, terminate_sets_rc=0)

        def p2_wait(proc, timeout):
            # Wake quickly on stop_event; verify slice timeout <= 1.0
            self.assertLessEqual(timeout, 1.0)
            stop_ev.wait(timeout=min(0.05, timeout))
            if proc.returncode is not None:
                return proc.returncode
            raise subprocess.TimeoutExpired("ff", timeout)

        def p1_term():
            p1.terminated += 1
            p1.returncode = 0
            p2.returncode = 0

        p2._wait_behavior = p2_wait
        p1.terminate = p1_term

        def fire_stop():
            time.sleep(0.08)
            stop_ev.set()

        threading.Thread(target=fire_stop, daemon=True).start()
        procs = iter([p1, p2])
        t0 = time.monotonic()
        with mock.patch("subprocess.Popen", side_effect=lambda *a, **k: next(procs)):
            reason, _ = rec.run("nyaphelia", tmp)
        elapsed = time.monotonic() - t0
        self.assertEqual(reason, "stopped")
        self.assertLess(elapsed, 2.0)

    def test_crash_rechecks_fast_and_preserves_first_false(self):
        stop_ev = threading.Event()
        first_flags = []
        live_calls = {"n": 0}

        def fake_live(login, token=None):
            live_calls["n"] += 1
            if live_calls["n"] <= 2:
                return True, "Crash Test Stream"
            return False, "Crash Test Stream"

        def fake_run(self_rec, login, tmp, first_attempt=True, dry_run=False, tick=None):
            first_flags.append(first_attempt)
            tmp.write_bytes(b"x" * (vodrec.MIN_KEEP_BYTES + 100))
            if len(first_flags) == 1:
                return "crashed", tmp.stat().st_size
            return "ended", tmp.stat().st_size

        with mock.patch.object(vodrec, "CRASH_RECHECK_SECONDS", 0.02), \
             mock.patch.object(vodrec, "live_info", side_effect=fake_live), \
             mock.patch.object(vodrec.Recorder, "run", fake_run), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]), \
             mock.patch.object(vodsync, "ia_upload", return_value=True), \
             mock.patch.object(vodsync, "ia_confirms", return_value=True), \
             mock.patch.object(vodsync, "fire_hook"):
            vodrec.watch(self.ch, self.cfg, once=True, stop_event=stop_ev)

        self.assertEqual(first_flags, [True, False], "reconnect after crash must NOT reset first=True")


# --------------------------------------------------------------------------
# 8. Upload retry queue & Archive already-received check
# --------------------------------------------------------------------------
class TestUploaderRetries(BaseVodrecTest):
    def test_uploader_retries_with_backoff_and_succeeds(self):
        stop_ev = threading.Event()
        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        f = self.work / "[12-19-25] nyaphelia - Retry.mp4"
        f.write_bytes(b"a" * 2048)

        attempts = {"n": 0}
        waits = []
        orig_wait = stop_ev.wait

        def track_wait(timeout=None):
            waits.append(timeout)
            return orig_wait(0.01)

        def flaky_upload(item_id, path, cfg):
            attempts["n"] += 1
            return attempts["n"] >= 3

        self.assertTrue(lock.acquire())
        vodrec.enqueue_upload(q, f, has_lock=True, status=status)
        q.put(None)

        with mock.patch.object(stop_ev, "wait", side_effect=track_wait), \
             mock.patch.object(vodsync, "ia_upload", side_effect=flaky_upload), \
             mock.patch.object(vodsync, "ia_file_sizes", return_value={}), \
             mock.patch.object(vodsync, "ia_confirms", return_value=True), \
             mock.patch.object(vodsync, "fire_hook"), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            vodrec.uploader(q, self.ch, self.cfg, lock, status=status, stop_event=stop_ev)

        self.assertEqual(attempts["n"], 3)
        self.assertEqual(waits, [300, 900])
        self.assertFalse(f.exists())
        self.assertEqual(status.pending, 0)
        self.assertTrue(status.last_upload["ok"])
        self.assertEqual(lock._n, 0)

    def test_uploader_skips_reupload_if_archive_already_has_exact_size(self):
        stop_ev = threading.Event()
        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        f = self.work / "[12-19-25] nyaphelia - AlreadyThere.mp4"
        f.write_bytes(b"b" * 4096)

        upload_calls = {"n": 0}
        hook_calls = []

        def fail_once(item_id, path, cfg):
            upload_calls["n"] += 1
            return False

        self.assertTrue(lock.acquire())
        vodrec.enqueue_upload(q, f, has_lock=True, status=status)
        q.put(None)

        with mock.patch.object(vodrec, "UPLOAD_RETRY_BACKOFFS", (0.01,)), \
             mock.patch.object(vodsync, "ia_upload", side_effect=fail_once), \
             mock.patch.object(vodsync, "ia_file_sizes", return_value={f.name: 4096}), \
             mock.patch.object(vodsync, "fire_hook", side_effect=lambda *a: hook_calls.append(a)), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            vodrec.uploader(q, self.ch, self.cfg, lock, status=status, stop_event=stop_ev)

        self.assertEqual(upload_calls["n"], 1, "should not re-upload once ia_file_sizes confirms exact size")
        self.assertFalse(f.exists(), "local file should be deleted once confirmed on archive.org")
        self.assertEqual(len(hook_calls), 1)
        self.assertTrue(status.last_upload["ok"])

    def test_uploader_wakes_immediately_on_stop_during_retry_backoff(self):
        stop_ev = threading.Event()
        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        f = self.work / "[12-19-25] nyaphelia - WaitStop.mp4"
        f.write_bytes(b"c" * 1024)

        self.assertTrue(lock.acquire())
        vodrec.enqueue_upload(q, f, has_lock=True, status=status)
        q.put(None)

        def fail_and_stop(item_id, path, cfg):
            threading.Timer(0.05, stop_ev.set).start()
            return False

        t0 = time.monotonic()
        with mock.patch.object(vodsync, "ia_upload", side_effect=fail_and_stop), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            vodrec.uploader(q, self.ch, self.cfg, lock, status=status, stop_event=stop_ev)
        elapsed = time.monotonic() - t0

        self.assertLess(elapsed, 2.0)
        self.assertTrue(f.exists(), "file must remain on disk for recover() after shutdown")
        self.assertEqual(lock._n, 0)
        self.assertEqual(status.pending, 0)


# --------------------------------------------------------------------------
# 9. pick_name(), RecentNames, and IAFilesCache
# --------------------------------------------------------------------------
class TestNamingAndCaching(BaseVodrecTest):
    def test_pick_name_strips_part_mp4_and_uses_recent_names(self):
        (self.work / "[12-19-25] nyaphelia - Cozy.part.mp4").write_bytes(b"123")
        recent = vodrec.RecentNames(self.cfg, "nyaphelia", enabled=True)
        recent.add("[12-19-25](2) nyaphelia - Cozy.mp4")

        picked = vodrec.pick_name(
            self.work, "NyapheliaVODS", "nyaphelia", "Cozy", "12-19-25",
            recent=recent, remote_files=[],
        )
        self.assertEqual(picked.name, "[12-19-25](3) nyaphelia - Cozy.mp4")

    def test_recent_names_persists_and_prunes_after_72h(self):
        r1 = vodrec.RecentNames(self.cfg, "nyaphelia", enabled=True)
        now = time.time()
        r1.add("old.mp4", now_wall=now - 73 * 3600)
        r1.add("fresh.mp4", now_wall=now - 1 * 3600)

        r2 = vodrec.RecentNames(self.cfg, "nyaphelia", enabled=True)
        names = r2.snapshot(now_wall=now)
        self.assertIn("fresh.mp4", names)
        self.assertNotIn("old.mp4", names)

    def test_ia_files_cache_eliminates_live_start_fetch(self):
        cache = vodrec.IAFilesCache(ttl_seconds=1800)
        with mock.patch.object(vodsync, "ia_files", return_value=[("[12-19-25] nyaphelia - Hi.mp4", 60.0)]) as m:
            cache.refresh("NyapheliaVODS")
            self.assertFalse(cache.is_stale("NyapheliaVODS"))
            files = cache.get_for_live("NyapheliaVODS")
            self.assertEqual(files, [("[12-19-25] nyaphelia - Hi.mp4", 60.0)])
            self.assertEqual(m.call_count, 1, "get_for_live must serve from warm cache without stalling")

    def test_part_suffix_preserves_dotted_titles(self):
        p = self.work / "[12-19-25] nyaphelia - v1.2.3 test.mp4"
        self.assertEqual(vodrec.part_suffix(p, ".part.mp4").name,
                         "[12-19-25] nyaphelia - v1.2.3 test.part.mp4")


# --------------------------------------------------------------------------
# 10. Deferred deploy hook & short inline confirm + ia_confirms compat
# --------------------------------------------------------------------------
class TestDeferredConfirmAndCompat(BaseVodrecTest):
    def test_publish_caps_inline_confirm_and_queues_deferred_hook(self):
        f = self.work / "[12-19-25] nyaphelia - SlowIndex.mp4"
        f.write_bytes(b"z" * 1234)
        pending = vodrec.PendingConfirms(self.cfg, "nyaphelia", poll_seconds=0, enabled=True)
        recent = vodrec.RecentNames(self.cfg, "nyaphelia", enabled=True)
        stop_ev = threading.Event()
        seen_kwargs = {}
        hooks = []

        def fake_confirms_extended(item_id, filename, timeout_min=45, expected_size=None, stop_event=None):
            seen_kwargs["timeout_min"] = timeout_min
            seen_kwargs["expected_size"] = expected_size
            seen_kwargs["stop_event"] = stop_event
            return False

        with mock.patch.object(vodsync, "ia_upload", return_value=True), \
             mock.patch.object(vodsync, "ia_confirms", fake_confirms_extended), \
             mock.patch.object(vodsync, "fire_hook", side_effect=lambda *a: hooks.append(a)), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            ok = vodrec.publish(f, self.ch, self.cfg, stop_event=stop_ev,
                                pending_confirms=pending, recent_names=recent)

        self.assertTrue(ok)
        self.assertLessEqual(seen_kwargs["timeout_min"], 1)
        self.assertEqual(seen_kwargs["expected_size"], 1234)
        self.assertIs(seen_kwargs["stop_event"], stop_ev)
        self.assertFalse(f.exists(), "local file must be deleted right after upload even if unconfirmed")
        self.assertEqual(hooks, [])
        self.assertTrue(pending.has_pending())

        # Reload from disk to verify persistence, then simulate archive.org indexing it
        pending2 = vodrec.PendingConfirms(self.cfg, "nyaphelia", poll_seconds=0, enabled=True)
        self.assertTrue(pending2.has_pending())
        with mock.patch.object(vodsync, "ia_files", return_value=[(f.name, 100.0)]), \
             mock.patch.object(vodsync, "fire_hook", side_effect=lambda *a: hooks.append(a)):
            count = pending2.poll(self.ch)

        self.assertEqual(count, 1)
        self.assertEqual(len(hooks), 1)
        self.assertFalse(pending2.has_pending())

    def test_ia_confirms_legacy_signature_compat(self):
        called = {}

        def legacy_confirms(item_id, filename, timeout_min=45):
            called["args"] = (item_id, filename, timeout_min)
            return True

        with mock.patch.object(vodsync, "ia_confirms", legacy_confirms):
            res = vodrec._call_ia_confirms("ITEM", "a.mp4", timeout_min=1,
                                           expected_size=999, stop_event=threading.Event())
        self.assertTrue(res)
        self.assertEqual(called["args"], ("ITEM", "a.mp4", 1))

    def test_pending_confirms_expires_after_48h(self):
        pending = vodrec.PendingConfirms(self.cfg, "nyaphelia", poll_seconds=0, enabled=True)
        now = time.time()
        pending.add("NyapheliaVODS", "ancient.mp4", now_wall=now - 49 * 3600)
        with mock.patch.object(vodsync, "ia_files", return_value=[]):
            count = pending.poll(self.ch, now_wall=now)
        self.assertEqual(count, 0)
        self.assertFalse(pending.has_pending())


# --------------------------------------------------------------------------
# 11. recover() fixes
# --------------------------------------------------------------------------
class TestRecover(BaseVodrecTest):
    def test_recover_avoids_clobber_skips_part_and_checks_ia_sizes(self):
        existing = self.work / "[12-19-25] nyaphelia - Stream.mp4"
        existing.write_bytes(b"E" * (vodrec.MIN_KEEP_BYTES + 10))

        part = self.work / "[12-19-25] nyaphelia - Stream.part.mp4"
        part.write_bytes(b"P" * (vodrec.MIN_KEEP_BYTES + 20))

        tiny = self.work / "[12-19-25] nyaphelia - Tiny.part.mp4"
        tiny.write_bytes(b"t" * 100)

        already = self.work / "[12-18-25] nyaphelia - Already.mp4"
        already.write_bytes(b"A" * (vodrec.MIN_KEEP_BYTES + 30))

        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        with mock.patch.object(vodsync, "ia_file_sizes",
                               return_value={already.name: already.stat().st_size}), \
             mock.patch.object(vodsync, "fire_hook"), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            vodrec.recover(self.work, q, lock, ch=self.ch, status=status)

        self.assertFalse(tiny.exists(), "tiny .part.mp4 must be discarded")
        self.assertFalse(already.exists(), "leftover matching IA size must be deleted without re-upload")
        self.assertTrue(existing.exists(), "existing .mp4 must NOT be clobbered")
        promoted = self.work / "[12-19-25](2) nyaphelia - Stream.mp4"
        self.assertTrue(promoted.exists(), "colliding .part.mp4 must rename to (2)")

        queued = []
        while not q.empty():
            queued.append(q.get().path.name)
        self.assertEqual(sorted(queued), sorted([existing.name, promoted.name]))
        self.assertEqual(status.pending, 2)
        for _ in queued:
            lock.release()

    def test_recover_does_not_drop_leftover_on_lock_contention(self):
        leftover = self.work / "[12-19-25] nyaphelia - KeepMe.mp4"
        leftover.write_bytes(b"x" * (vodrec.MIN_KEEP_BYTES + 10))
        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        with mock.patch.object(lock, "acquire", return_value=False), \
             mock.patch.object(vodsync, "ia_file_sizes", return_value={}), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             self.assertLogs("vodrec", level="ERROR"):
            vodrec.recover(self.work, q, lock, ch=self.ch, status=status)

        self.assertEqual(q.qsize(), 1)
        item = q.get()
        self.assertEqual(item.path, leftover)
        self.assertFalse(item.has_lock)


# --------------------------------------------------------------------------
# 12. .recording.lock non-truncating open, retries, & atomic handoff
# --------------------------------------------------------------------------
class TestWorkLock(BaseVodrecTest):
    def test_lock_does_not_truncate_and_retries_transient_flock(self):
        lock_path = Path(self.cfg["lockFile"])
        lock_path.write_text("existing-marker")

        calls = []

        class FakeFcntl:
            LOCK_EX = 2
            LOCK_NB = 4
            LOCK_UN = 8

            @staticmethod
            def flock(fd, op):
                calls.append(op)
                if op == (FakeFcntl.LOCK_EX | FakeFcntl.LOCK_NB) and len(calls) < 3:
                    raise BlockingIOError("vodsync probe")

        lock = vodrec.WorkLock(lock_path, retry_attempts=5, retry_delay=0.005)
        with mock.patch.object(vodrec, "fcntl", FakeFcntl):
            self.assertTrue(lock.acquire())
            self.assertEqual(lock_path.read_text(), "existing-marker", "O_RDWR must not truncate")
            # Re-entrant acquire (handoff): _n becomes 2, no extra flock
            self.assertTrue(lock.acquire())
            self.assertEqual(lock._n, 2)
            lock.release()
            self.assertEqual(lock._n, 1)
            self.assertNotIn(FakeFcntl.LOCK_UN, calls, "flock must NOT drop while _n > 0")
            lock.release()
            self.assertEqual(lock._n, 0)
            self.assertIn(FakeFcntl.LOCK_UN, calls)

    def test_handoff_in_watch_never_drops_flock_between_record_and_upload(self):
        stop_ev = threading.Event()
        unlock_count_before_upload = []
        upload_started = threading.Event()
        release_upload = threading.Event()
        flock_ops = []

        class TrackingFcntl:
            LOCK_EX = 2
            LOCK_NB = 4
            LOCK_UN = 8

            @staticmethod
            def flock(fd, op):
                flock_ops.append(op)

        def fake_run(self_rec, login, tmp, first_attempt=True, dry_run=False, tick=None):
            tmp.write_bytes(b"x" * (vodrec.MIN_KEEP_BYTES + 100))
            return "ended", tmp.stat().st_size

        def fake_upload(item_id, path, cfg):
            unlock_count_before_upload.append(flock_ops.count(TrackingFcntl.LOCK_UN))
            upload_started.set()
            release_upload.wait(timeout=2.0)
            return True

        with mock.patch.object(vodrec, "fcntl", TrackingFcntl), \
             mock.patch.object(vodrec, "live_info", return_value=(True, "Handoff Stream")), \
             mock.patch.object(vodrec.Recorder, "run", fake_run), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]), \
             mock.patch.object(vodsync, "ia_upload", side_effect=fake_upload), \
             mock.patch.object(vodsync, "ia_confirms", return_value=True), \
             mock.patch.object(vodsync, "fire_hook"):
            release_upload.set()
            vodrec.watch(self.ch, self.cfg, once=True, stop_event=stop_ev)

        self.assertEqual(unlock_count_before_upload, [0], "LOCK_UN must not fire before upload completes")
        self.assertEqual(flock_ops.count(TrackingFcntl.LOCK_UN), 1)


# --------------------------------------------------------------------------
# 13. q.task_done() ordering, Status thread safety, refreshes, & .tmp cleanup
# --------------------------------------------------------------------------
class TestStatusAndOrdering(BaseVodrecTest):
    def test_upload_done_called_before_task_done_and_lock_release(self):
        order = []
        q = queue.Queue()
        lock = vodrec.WorkLock(self.cfg["lockFile"])
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, q, enabled=True)

        f = self.work / "[12-19-25] nyaphelia - Order.mp4"
        f.write_bytes(b"o" * 1024)

        orig_done = status.upload_done
        orig_task_done = q.task_done
        orig_release = lock.release

        def wrap_done(name, ok):
            order.append("status.upload_done")
            return orig_done(name, ok)

        def wrap_task_done():
            order.append("q.task_done")
            return orig_task_done()

        def wrap_release():
            order.append("lock.release")
            return orig_release()

        self.assertTrue(lock.acquire())
        vodrec.enqueue_upload(q, f, has_lock=True, status=status)
        q.put(None)

        with mock.patch.object(status, "upload_done", side_effect=wrap_done), \
             mock.patch.object(q, "task_done", side_effect=wrap_task_done), \
             mock.patch.object(lock, "release", side_effect=wrap_release), \
             mock.patch.object(vodsync, "ia_upload", return_value=True), \
             mock.patch.object(vodsync, "ia_confirms", return_value=True), \
             mock.patch.object(vodsync, "fire_hook"), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0):
            vodrec.uploader(q, self.ch, self.cfg, lock, status=status)

        self.assertEqual(order[:3], ["status.upload_done", "q.task_done", "lock.release"])

    def test_status_exact_keys_free_gb_shift_and_failed_write_retry(self):
        writes = []
        fake_now = [1000.0]
        fake_free = [20.0]
        write_ok = [True]

        def fake_write(cfg, name, payload):
            writes.append(payload)
            return write_ok[0]

        status = vodrec.Status(self.cfg, "nyaphelia", self.work, enabled=True)
        with mock.patch.object(vodsync, "write_state", side_effect=fake_write), \
             mock.patch.object(vodsync, "free_gb", side_effect=lambda _: fake_free[0]), \
             mock.patch("time.monotonic", side_effect=lambda: fake_now[0]):
            status.set("idle", "offline")
            self.assertEqual(len(writes), 1)
            self.assertEqual(
                set(writes[0].keys()),
                {"updatedAt", "state", "detail", "freeGB", "pendingUploads", "lastUpload"},
            )

            # Small freeGB change (< 0.5 GB) does NOT rewrite
            fake_now[0] += 10.0
            fake_free[0] = 19.8
            status.flush()
            self.assertEqual(len(writes), 1)

            # >= 0.5 GB shift triggers rewrite
            fake_free[0] = 19.4
            status.flush()
            self.assertEqual(len(writes), 2)
            self.assertEqual(writes[-1]["freeGB"], 19.4)

            # Failed write retries after 60s, not 1800s
            write_ok[0] = False
            status.set("recording", "part1.mp4")
            self.assertEqual(len(writes), 3)
            fake_now[0] += 30.0
            status.flush()
            self.assertEqual(len(writes), 3)
            fake_now[0] += 35.0  # total 65s > 60s
            write_ok[0] = True
            status.flush()
            self.assertEqual(len(writes), 4)

            # Active recording refreshes every 300s (5 min)
            fake_now[0] += 301.0
            status.flush()
            self.assertEqual(len(writes), 5)

    def test_status_thread_safety_under_concurrent_updates(self):
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, enabled=True)
        errors = []

        def worker(idx):
            try:
                for j in range(25):
                    status.upload_queued()
                    status.set("recording", f"w{idx}-{j}")
                    status.upload_done(f"f{idx}-{j}.mp4", True)
            except Exception as exc:
                errors.append(exc)

        with mock.patch.object(vodsync, "free_gb", return_value=15.0):
            threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        self.assertEqual(errors, [])
        self.assertEqual(status.pending, 0)
        data = json.loads((self.state_dir / "vodrec-nyaphelia.json").read_text())
        self.assertEqual(data["pendingUploads"], 0)

    def test_cleanup_stale_state_temps(self):
        stale1 = self.state_dir / "vodrec-nyaphelia.json.abc123.tmp"
        stale2 = self.state_dir / "vodrec-nyaphelia-recent.json.xyz.tmp"
        keep_real = self.state_dir / "vodrec-nyaphelia.json"
        keep_other = self.state_dir / "vodrec-other.json.abc.tmp"
        for p in (stale1, stale2, keep_real, keep_other):
            p.write_text("x")

        removed = vodrec.cleanup_stale_state_temps(self.cfg, "nyaphelia")
        self.assertEqual(removed, 2)
        self.assertFalse(stale1.exists())
        self.assertFalse(stale2.exists())
        self.assertTrue(keep_real.exists())
        self.assertTrue(keep_other.exists())


# --------------------------------------------------------------------------
# 14. live_info GQL errors, auth validation, flags, wait_for_space
# --------------------------------------------------------------------------
class TestLiveInfoAuthAndSpace(BaseVodrecTest):
    def test_live_info_raises_on_gql_errors_array(self):
        resp = {
            "data": {"user": {"stream": None, "broadcastSettings": {"title": "x"}}},
            "errors": [{"message": "service error"}],
        }
        with mock.patch.object(vodsync, "gql", return_value=resp):
            with self.assertRaises(RuntimeError):
                vodrec.live_info("nyaphelia")

    def test_main_refuses_needs_auth_without_token_and_dual_mode(self):
        cfg_auth = make_cfg(self.tmp.name, channels={
            "nyaphelia": make_ch(self.tmp.name, needsAuth=True),
            "dual": make_ch(self.tmp.name, liveRecord=True, syncFromTwitch=True),
        })
        with mock.patch.object(vodsync, "load_config", return_value=cfg_auth), \
             mock.patch.object(sys, "argv", ["vodrec.py", "--channel", "nyaphelia"]):
            self.assertEqual(vodrec.main(), 2)

        with mock.patch.object(vodsync, "load_config", return_value=cfg_auth), \
             mock.patch.object(sys, "argv", ["vodrec.py", "--channel", "dual"]):
            self.assertEqual(vodrec.main(), 2)

    def test_argv_flags_and_atomic_auth_file(self):
        secret = "oauth-secret-xyz"
        rec = vodrec.Recorder(self.cfg, self.ch, token=secret)
        tmp = self.work / "cap.part.mp4"
        sl, ff = rec._argv("https://www.twitch.tv/nyaphelia", tmp, first_attempt=True)

        # Token must NEVER appear in CLI argv
        self.assertFalse(any(secret in arg for arg in sl + ff))
        self.assertIn("--stream-segment-threads", sl)
        self.assertIn("2", sl)
        self.assertIn("-max_muxing_queue_size", ff)
        self.assertIn("1024", ff)
        # Mandatory fragmented MP4 flags intact
        for flag in ("-c", "copy", "-map", "0:v?", "0:a?", "-bsf:a", "aac_adtstoasc",
                     "-movflags", "+frag_keyframe+empty_moov+default_base_moof", "-f", "mp4"):
            self.assertIn(flag, ff)

        auth_path = Path(self.cfg["streamlinkAuthFile"])
        self.assertEqual(auth_path.read_text(), f"twitch-api-header=Authorization=OAuth {secret}\n")

        # Calling again with identical content must skip rewrite (no os.replace)
        with mock.patch("os.replace", side_effect=AssertionError("should skip rewrite when unchanged")):
            vodrec._write_streamlink_auth(auth_path, secret)

    def test_wait_for_space_checks_free_before_live_info_and_escalates_errors(self):
        stop_ev = threading.Event()
        rec = vodrec.Recorder(self.cfg, self.ch, stop_event=stop_ev)
        status = vodrec.Status(self.cfg, "nyaphelia", self.work, enabled=True)

        # Case 1: disk recovers even while live_info would raise -> returns "ok" immediately
        # Note: wait_for_space + status.set + status.flush each call free_gb()
        free_vals = [1.0, 1.0, 1.0, 8.0]
        free_idx = [0]

        def step_free(_):
            i = free_idx[0]
            free_idx[0] += 1
            return free_vals[min(i, len(free_vals) - 1)]

        with mock.patch.object(vodsync, "free_gb", side_effect=step_free), \
             mock.patch.object(vodrec, "live_info", side_effect=RuntimeError("gql down")):
            res = vodrec.wait_for_space("nyaphelia", None, self.work, 7.0, 7.0, 0.005, rec, status)
        self.assertEqual(res, "ok")

        # Case 2: repeated live_info failures while low disk -> sets status to "error"
        calls = {"n": 0}
        saw_error_state = []

        def failing_live(login, token=None):
            calls["n"] += 1
            if calls["n"] <= vodrec.MAX_QUIET_FAILURES:
                raise RuntimeError("twitch down")
            # By call 6, failure #5 should have escalated status to "error"
            saw_error_state.append(status.state)
            return False, "offline"

        with mock.patch.object(vodsync, "free_gb", return_value=1.0), \
             mock.patch.object(vodrec, "live_info", side_effect=failing_live):
            res2 = vodrec.wait_for_space("nyaphelia", None, self.work, 7.0, 7.0, 0.005, rec, status)
        self.assertEqual(res2, "ended")
        self.assertEqual(calls["n"], vodrec.MAX_QUIET_FAILURES + 1)
        self.assertEqual(saw_error_state, ["error"])
        self.assertEqual(status.state, "disk-wait", "status should recover once live_info succeeds")

    def test_wait_for_space_survives_transient_free_gb_oserror(self):
        stop_ev = threading.Event()
        rec = vodrec.Recorder(self.cfg, self.ch, stop_event=stop_ev)
        seq = [OSError("transient statvfs"), 8.0]

        def flaky_free(_):
            val = seq.pop(0)
            if isinstance(val, Exception):
                raise val
            return val

        with mock.patch.object(vodsync, "free_gb", side_effect=flaky_free):
            res = vodrec.wait_for_space("nyaphelia", None, self.work, 7.0, 7.0, 0.005, rec)
        self.assertEqual(res, "ok")

    def test_default_poll_seconds_is_30_and_overridable(self):
        self.assertEqual(vodrec.DEFAULT_POLL_SECONDS, 30)
        stop_ev = threading.Event()
        seen_waits = []
        orig_wait = stop_ev.wait

        def spy_wait(timeout=None):
            seen_waits.append(timeout)
            stop_ev.set()
            return True

        # Default 30s
        with mock.patch.object(stop_ev, "wait", side_effect=spy_wait), \
             mock.patch.object(vodrec, "live_info", return_value=(False, "off")), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]):
            vodrec.watch(self.ch, self.cfg, stop_event=stop_ev)
        self.assertIn(30, seen_waits)

        # Overridden in cfg
        stop_ev2 = threading.Event()
        seen_waits2 = []

        def spy_wait2(timeout=None):
            seen_waits2.append(timeout)
            stop_ev2.set()
            return True

        cfg2 = make_cfg(self.tmp.name, pollSeconds=45)
        with mock.patch.object(stop_ev2, "wait", side_effect=spy_wait2), \
             mock.patch.object(vodrec, "live_info", return_value=(False, "off")), \
             mock.patch.object(vodsync, "free_gb", return_value=20.0), \
             mock.patch.object(vodsync, "ia_files", return_value=[]):
            vodrec.watch(self.ch, cfg2, stop_event=stop_ev2)
        self.assertIn(45, seen_waits2)


if __name__ == "__main__":
    unittest.main()
