"""Tests for nyaphelia_repair.py.   Run:  py -3 -m unittest -v test_nyaphelia_repair   (from this folder)

Unit tests cover the pure logic. The end-to-end tests run the REAL generated bash jobs, the REAL
remote Python snippets and REAL ffmpeg/ffprobe through a loopback transport (Git Bash instead of
ssh) against a fake archive.org (local HTTP server with Range support) and a fake `ia`.
They never touch the VPS, archive.org or the PC's NympheliaVodRepair folder.
"""
import hashlib
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import nyaphelia_repair as nr  # noqa: E402

GITBASH = r"C:\Program Files\Git\bin\bash.exe"
E2E = os.path.exists(GITBASH) and shutil.which("ffmpeg") and shutil.which("ffprobe")
PY = Path(sys.executable).as_posix()
LINUX = Path(__file__).resolve().parent.parent / "linux"
D1, D2 = "2026-11-27", "2026-11-20"


def name_for(date, title="nyaphelia - secret stream \u2661 !links"):
    y, m, d = date.split("-")
    return f"[{m}-{d}-{y[2:]}] {title}.mp4"


def make_frag(path, seconds=6, tone=440):
    subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "testsrc=size=160x120:rate=25",
                    "-f", "lavfi", "-i", f"sine=frequency={tone}:sample_rate=44100", "-t", str(seconds),
                    "-c:v", "libx264", "-preset", "ultrafast", "-g", "25", "-pix_fmt", "yuv420p", "-c:a", "aac",
                    "-movflags", "+frag_keyframe+empty_moov+default_base_moof", "-y", str(path)], check=True)
    return Path(path)


def md5(path):
    return hashlib.md5(Path(path).read_bytes()).hexdigest()


class FakeArchive:
    """archive.org stand-in: /metadata/<item> and /download/<item>/<name> with Range."""

    def __init__(self, root):
        self.dir = Path(root) / "arch"
        self.dir.mkdir(parents=True)
        self.zero, self.requests, self.misbehave = set(), [], None
        self.lock = threading.Lock()
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                outer._get(self)

        self.srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.base = f"http://127.0.0.1:{self.srv.server_address[1]}"
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()

    def close(self):
        self.srv.shutdown()
        self.srv.server_close()

    def add(self, name, src, zero=False):
        shutil.copyfile(src, self.dir / name)
        if zero:
            self.zero.add(name)

    def meta(self):
        files = []
        for p in sorted(self.dir.iterdir()):
            if p.name in self.zero:
                length = "0"
            else:
                r = subprocess.run(["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", str(p)],
                                   capture_output=True, text=True)
                length = r.stdout.strip() or "0"
            files.append({"name": p.name, "source": "original", "format": "MPEG4", "size": str(p.stat().st_size),
                          "md5": md5(p), "length": length})
        return {"files": files}

    def names(self):
        return sorted(p.name for p in self.dir.iterdir())

    def _get(self, h):
        path = urllib.parse.urlsplit(h.path).path
        with self.lock:
            self.requests.append((path, h.headers.get("Range")))
        if path == f"/metadata/{nr.ITEM}":
            body = json.dumps(self.meta()).encode()
            h.send_response(200)
            h.send_header("Content-Type", "application/json")
            h.send_header("Content-Length", str(len(body)))
            h.end_headers()
            h.wfile.write(body)
            return
        prefix = f"/download/{nr.ITEM}/"
        f = self.dir / urllib.parse.unquote(path[len(prefix):]) if path.startswith(prefix) else None
        if f is None or not f.is_file():
            h.send_error(404)
            return
        data = f.read_bytes()
        size = len(data)
        rng = h.headers.get("Range")
        try:
            if rng and self.misbehave != "200":
                m = re.match(r"bytes=(\d*)-(\d*)", rng)
                if m.group(1) == "":
                    a, b = max(0, size - int(m.group(2))), size - 1
                else:
                    a = int(m.group(1))
                    b = min(int(m.group(2)), size - 1) if m.group(2) else size - 1
                chunk = data[a:b + 1]
                total = size + 1 if self.misbehave == "badcr" else size
                if self.misbehave == "long":
                    chunk += b"X" * 16
                h.send_response(206)
                h.send_header("Content-Range", f"bytes {a}-{b}/{total}")
                h.send_header("Content-Length", str(len(chunk)))
                h.send_header("Accept-Ranges", "bytes")
                h.end_headers()
                h.wfile.write(chunk)
            else:
                h.send_response(200)
                h.send_header("Content-Length", str(size))
                h.send_header("Accept-Ranges", "bytes")
                h.end_headers()
                h.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            pass


def write_fake_ia(path, arch_dir, log, fail_first_flag=None):
    fail = f'if [ ! -f "{fail_first_flag}" ]; then touch "{fail_first_flag}"; exit 1; fi\n' if fail_first_flag else ""
    Path(path).write_bytes((f'#!/bin/bash\n[ "$1" = upload ] || exit 9\nn=$(basename "$3")\n'
                            f'echo "$n" >> "{log}"\n{fail}cp "$3" "{arch_dir}/$n"\n').encode("utf-8"))


# ============================================================ unit tests
class TestTargets(unittest.TestCase):
    def test_exact_confirmed_dates_newest_first(self):
        self.assertEqual(nr.TARGET_DATES, ("2026-11-27", "2026-11-20", "2026-11-06", "2026-11-02", "2026-10-30",
                                           "2026-10-26", "2026-10-19", "2026-09-25", "2026-09-18", "2026-09-11"))
        self.assertEqual(list(nr.TARGET_DATES), sorted(nr.TARGET_DATES, reverse=True))
        self.assertNotIn("2026-11-30", nr.TARGET_DATES)
        self.assertNotIn("2026-12-04", nr.TARGET_DATES)

    def test_local_source_is_the_parents_verified_nov27_file(self):
        self.assertEqual(nr.KNOWN_LOCAL_SOURCES["2026-11-27"],
                         {"size": 9816964314, "md5": "163f232a6f5d0d03f6711e6a9a934e58"})


class TestPlan(unittest.TestCase):
    def setUp(self):
        self.cfg = nr.Config(local_root=Path(tempfile.gettempdir()) / "x-unused")
        self.arch = nr.Archive("https://example.invalid", nr.ITEM)

    def f(self, name, length="0", size="100", md5="aa", source="original"):
        return {"name": name, "length": length, "size": size, "md5": md5, "source": source}

    def test_todo_and_new_name_convention(self):
        meta = {"files": [self.f(name_for(D1), md5="m1", size="123")]}
        p = nr.build_plan(meta, D1, self.cfg, self.arch)
        self.assertEqual(p.status, "todo")
        self.assertEqual(p.new_name, "[11-27-26](2) nyaphelia - secret stream \u2661 !links.mp4")
        self.assertEqual((p.src_size, p.src_md5), (123, "m1"))
        self.assertTrue(p.work_dir.endswith("repair-nyaphelia-20261127"))
        self.assertIn("%E2%99%A1", p.url)
        self.assertNotEqual(p.new_name, p.src_name)

    def test_matches_real_nov30_convention(self):
        meta = {"files": [self.f("[11-30-26] nyaphelia - i like drawing thick thighs i cant stop make me stop i - \u2661 !links.mp4")]}
        p = nr.build_plan(meta, "2026-11-30", self.cfg, self.arch)
        self.assertEqual(p.new_name, "[11-30-26](2) nyaphelia - i like drawing thick thighs i cant stop make me stop i - \u2661 !links.mp4")

    def test_not_needed_when_original_has_duration(self):
        p = nr.build_plan({"files": [self.f(name_for(D1), length="100.5")]}, D1, self.cfg, self.arch)
        self.assertEqual(p.status, "not-needed")

    def test_new_exists_with_duration(self):
        meta = {"files": [self.f(name_for(D1)), self.f(name_for(D1).replace("] ", "](2) "), length="50")]}
        p = nr.build_plan(meta, D1, self.cfg, self.arch)
        self.assertEqual(p.status, "new-exists")
        self.assertTrue(p.other_name.startswith("[11-27-26](2)"))

    def test_new_exists_zero_duration_is_a_conflict(self):
        meta = {"files": [self.f(name_for(D1)), self.f(name_for(D1).replace("] ", "](2) "), length="0")]}
        self.assertEqual(nr.build_plan(meta, D1, self.cfg, self.arch).status, "conflict")

    def test_other_repaired_sibling(self):
        meta = {"files": [self.f(name_for(D1)), self.f(name_for(D1).replace("] ", "](3) "), length="50")]}
        p = nr.build_plan(meta, D1, self.cfg, self.arch)
        self.assertEqual(p.status, "sibling-repaired")

    def test_missing_or_ambiguous_original_is_an_error(self):
        self.assertEqual(nr.build_plan({"files": []}, D1, self.cfg, self.arch).status, "error")
        meta = {"files": [self.f(name_for(D1)), self.f(name_for(D1, "other title"))]}
        self.assertEqual(nr.build_plan(meta, D1, self.cfg, self.arch).status, "error")

    def test_derivatives_and_other_dates_ignored(self):
        meta = {"files": [self.f(name_for(D1)), self.f(name_for(D1), source="derivative"), self.f(name_for(D2))]}
        self.assertEqual(nr.build_plan(meta, D1, self.cfg, self.arch).status, "todo")


class TestDecisions(unittest.TestCase):
    def setUp(self):
        self.cfg = nr.Config(margin_gb=20, live_floor_gb=12, abort_floor_gb=8)
        self.idle = {"free": 50 * nr.GiB, "recorder": {"state": "idle", "pending": 0}, "foreign_uploads": []}

    def test_gate_ok_and_margin(self):
        self.assertTrue(nr.gate_decision(self.idle, 21 * nr.GiB, self.cfg)[0])
        ok, why = nr.gate_decision(self.idle, 31 * nr.GiB, self.cfg)
        self.assertFalse(ok)
        self.assertIn("margin", why)

    def test_gate_needs_idle_recorder_no_pending_no_foreign_upload(self):
        for rec in ({"state": "recording"}, {"state": "disk-wait"}, {"state": "error"}, {"state": "unknown"},
                    {"state": "idle", "pending": 1}):
            f = dict(self.idle, recorder=rec)
            self.assertFalse(nr.gate_decision(f, 1, self.cfg)[0], rec)
        self.assertFalse(nr.gate_decision(dict(self.idle, foreign_uploads=[123]), 1, self.cfg)[0])
        self.assertFalse(nr.gate_decision(dict(self.idle, free=None), 1, self.cfg)[0])

    def test_watch_protects_recorder(self):
        self.assertIsNone(nr.watch_decision(self.idle, self.cfg))
        live = dict(self.idle, recorder={"state": "recording"}, free=11 * nr.GiB)
        self.assertIn("live floor", nr.watch_decision(live, self.cfg))
        self.assertIsNone(nr.watch_decision(dict(live, free=13 * nr.GiB), self.cfg))        # live but plenty of room
        self.assertIn("floor", nr.watch_decision(dict(self.idle, free=7 * nr.GiB), self.cfg))  # low whatever the recorder does


class TestFragwalk(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sys.path.insert(0, str(LINUX))
        import fragwalk
        cls.fw = fragwalk
        cls.tmp = tempfile.mkdtemp()
        if E2E:
            cls.clip = make_frag(Path(cls.tmp) / "c.mp4", 6)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.tmp, ignore_errors=True)

    def walk(self, data, step):
        w = self.fw.FragWalker()
        for i in range(0, len(data), step):
            w.feed(data[i:i + step])
        return w.summary(len(data))

    @unittest.skipUnless(E2E, "needs ffmpeg")
    def test_same_result_for_any_chunking_and_matches_ffprobe(self):
        data = self.clip.read_bytes()
        whole = self.walk(data, len(data))
        self.assertTrue(whole["tiles_exactly"])
        self.assertEqual(whole["errors"], [])
        for step in (1, 7, 4096):
            self.assertEqual(self.walk(data, step), whole, step)
        v = next(t for t in whole["tracks"].values() if t["handler"] == "vide")
        self.assertEqual(v["samples"], 150)
        out = subprocess.run(["ffprobe", "-v", "error", "-count_packets", "-select_streams", "v:0", "-show_entries",
                              "stream=nb_read_packets", "-of", "csv=p=0", str(self.clip)], capture_output=True, text=True)
        self.assertEqual(int(out.stdout.strip()), v["samples"])

    @unittest.skipUnless(E2E, "needs ffmpeg")
    def test_truncated_tail_does_not_tile(self):
        data = self.clip.read_bytes()[:-3000]
        s = self.walk(data, 1000)
        self.assertFalse(s["tiles_exactly"])

    def test_64bit_box_header_split_across_chunks(self):
        body = b"\x00" * 20
        box = (1).to_bytes(4, "big") + b"free" + (16 + len(body)).to_bytes(8, "big") + body
        data = b"\x00\x00\x00\x08free" + box + b"\x00\x00\x00\x08free"
        for step in (1, 3, 9, 100):
            s = self.walk(data, step)
            self.assertTrue(s["tiles_exactly"], step)
            self.assertEqual(s["top_level_boxes"], {"free": 3}, step)
            self.assertEqual(s["errors"], [])


class TestBootstrapAndScripts(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.cfg = nr.Config(local_root=self.tmp, work_root="/srv/vodwork")
        self.plan = nr.Plan(D1, "todo", src_name=name_for(D1), src_size=1234, src_md5="ab", new_name=name_for(D1).replace("] ", "](2) "),
                            work_dir="/srv/vodwork/repair-nyaphelia-20261127", url="https://archive.org/download/X/%E2%99%A1")

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_bootstrap_has_no_single_quotes_and_uses_the_repo_helpers(self):
        for kind in ("url", "file"):
            code = nr.bootstrap_code(self.cfg.helpers, kind)
            self.assertNotIn("'", code)
            compile(code, "<boot>", "exec")

    @unittest.skipUnless(E2E, "needs ffmpeg")
    def test_file_bootstrap_streams_identical_bytes_and_side_files(self):
        clip = make_frag(self.tmp / "c.mp4", 4)
        code = nr.bootstrap_code(self.cfg.helpers, "file")
        side = [str(self.tmp / n) for n in ("m", "p", "w")]
        r = subprocess.run([sys.executable, "-c", code, str(clip), str(clip.stat().st_size), *side], capture_output=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout, clip.read_bytes())
        self.assertEqual((self.tmp / "m").read_text().strip(), md5(clip))
        self.assertTrue((self.tmp / "p").read_text().strip().endswith("DONE"))
        self.assertTrue(json.loads((self.tmp / "w").read_text())["tiles_exactly"])

    def test_file_bootstrap_refuses_a_wrong_size(self):
        f = self.tmp / "f"
        f.write_bytes(b"abc")
        r = subprocess.run([sys.executable, "-c", nr.bootstrap_code(self.cfg.helpers, "file"), str(f), "5", "m", "p", "w"],
                           capture_output=True, cwd=self.tmp)
        self.assertEqual(r.returncode, 4)

    def test_scripts_are_valid_bash_and_never_touch_secrets_or_the_original(self):
        scripts = [
            nr.render_launcher(self.cfg, self.plan.work_dir, "job-remux", nr.render_job_remux(self.cfg, self.plan, "server")),
            nr.render_launcher(self.cfg, self.plan.work_dir, "job-remux", nr.render_job_remux(self.cfg, self.plan, "local")),
            nr.render_launcher(self.cfg, self.plan.work_dir, "job-upload", nr.render_job_upload(self.cfg, self.plan)),
        ]
        for s in scripts:
            for banned in ("ia.ini", ".env", "config.json", "token", "--delete", "rm -rf", "ia delete", "ia configure"):
                self.assertNotIn(banned, s)
            if os.path.exists(GITBASH):
                r = subprocess.run([GITBASH, "-n"], input=s.encode(), capture_output=True)
                self.assertEqual(r.returncode, 0, r.stderr)
        up = nr.render_job_upload(self.cfg, self.plan)
        self.assertIn("upload", up)
        self.assertIn(nr.b64s(f"{self.plan.work_dir}/{self.plan.new_name}"), up)
        self.assertNotIn(nr.b64s(self.plan.src_name), up)          # the original's name never appears in an upload
        self.assertIn("-c copy -movflags +faststart", scripts[0])
        self.assertIn("source.mp4", scripts[1])
        self.assertNotIn("source.mp4", scripts[0])

    def test_launcher_refuses_paths_outside_the_scratch_area(self):
        with self.assertRaises(AssertionError):
            nr.render_launcher(self.cfg, "/home/ubuntu/feefubot", "job-x", "echo hi")
        with self.assertRaises(AssertionError):
            nr.render_launcher(self.cfg, "/srv/vodwork/feefu", "job-x", "echo hi")

    def test_upload_refuses_to_target_the_original(self):
        self.plan.new_name = self.plan.src_name
        with self.assertRaises(AssertionError):
            nr.render_job_upload(self.cfg, self.plan)


class TestStateAndLock(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_state_round_trip(self):
        s = nr.StateStore(self.tmp / "s" / "state.json")
        s.update(D1, stage="remux", n=1)
        s.event(D1, "hello")
        s2 = nr.StateStore(self.tmp / "s" / "state.json")
        self.assertEqual(s2.get(D1)["stage"], "remux")
        self.assertIn("hello", s2.get(D1)["history"][-1])

    def test_lock_excludes_a_second_orchestrator_and_recovers_a_stale_one(self):
        a = nr.RunLock(self.tmp / "run.lock")
        a.acquire()
        with self.assertRaises(nr.Blocked):
            nr.RunLock(self.tmp / "run.lock").acquire()
        a.release()
        (self.tmp / "run.lock").write_text("4000000 stale\n")          # dead pid
        b = nr.RunLock(self.tmp / "run.lock")
        b.acquire()
        b.release()
        self.assertFalse((self.tmp / "run.lock").exists())


class TestLocalSource(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.cfg = nr.Config(local_root=self.tmp / "local", settle_s=5, busy_poll_s=0.01, max_resumes=2)
        self.cfg.state_dir.mkdir(parents=True)
        self.data = os.urandom(300_000)
        self.expect = {"size": len(self.data), "md5": hashlib.md5(self.data).hexdigest()}
        self.plan = nr.Plan(D1, "todo", src_name=name_for(D1), src_size=len(self.data), src_md5=self.expect["md5"],
                            new_name="n", work_dir="/w", url="https://archive.org/download/X/%5B11-27-26%5D%20nyaphelia")
        self.dir = self.cfg.local_root / D1
        self.dir.mkdir(parents=True)
        self.path = self.dir / "source.mp4"
        self.logs, self.st = [], {}

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def ls(self, procs=(), runner=None, sleep=lambda s: None, now=time.time):
        return nr.LocalSource(self.cfg, self.plan, self.expect, self.st, lambda: None, lambda *a: self.logs.append(a),
                              sleep=sleep, now=now, proc_lister=lambda: list(procs() if callable(procs) else procs),
                              curl_runner=runner)

    def curl(self, pid=40360, path=None):
        return {"pid": pid, "name": "curl.exe", "cmd": f'"C:\\WINDOWS\\system32\\curl.exe" --continue-at - --output {path or self.path} https://x'}

    def test_states(self):
        self.assertEqual(self.ls().inspect()["kind"], "absent")
        self.path.write_bytes(self.data[:1000])
        self.assertEqual(self.ls().inspect()["kind"], "busy")                       # written just now
        old = time.time() - 600
        os.utime(self.path, (old, old))
        self.assertEqual(self.ls().inspect()["kind"], "partial")
        self.assertEqual(self.ls([self.curl()]).inspect()["kind"], "busy")          # a curl is on it
        self.path.write_bytes(self.data)
        self.assertEqual(self.ls().inspect()["kind"], "complete")
        self.path.write_bytes(self.data + b"x")
        self.assertEqual(self.ls().inspect()["kind"], "oversize")

    def test_process_matching(self):
        other = self.curl(path="C:\\elsewhere\\other.mp4")
        self.assertEqual(self.ls([other]).matching_procs(), [])
        self.assertEqual(self.ls([self.curl()]).matching_procs(), [40360])
        wrapper = {"pid": 59016, "name": "powershell.exe", "cmd": f"powershell -Command curl.exe --output {self.path} https://x"}
        self.assertEqual(self.ls([wrapper]).matching_procs(), [59016])             # a shell wrapping curl counts as the writer
        unrelated = {"pid": 7, "name": "powershell.exe", "cmd": f"powershell -File {self.path}"}
        self.assertEqual(self.ls([unrelated]).matching_procs(), [])
        by_url = {"pid": 9, "name": "curl.exe",
                  "cmd": "curl.exe https://archive.org/download/X/" + nr.urllib.parse.quote(self.plan.src_name, safe="")}
        self.assertEqual(self.ls([by_url]).matching_procs(), [9])

    def test_complete_file_is_adopted_read_only(self):
        self.path.write_bytes(self.data)
        before = (self.path.stat().st_mtime_ns, md5(self.path))
        got = self.ls().acquire()
        self.assertEqual(got, self.path)
        self.assertEqual((self.path.stat().st_mtime_ns, md5(self.path)), before)
        self.assertEqual(self.st["local_md5"]["md5"], self.expect["md5"])

    def test_busy_waits_and_never_starts_a_second_transfer(self):
        self.path.write_bytes(self.data[:100_000])
        calls = {"n": 0}

        def procs():
            calls["n"] += 1
            return [self.curl()] if calls["n"] < 6 else []

        def runner(args):
            raise AssertionError("a second transfer was started")

        def sleep(_):
            if calls["n"] >= 5:                           # "curl" finishes
                self.path.write_bytes(self.data)

        self.assertEqual(self.ls(procs, runner, sleep).acquire(), self.path)
        self.assertTrue(any("waiting" in a[0] for a in self.logs))

    def test_busy_times_out_as_blocked(self):
        self.path.write_bytes(self.data[:10])
        self.cfg.busy_timeout_min = 0
        with self.assertRaises(nr.Blocked):
            self.ls([self.curl()]).acquire()

    def test_quiet_partial_gets_one_controlled_resume(self):
        self.path.write_bytes(self.data[:100_000])
        old = time.time() - 600
        os.utime(self.path, (old, old))
        seen = []

        def runner(args):
            seen.append(args)
            with open(self.path, "ab") as f:
                f.write(self.data[100_000:])
            return 0

        self.assertEqual(self.ls([], runner).acquire(), self.path)
        self.assertEqual(len(seen), 1)
        for needle in ("--continue-at", "-", "--fail", "--location", str(self.path), self.plan.url):
            self.assertIn(needle, seen[0])
        self.assertEqual(md5(self.path), self.expect["md5"])

    def test_resume_is_not_started_if_a_writer_appears_at_the_last_moment(self):
        self.path.write_bytes(self.data[:100_000])
        old = time.time() - 600
        os.utime(self.path, (old, old))
        seq = iter([[], [self.curl()], [self.curl()], [self.curl()]])
        runner_calls = []

        def procs():
            try:
                return next(seq)
            except StopIteration:
                self.path.write_bytes(self.data)
                return []

        self.assertEqual(self.ls(procs, lambda a: runner_calls.append(a)).acquire(), self.path)
        self.assertEqual(runner_calls, [])

    def test_wrong_bytes_are_never_adopted_or_deleted(self):
        bad = bytes(len(self.data))
        self.path.write_bytes(bad)
        before = self.path.stat().st_mtime_ns
        with self.assertRaises(nr.StageFailed):
            self.ls().acquire()
        self.assertEqual((self.path.read_bytes(), self.path.stat().st_mtime_ns), (bad, before))
        self.cfg.fallback_server_stream = True
        self.assertIsNone(self.ls().acquire())                                      # explicit opt-in only

    def test_absent_is_blocked_unless_fallback_allowed(self):
        with self.assertRaises(nr.Blocked):
            self.ls().acquire()
        self.cfg.fallback_server_stream = True
        self.assertIsNone(self.ls().acquire())


# ============================================================ end-to-end (loopback)
@unittest.skipUnless(E2E, "needs Git Bash + ffmpeg/ffprobe")
class E2E(unittest.TestCase):
    dates = (D1, D2)

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="nrtest-"))
        self.arch = FakeArchive(self.tmp)
        self.clips = {}
        for i, d in enumerate(self.dates):
            clip = make_frag(self.tmp / f"{d}.mp4", 5 + i, 300 + 100 * i)
            self.clips[d] = clip
            self.arch.add(name_for(d), clip, zero=True)
        self.work = self.tmp / "work"
        self.work.mkdir()
        self.rec = self.tmp / "rec.json"
        self.set_recorder("idle")
        self.upload_log = self.tmp / "uploads.log"
        write_fake_ia(self.tmp / "ia", self.arch.dir.as_posix(), self.upload_log.as_posix())
        self.logs = []

    def tearDown(self):
        self.arch.close()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def set_recorder(self, state, pending=0):
        self.rec.write_text(json.dumps({"state": state, "detail": "", "pendingUploads": pending}))

    def cfg(self, **kw):
        base = dict(base_url=self.arch.base, loopback=True, bash_exe=GITBASH, remote_python=PY,
                    work_root=self.work.as_posix(), rec_state=self.rec.as_posix(), ia_bin=(self.tmp / "ia").as_posix(),
                    nice=(), local_root=self.tmp / "local", targets=self.dates, local_sources={}, margin_gb=0,
                    live_floor_gb=0, abort_floor_gb=0, poll_s=0.2, gate_poll_s=0.2, busy_poll_s=0.1, settle_s=0.3,
                    publish_poll_s=0.2, verify_retry_s=0.2, landed_check_s=0.6, gate_timeout_min=0.05)
        base.update(kw)
        return nr.Config(**base)

    def orch(self, cfg=None, **kw):
        cfg = cfg or self.cfg()
        return nr.Orchestrator(cfg, log=lambda *a: self.logs.append(" ".join(str(x) for x in a)), **kw)

    def uploads(self):
        return self.upload_log.read_text(encoding="utf-8").splitlines() if self.upload_log.exists() else []

    def originals_snapshot(self):
        return {name_for(d): md5(self.arch.dir / name_for(d)) for d in self.dates}

    def new_name(self, d):
        return name_for(d).replace("] ", "](2) ")

    def workdir(self, d):
        return self.work / f"repair-nyaphelia-{d.replace('-', '')}"

    # ---- the full path
    def test_server_mode_newest_first_one_upload_each_originals_untouched(self):
        before = self.originals_snapshot()
        o = self.orch()
        self.assertEqual(o.run(), 0, "\n".join(self.logs[-15:]))
        self.assertEqual(self.uploads(), [self.new_name(D1), self.new_name(D2)])      # newest first, once each
        self.assertEqual({k: md5(self.arch.dir / k) for k in before}, before)          # originals byte-identical
        self.assertEqual(self.arch.names(), sorted(list(before) + [self.new_name(D1), self.new_name(D2)]))
        meta = {f["name"]: f for f in self.arch.meta()["files"]}
        for d in self.dates:
            new = meta[self.new_name(d)]
            self.assertGreater(float(new["length"]), 4)                                # a real duration now
            self.assertEqual(self.store_stage(d), "done")
            wd = self.workdir(d)
            self.assertFalse((wd / self.new_name(d)).exists(), "scratch media deleted after verification")
            self.assertFalse((wd / "remux.part.mp4").exists())
            self.assertTrue((wd / "finalize.json").exists() and (wd / "public-verify.json").exists())
            fin = json.loads((wd / "finalize.json").read_text())
            self.assertEqual(fin["md5"], new["md5"])
            self.assertEqual(fin["samples"]["video"][0], fin["samples"]["video"][1])
        # no ia call ever named an original
        self.assertTrue(all("](2) " in u for u in self.uploads()))

    def store_stage(self, d):
        return nr.StateStore(self.tmp / "local" / "orchestrator" / "state.json").get(d).get("stage")

    def test_rerun_and_lost_state_never_upload_twice(self):
        self.assertEqual(self.orch().run(), 0)
        self.assertEqual(len(self.uploads()), 2)
        self.assertEqual(self.orch().run(), 0)                                         # saved state says done
        (self.tmp / "local" / "orchestrator" / "state.json").unlink()
        self.assertEqual(self.orch().run(), 0)                                         # state lost: remote truth says done
        self.assertEqual(len(self.uploads()), 2)

    def test_resume_after_interruption_between_stages(self):
        o = self.orch(stop_after="remux")
        self.assertEqual(o.run(only=[D1]), 0)
        self.assertEqual(self.uploads(), [])
        self.assertTrue((self.workdir(D1) / "remux.part.mp4").exists())
        o = self.orch(stop_after="upload")
        o.run(only=[D1])
        self.assertEqual(self.uploads(), [self.new_name(D1)])
        self.assertEqual(self.orch().run(only=[D1]), 0)
        self.assertEqual(self.uploads(), [self.new_name(D1)])                          # finished without a second upload
        self.assertEqual(self.store_stage(D1), "done")

    def test_crash_after_upload_before_publication_check_does_not_reupload(self):
        o = self.orch(stop_after="upload")
        o.run(only=[D1])
        (self.tmp / "local" / "orchestrator" / "state.json").unlink()                  # crash lost the state
        self.assertEqual(self.orch().run(only=[D1]), 0)
        self.assertEqual(self.uploads(), [self.new_name(D1)])

    def test_failed_upload_is_retried_only_after_confirming_it_did_not_land(self):
        write_fake_ia(self.tmp / "ia", self.arch.dir.as_posix(), self.upload_log.as_posix(),
                      fail_first_flag=(self.tmp / "flag").as_posix())
        self.assertEqual(self.orch().run(only=[D1]), 0, "\n".join(self.logs[-10:]))
        self.assertEqual(len(self.uploads()), 2)                                       # attempt 1 failed, attempt 2 landed
        self.assertEqual([n for n in self.arch.names() if "](2)" in n], [self.new_name(D1)])

    # ---- gates
    def test_busy_recorder_blocks_every_stage_then_releases(self):
        self.set_recorder("recording")
        with self.assertRaises(nr.Blocked):
            self.orch().run(only=[D1])
        self.assertFalse((self.workdir(D1) / "job-remux.pid").exists())
        self.assertEqual(self.uploads(), [])
        self.set_recorder("idle", pending=1)                                           # recorder still uploading
        with self.assertRaises(nr.Blocked):
            self.orch().run(only=[D1])
        self.set_recorder("idle")
        self.assertEqual(self.orch().run(only=[D1]), 0)

    def test_disk_margin_blocks_before_anything_is_written(self):
        with self.assertRaises(nr.Blocked):
            self.orch(self.cfg(margin_gb=10 ** 6)).run(only=[D1])
        self.assertFalse((self.workdir(D1) / "job-remux.pid").exists())
        self.assertEqual(self.uploads(), [])

    # ---- provenance
    def test_foreign_repaired_file_is_flagged_not_verified_and_never_replaced(self):
        other = make_frag(self.tmp / "other.mp4", 7, 900)
        self.arch.add(self.new_name(D1), other)                                        # a (2) we did not make
        before = md5(self.arch.dir / self.new_name(D1))
        o = self.orch()
        rc = o.run(only=[D1])
        self.assertEqual(rc, 4)
        self.assertEqual(self.store_stage(D1), nr.FLAGGED)
        st = nr.StateStore(self.tmp / "local" / "orchestrator" / "state.json").get(D1)
        self.assertEqual(st["flag"]["file"], self.new_name(D1))
        self.assertIn("/download/", st["flag"]["url"])
        self.assertEqual(self.uploads(), [])
        self.assertEqual(md5(self.arch.dir / self.new_name(D1)), before)
        self.assertFalse(self.workdir(D1).exists() and (self.workdir(D1) / "job-remux.pid").exists())
        self.assertTrue(any("NEEDS SEPARATE PUBLIC PLAYBACK VERIFICATION" in ln for ln in self.logs))
        self.assertEqual(o.run(only=[D1]), 4)                                          # still flagged on the next run

    def test_other_numbered_sibling_is_flagged_too(self):
        self.arch.add(name_for(D1).replace("] ", "](3) "), make_frag(self.tmp / "o.mp4", 7, 900))
        self.assertEqual(self.orch().run(only=[D1]), 4)
        self.assertEqual(self.uploads(), [])

    def test_zero_duration_new_name_is_a_conflict_not_touched(self):
        self.arch.add(self.new_name(D1), self.clips[D1], zero=True)
        with self.assertRaises(nr.StageFailed):
            self.orch().run(only=[D1])
        self.assertEqual(self.uploads(), [])

    # ---- fail closed on damaged sources
    def test_truncated_source_fails_closed_and_publishes_nothing(self):
        clip = self.clips[D1]
        data = clip.read_bytes()[:-4000]
        (self.arch.dir / name_for(D1)).write_bytes(data)
        with self.assertRaises(nr.StageFailed) as cm:
            self.orch().run(only=[D1])
        self.assertTrue("tile" in str(cm.exception) or "remux failed" in str(cm.exception), str(cm.exception))
        self.assertEqual(self.uploads(), [])

    # ---- the PC-side source (2026-11-27)
    def local_setup(self, d=D1):
        src = self.clips[d]
        ldir = self.tmp / "local" / d
        ldir.mkdir(parents=True)
        return ldir / "source.mp4", {"size": src.stat().st_size, "md5": md5(src)}

    def original_download_requests(self, d=D1):
        want = f"/download/{nr.ITEM}/" + urllib.parse.quote(name_for(d), safe="")
        return [r for r in self.arch.requests if urllib.parse.unquote(r[0]) == urllib.parse.unquote(want)]

    def test_local_source_is_adopted_staged_and_the_original_is_never_downloaded(self):
        path, exp = self.local_setup()
        shutil.copyfile(self.clips[D1], path)
        snap = (path.stat().st_mtime_ns, md5(path))
        o = self.orch(self.cfg(local_sources={D1: exp}), proc_lister=lambda: [])
        self.assertEqual(o.run(only=[D1]), 0, "\n".join(self.logs[-12:]))
        self.assertEqual(self.uploads(), [self.new_name(D1)])
        self.assertEqual(self.original_download_requests(), [], "no transfer from archive.org for the adopted source")
        self.assertEqual((path.stat().st_mtime_ns, md5(path)), snap, "local source untouched")
        self.assertTrue(any("adopted local source" in ln for ln in self.logs))

    def test_local_source_still_downloading_is_waited_for_not_raced(self):
        path, exp = self.local_setup()
        data = self.clips[D1].read_bytes()
        path.write_bytes(data[: len(data) // 3])
        state = {"busy": True, "finished_at": None}

        def curl_thread():
            time.sleep(2.0)
            with open(path, "ab") as f:
                f.write(data[len(data) // 3:])
            state["finished_at"] = time.time()
            state["busy"] = False

        threading.Thread(target=curl_thread, daemon=True).start()
        runner_calls = []
        o = self.orch(self.cfg(local_sources={D1: exp}),
                      proc_lister=lambda: [{"pid": 40360, "name": "curl.exe", "cmd": f"curl.exe --continue-at - --output {path} https://x"}] if state["busy"] else [],
                      curl_runner=lambda a: runner_calls.append(a))
        self.assertEqual(o.run(only=[D1]), 0, "\n".join(self.logs[-12:]))
        self.assertEqual(runner_calls, [], "no second transfer while the first was active")
        self.assertTrue(any("waiting, not starting another transfer" in ln for ln in self.logs))
        self.assertIsNotNone(state["finished_at"])
        self.assertEqual(self.original_download_requests(), [])
        self.assertEqual(self.uploads(), [self.new_name(D1)])

    def test_local_source_partial_and_quiet_is_resumed_once_then_adopted(self):
        path, exp = self.local_setup()
        data = self.clips[D1].read_bytes()
        path.write_bytes(data[:5000])
        old = time.time() - 3600
        os.utime(path, (old, old))
        calls = []

        def runner(args):
            calls.append(args)
            with open(path, "ab") as f:
                f.write(data[5000:])
            return 0

        o = self.orch(self.cfg(local_sources={D1: exp}), proc_lister=lambda: [], curl_runner=runner)
        self.assertEqual(o.run(only=[D1]), 0, "\n".join(self.logs[-12:]))
        self.assertEqual(len(calls), 1)
        self.assertIn("--continue-at", calls[0])
        self.assertEqual(self.uploads(), [self.new_name(D1)])

    def test_local_source_with_wrong_bytes_stops_unless_fallback_is_explicit(self):
        path, exp = self.local_setup()
        path.write_bytes(bytes(exp["size"]))
        with self.assertRaises(nr.StageFailed):
            self.orch(self.cfg(local_sources={D1: exp}), proc_lister=lambda: []).run(only=[D1])
        self.assertEqual(path.read_bytes(), bytes(exp["size"]))                       # left alone
        self.assertEqual(self.uploads(), [])
        o = self.orch(self.cfg(local_sources={D1: exp}, fallback_server_stream=True), proc_lister=lambda: [])
        self.assertEqual(o.run(only=[D1]), 0, "\n".join(self.logs[-12:]))
        self.assertTrue(self.original_download_requests())                             # streamed on the server instead

    def test_staged_copy_survives_an_interrupted_transfer(self):
        path, exp = self.local_setup()
        data = self.clips[D1].read_bytes()
        path.write_bytes(data)
        wd = self.workdir(D1)
        wd.mkdir(parents=True)
        (wd / "source.part").write_bytes(data[:7000])                                  # an earlier run died mid-transfer
        o = self.orch(self.cfg(local_sources={D1: exp}), proc_lister=lambda: [])
        self.assertEqual(o.run(only=[D1]), 0, "\n".join(self.logs[-12:]))
        self.assertTrue(any("from byte 7000" in ln for ln in self.logs))
        self.assertEqual(self.uploads(), [self.new_name(D1)])

    # ---- remote snippets: fail-closed checks
    def finalize_case(self, mutate=None, clip=None):
        clip = clip or self.clips[D1]
        wd = self.work / "repair-nyaphelia-case"
        shutil.rmtree(wd, ignore_errors=True)
        wd.mkdir(parents=True)
        subprocess.run([sys.executable, str(LINUX / "file_src.py"), str(clip), str(clip.stat().st_size),
                        str(wd / "m"), str(wd / "p"), str(wd / "walk.json")], stdout=subprocess.DEVNULL, check=True)
        subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-i", str(clip), "-map", "0:v:0", "-map", "0:a:0",
                        "-c", "copy", "-movflags", "+faststart", "-f", "mp4", "-y", str(wd / "remux.part.mp4")], check=True)
        walk = json.loads((wd / "walk.json").read_text())
        if mutate:
            mutate(walk)
            (wd / "walk.json").write_text(json.dumps(walk))
        remote = nr.Remote(self.cfg())
        return remote.python(nr.FINALIZE_PY, {
            "work_dir": wd.as_posix(), "part": (wd / "remux.part.mp4").as_posix(), "final": (wd / "final.mp4").as_posix(),
            "walk": (wd / "walk.json").as_posix(), "ffmpeg": "ffmpeg", "ffprobe": "ffprobe", "nice": [],
            "codecs": ["h264", "aac"], "tol": 5}, timeout=300), wd

    def test_finalize_accepts_a_clean_remux_with_exact_sample_counts(self):
        r, wd = self.finalize_case()
        self.assertTrue(r["ok"], r["problems"])
        self.assertEqual(r["data"]["samples"]["video"][0], r["data"]["samples"]["video"][1])
        self.assertEqual(r["data"]["samples"]["audio"][0], r["data"]["samples"]["audio"][1])
        self.assertTrue((wd / "final.mp4").exists() and not (wd / "remux.part.mp4").exists())

    def test_finalize_fails_closed_on_truncated_tail(self):
        r, wd = self.finalize_case(lambda w: w.update(tiles_exactly=False, pending={"skip": 5, "boxbuf": False, "hdr": 0}))
        self.assertFalse(r["ok"])
        self.assertTrue(any("tile" in p for p in r["problems"]), r["problems"])
        self.assertTrue((wd / "remux.part.mp4").exists() and not (wd / "final.mp4").exists(), "nothing renamed on failure")

    def test_finalize_fails_closed_on_gaps_overlaps_and_lost_samples(self):
        def gap(w):
            next(iter(w["tracks"].values())).update(discontinuities=1, gap_s=3.0)

        r, _ = self.finalize_case(gap)
        self.assertFalse(r["ok"])
        self.assertTrue(any("discontinuit" in p for p in r["problems"]), r["problems"])

        def lost(w):
            v = next(t for t in w["tracks"].values() if t["handler"] == "vide")
            v["samples"] += 1
        r, _ = self.finalize_case(lost)
        self.assertFalse(r["ok"])
        self.assertTrue(any("sample count" in p for p in r["problems"]), r["problems"])

        def short(w):
            a = next(t for t in w["tracks"].values() if t["handler"] == "soun")
            a["duration_s"] += 30
            a["last_end_s"] += 30
        r, _ = self.finalize_case(short)
        self.assertFalse(r["ok"])

    def pubverify(self, d, final=None, **kw):
        fin = json.loads((self.workdir(d) / "finalize.json").read_text()) if (self.workdir(d) / "finalize.json").exists() else None
        return fin

    def run_pubverify(self, misbehave=None, with_local=False):
        name = self.new_name(D1)
        self.arch.add(name, self.clips[D1])
        self.arch.misbehave = misbehave
        size = (self.arch.dir / name).stat().st_size
        return nr.Remote(self.cfg()).python(nr.PUBVERIFY_PY, {
            "url": self.arch.base + f"/download/{nr.ITEM}/" + urllib.parse.quote(name, safe=""),
            "final": (self.arch.dir / name).as_posix() if with_local else None, "size": size,
            "expected_duration": 5.0, "tol": 5, "fps": 25, "ffmpeg": "ffmpeg", "ffprobe": "ffprobe", "nice": []}, timeout=300)

    def test_public_verify_passes_with_and_without_a_local_copy(self):
        for local in (False, True):
            r = self.run_pubverify(with_local=local)
            self.assertTrue(r["ok"], r["problems"])
            for rg in r["ranges"].values():
                self.assertEqual(rg["http"], 206)
                self.assertRegex(rg["content_range"], r"^bytes \d+-\d+/\d+$")
        self.assertIsNone(self.run_pubverify(with_local=False)["ranges"]["start"]["match"])

    def test_public_verify_requires_206_exact_content_range_and_exact_length_even_without_a_local_copy(self):
        for mode, expect in (("200", "expected 206"), ("badcr", "Content-Range"), ("long", "expected exactly")):
            r = self.run_pubverify(misbehave=mode, with_local=False)
            self.assertFalse(r["ok"], mode)
            self.assertTrue(any(expect in p for p in r["problems"]), (mode, r["problems"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
