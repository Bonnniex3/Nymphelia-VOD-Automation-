#!/usr/bin/env python3
r"""Sequential repair of the zero-duration NYMPHELIA-GAMING26 uploads (PC orchestrator).

Runs on the Windows PC. Everything heavy happens on the VPS through the already-installed
ffmpeg / ffprobe / `ia`, driven over SSH. Credentials never leave the server: this program
never reads ia.ini, .env or config.json, only passes the work to the server's own `ia`.

For each date, newest first and strictly one at a time:

  plan      public archive.org metadata -> the broken original (length 0), its size/md5,
            the new name "[MM-DD-YY](2) <title>" (same convention as the Nov 30 / Dec 4 repairs)
  source    server mode : the VPS streams the original over HTTP range requests
            local mode  : a verified PC copy (2026-11-27) is adopted and staged to the VPS;
                          never while another process (the parent's curl) is writing it
  remux     detached job on the VPS: streamer(md5 + container walk) | ffmpeg -c copy +faststart
  finalize  ffprobe + decode checks (start/middle/end), duration == container walk, md5, rename
  upload    detached `ia upload` under the NEW name only (the original is never touched)
  publish   wait until archive.org lists the new file with the same size and md5
  verify    public byte ranges == local bytes, public ffprobe + decode
  cleanup   delete only our own scratch (remux output / staged source) -> free the disk

Safety rules enforced in code: one orchestrator at a time (lock), disk gate before every
heavy stage, no new stage while the live recorder is busy, abort (and later retry) when the
recorder is live and free space gets low, uploads only after a fresh metadata check shows the
name is absent, remote deletes only inside /srv/vodwork/repair-nyaphelia-*.

Commands:
  plan        read-only: archive plan, recorder/disk facts, local source state
  status      show the saved state
  preflight   read-only check of the remote tools
  run         do the work (resumable: just run it again after any interruption)
  reset       forget one date and delete its scratch on the VPS (refuses if it is uploaded)
"""
from __future__ import annotations

import argparse
import base64
import dataclasses
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import zlib
from dataclasses import dataclass
from pathlib import Path

ITEM = "NYMPHELIA-GAMING26"
GiB = 1024 ** 3
HERE = Path(__file__).resolve().parent

# Confirmed by the owner, newest first. Nov 30 and Dec 4 are already repaired.
TARGET_DATES = (
    "2026-11-27", "2026-11-20", "2026-11-06", "2026-11-02", "2026-10-30",
    "2026-10-26", "2026-10-19", "2026-09-25", "2026-09-18", "2026-09-11",
)
# Sources the parent is downloading on this PC (public archive.org URL, resumable curl).
KNOWN_LOCAL_SOURCES = {
    "2026-11-27": {"size": 9816964314, "md5": "163f232a6f5d0d03f6711e6a9a934e58"},
}
STAGES = ("planned", "source", "remux", "finalize", "upload", "publish", "public-verify", "cleanup", "done")
FLAGGED = "needs-public-verification"
TRANSFER_TOOLS = ("curl", "wget", "aria2c")
SHELLS = ("powershell", "pwsh", "cmd", "bash", "sh")


class Blocked(Exception):
    """Cannot proceed right now (gate/timeouts). State is saved; re-run to resume."""


class StageFailed(Exception):
    """A check failed. Nothing is deleted from the archive; the run stops."""


class Aborted(Exception):
    """A running remote job was stopped to protect the live recorder; it will be retried."""


class StopRequested(Exception):
    """--stop-after reached."""


# ----------------------------------------------------------------------------- config
def _default_local_root() -> Path:
    base = os.environ.get("LOCALAPPDATA") or str(Path.home() / "AppData" / "Local")
    return Path(base) / "NympheliaVodRepair"


@dataclass
class Config:
    item: str = ITEM
    base_url: str = "https://archive.org"
    ssh_exe: str = "ssh"
    ssh_target: str = "ubuntu@your-server"  # set NREPAIR_SSH_TARGET or pass --ssh-target
    ssh_opts: tuple = ("-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
                       "-o", "ServerAliveInterval=30", "-o", "ServerAliveCountMax=6")
    loopback: bool = False                      # tests: run the "remote" commands locally
    bash_exe: str = "bash"
    remote_python: str = "python3"
    work_root: str = "/srv/vodwork"
    rec_state: str = "/opt/vodsync/state/vodrec-nyaphelia.json"
    ia_bin: str = "/opt/vodsync/venv/bin/ia"
    ffmpeg: str = "ffmpeg"
    ffprobe: str = "ffprobe"
    nice: tuple = ("nice", "-n", "19", "ionice", "-c3")
    local_root: Path = dataclasses.field(default_factory=_default_local_root)
    state_dir: Path | None = None
    helpers: Path = HERE.parent / "linux"
    targets: tuple = TARGET_DATES
    local_sources: dict = dataclasses.field(default_factory=lambda: dict(KNOWN_LOCAL_SOURCES))
    codecs: tuple = ("h264", "aac")
    # disk / recorder protection
    margin_gb: float = 20.0          # free space that must remain after our stage's output
    live_floor_gb: float = 12.0      # recorder live + free below this -> abort our job
    abort_floor_gb: float = 8.0      # free below this -> abort our job whatever the recorder does
    # pacing
    poll_s: float = 45.0
    gate_poll_s: float = 120.0
    busy_poll_s: float = 30.0
    settle_s: float = 60.0           # a local file written within this window is "still downloading"
    gate_timeout_min: float = 720.0
    busy_timeout_min: float = 1440.0
    publish_timeout_h: float = 6.0
    publish_poll_s: float = 120.0
    landed_check_s: float = 600.0    # after a failed `ia upload`, how long to wait for the file to appear before retrying
    verify_retries: int = 3
    verify_retry_s: float = 600.0
    max_attempts: int = 3
    max_aborts: int = 8
    stage_retries: int = 20
    max_resumes: int = 5
    # behaviour switches
    keep_remote_final: bool = False
    defer_busy: bool = False
    fallback_server_stream: bool = False
    curl_exe: str | None = None

    def __post_init__(self):
        self.local_root = Path(self.local_root)
        if self.state_dir is None:
            self.state_dir = self.local_root / "orchestrator"
        self.state_dir = Path(self.state_dir)


# ----------------------------------------------------------------------------- small utils
def gib(n) -> float:
    return (n or 0) / GiB


def b64s(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def b64z(text: str) -> str:
    return base64.b64encode(zlib.compress(text.replace("\r\n", "\n").encode("utf-8"), 9)).decode("ascii")


def iso(ts=None) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(ts if ts is not None else time.time()))


def mmddyy(date: str) -> str:
    y, m, d = date.split("-")
    return f"{m}-{d}-{y[2:]}"


class Logger:
    def __init__(self, path: Path | None = None, echo=True):
        self.path, self.echo = path, echo
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)

    def __call__(self, *a):
        line = time.strftime("%Y-%m-%d %H:%M:%S ") + " ".join(str(x) for x in a)
        if self.echo:
            try:
                print(line, flush=True)
            except UnicodeEncodeError:
                print(line.encode("ascii", "replace").decode("ascii"), flush=True)
        if self.path:
            with open(self.path, "a", encoding="utf-8") as f:
                f.write(line + "\n")


# ----------------------------------------------------------------------------- state store
class StateStore:
    """Per-date progress, atomically written. Remote truth always wins; this is the memory."""

    def __init__(self, path: Path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            self.data = {"version": 1, "dates": {}}

    def get(self, date: str) -> dict:
        return self.data["dates"].setdefault(date, {"stage": "new", "history": []})

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp, self.path)

    def update(self, date: str, **kw):
        st = self.get(date)
        st.update(kw)
        st["updated"] = iso()
        self.save()

    def event(self, date: str, msg: str):
        st = self.get(date)
        st["history"] = (st["history"] + [f"{iso()} {msg}"])[-200:]
        st["updated"] = iso()
        self.save()


class RunLock:
    """One orchestrator at a time (prevents duplicate uploads). Stale locks are taken over."""

    def __init__(self, path: Path):
        self.path = path
        self.held = False

    @staticmethod
    def pid_alive(pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes

            kernel = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
            kernel.WaitForSingleObject.restype = wintypes.DWORD
            kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
            kernel.CloseHandle.restype = wintypes.BOOL
            synchronize, invalid_parameter, access_denied = 0x00100000, 87, 5
            signaled, wait_timeout = 0, 258
            handle = kernel.OpenProcess(synchronize, False, pid)
            if not handle:
                error = ctypes.get_last_error()
                if error == invalid_parameter:
                    return False
                if error == access_denied:
                    return True
                raise Blocked(f"could not check the run lock owner (pid {pid}, Windows error {error})")
            try:
                result = kernel.WaitForSingleObject(handle, 0)
                if result in (signaled, wait_timeout):
                    return result == wait_timeout
                raise Blocked(f"could not check the run lock owner (pid {pid}, Windows error {ctypes.get_last_error()})")
            finally:
                kernel.CloseHandle(handle)
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        for _ in range(2):
            try:
                fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
                os.write(fd, f"{os.getpid()} {iso()}\n".encode())
                os.close(fd)
                self.held = True
                return
            except FileExistsError:
                try:
                    other = int(self.path.read_text().split()[0])
                except (OSError, ValueError, IndexError):
                    other = 0
                if other and self.pid_alive(other):
                    raise Blocked(f"another orchestrator is running (pid {other}); lock {self.path}")
                try:
                    self.path.unlink()
                except OSError:
                    pass
        raise Blocked(f"could not take the run lock {self.path}")

    def release(self):
        if self.held:
            try:
                self.path.unlink()
            except OSError:
                pass
            self.held = False

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *a):
        self.release()


# ----------------------------------------------------------------------------- archive.org (public, no credentials)
class Archive:
    def __init__(self, base_url: str, item: str, sleep=time.sleep):
        self.base, self.item, self.sleep = base_url.rstrip("/"), item, sleep

    def metadata(self, retries: int = 5) -> dict:
        last = None
        for i in range(retries):
            try:
                with urllib.request.urlopen(f"{self.base}/metadata/{self.item}", timeout=90) as r:
                    return json.load(r)
            except Exception as e:  # noqa: BLE001 - network flakiness is expected
                last = e
                self.sleep(5 * (i + 1))
        raise Blocked(f"archive.org metadata unreadable: {last}")

    def url(self, name: str) -> str:
        return f"{self.base}/download/{self.item}/" + urllib.parse.quote(name, safe="")


NAME_RE = re.compile(r"^\[(\d\d)-(\d\d)-(\d\d)\](\((\d+)\))? (.*)$", re.S)


@dataclass
class Plan:
    date: str
    status: str                 # todo | not-needed | new-exists | sibling-repaired | conflict | error
    reason: str = ""
    src_name: str = ""
    src_size: int = 0
    src_md5: str = ""
    new_name: str = ""
    new_listed: dict | None = None
    other_name: str = ""        # the already-listed file that explains a non-"todo" status
    work_dir: str = ""
    url: str = ""


def _length(f: dict) -> float:
    try:
        return float(f.get("length") or 0)
    except (TypeError, ValueError):
        return 0.0


def build_plan(meta: dict, date: str, cfg: Config, archive: Archive) -> Plan:
    tag = mmddyy(date)
    files = meta.get("files", [])
    originals, siblings = [], []
    for f in files:
        m = NAME_RE.match(f.get("name", ""))
        if not m or f.get("name", "").lower().endswith(".mp4") is False:
            continue
        if f"{m.group(1)}-{m.group(2)}-{m.group(3)}" != tag or f.get("source") != "original":
            continue
        (siblings if m.group(4) else originals).append(f)
    work_dir = f"{cfg.work_root}/repair-nyaphelia-{date.replace('-', '')}"
    if len(originals) != 1:
        return Plan(date, "error", f"expected exactly one original for {tag}, found {len(originals)}",
                    work_dir=work_dir)
    o = originals[0]
    m = NAME_RE.match(o["name"])
    new_name = f"[{tag}](2) {m.group(6)}"
    p = Plan(date, "todo", src_name=o["name"], src_size=int(o.get("size") or 0), src_md5=o.get("md5", ""),
             new_name=new_name, work_dir=work_dir, url=archive.url(o["name"]))
    if _length(o) > 0:
        p.status, p.reason, p.other_name = "not-needed", f"original unexpectedly has duration {o.get('length')}", o["name"]
        return p
    ours = next((s for s in siblings if s["name"] == new_name), None)
    p.new_listed = ours
    if ours is not None:
        p.other_name = new_name
        if _length(ours) > 0:
            p.status, p.reason = "new-exists", "the (2) file is already listed with a duration"
        else:
            p.status, p.reason = "conflict", "the (2) name is listed but has zero duration; refusing to touch it"
        return p
    good = [s["name"] for s in siblings if _length(s) > 0]
    if good:
        p.status, p.reason, p.other_name = "sibling-repaired", f"already repaired as {good[0]!r}", good[0]
    return p


# ----------------------------------------------------------------------------- pure decisions
def gate_decision(facts: dict, need_bytes: int, cfg: Config, require_idle: bool = True):
    """(ok, why). A stage may start only if the recorder is idle and disk stays above the margin."""
    free = facts.get("free")
    if free is None:
        return False, "cannot read free disk space on the server"
    rec = facts.get("recorder") or {}
    if require_idle:
        if rec.get("state") != "idle":
            return False, f"recorder is {rec.get('state')!r} ({rec.get('detail', '')})"
        if rec.get("pending"):
            return False, f"recorder still has {rec.get('pending')} upload(s) pending"
        if facts.get("foreign_uploads"):
            return False, f"another upload to the item is running (pids {facts['foreign_uploads']})"
    if free - need_bytes < cfg.margin_gb * GiB:
        return False, (f"free {gib(free):.1f} GB - need {gib(need_bytes):.1f} GB "
                       f"would leave < {cfg.margin_gb:g} GB margin")
    return True, "ok"


def watch_decision(facts: dict, cfg: Config):
    """Reason to stop our running job (None = carry on)."""
    free = facts.get("free")
    if free is None:
        return None
    if free < cfg.abort_floor_gb * GiB:
        return f"free space {gib(free):.1f} GB below the {cfg.abort_floor_gb:g} GB floor"
    rec = facts.get("recorder") or {}
    if rec.get("state") != "idle" and free < cfg.live_floor_gb * GiB:
        return (f"recorder is {rec.get('state')!r} and free space {gib(free):.1f} GB "
                f"is below the {cfg.live_floor_gb:g} GB live floor")
    return None


# ----------------------------------------------------------------------------- remote snippets (run on the VPS via `python3 - <b64>`; never stored there)
PROBE_PY = r'''
import sys, os, json, base64, shutil
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
D = p["work_dir"]
out = {"free": None, "recorder": {}, "jobs": {}, "files": {}, "docs": {}, "foreign_uploads": [], "writers": []}
try:
    out["free"] = shutil.disk_usage(p["work_root"]).free
except Exception as e:
    out["free_error"] = str(e)[:200]
try:
    d = json.load(open(p["rec_state"], encoding="utf-8"))
    try:
        pend = d.get("pendingUploads")
        pend = len(pend) if isinstance(pend, (list, dict)) else int(pend or 0)
    except Exception:
        pend = 0
    out["recorder"] = {"state": d.get("state"), "detail": str(d.get("detail", ""))[:80], "pending": pend}
except Exception as e:
    out["recorder"] = {"state": "unknown", "pending": 0, "error": str(e)[:120]}

def cmdlines():
    if not os.path.isdir("/proc/self"):
        return
    for q in os.listdir("/proc"):
        if q.isdigit():
            try:
                yield int(q), open("/proc/%s/cmdline" % q, "rb").read().replace(b"\0", b" ").decode("utf-8", "replace")
            except OSError:
                pass

def alive(pid, marker):
    if os.path.isdir("/proc/self"):
        try:
            c = open("/proc/%d/cmdline" % pid, "rb").read().replace(b"\0", b" ").decode("utf-8", "replace")
        except OSError:
            return False
        return marker in c
    import subprocess
    return subprocess.run(["bash", "-c", "kill -0 %d" % pid], capture_output=True).returncode == 0

def read(name, limit=20000):
    try:
        with open(os.path.join(D, name), "r", encoding="utf-8", errors="replace") as f:
            return f.read(limit)
    except OSError:
        return None

for job in p.get("jobs", []):
    pid_txt, rc_txt = read(job + ".pid"), read(job + ".rc")
    pid = int(pid_txt.strip()) if pid_txt and pid_txt.strip().isdigit() else None
    out["jobs"][job] = {"pid": pid, "rc": rc_txt.strip() if rc_txt is not None else None,
                        "alive": bool(pid and rc_txt is None and alive(pid, job + ".sh"))}
for name in p.get("files", []):
    try:
        out["files"][name] = os.path.getsize(os.path.join(D, name))
    except OSError:
        out["files"][name] = None
for name in p.get("docs", []):
    out["docs"][name] = read(name)
me = os.getpid()
for pid, c in cmdlines():
    if pid == me:
        continue
    if " upload " in c and p["item"] in c and D not in c:
        out["foreign_uploads"].append(pid)
    if "source.part" in c and "cat" in c:
        out["writers"].append(pid)
print(json.dumps(out))
'''

HASH_PY = r'''
import sys, json, base64, hashlib, os
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
h = hashlib.md5()
with open(p["path"], "rb") as f:
    while True:
        b = f.read(8 << 20)
        if not b:
            break
        h.update(b)
res = {"md5": h.hexdigest(), "size": os.path.getsize(p["path"])}
if p.get("write_doc"):
    with open(p["write_doc"], "w") as f:
        json.dump(res, f)
print(json.dumps(res))
'''

FINALIZE_PY = r'''
import sys, os, json, base64, hashlib, re, subprocess
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
D, part, final = p["work_dir"], p["part"], p["final"]
FF, FP, NICE = p["ffmpeg"], p["ffprobe"], p.get("nice") or []
res = {"ok": False, "problems": [], "warnings": [], "data": {}}

def run(cmd, timeout=7200):
    return subprocess.run(NICE + cmd, capture_output=True, text=True, errors="replace", timeout=timeout)

def bad(msg):
    res["problems"].append(msg)

def finish():
    res["ok"] = not res["problems"]
    print(json.dumps(res))
    sys.exit(0)

target = part if os.path.exists(part) else (final if os.path.exists(final) else None)
if target is None:
    bad("neither the remux output nor the final file exists"); finish()
size = os.path.getsize(target)
res["data"].update({"target": os.path.basename(target), "size": size})

try:
    walk = json.load(open(p["walk"], encoding="utf-8"))
except Exception as e:
    bad("walk.json unreadable: %s" % e); finish()
tracks = list(walk.get("tracks", {}).values())
vt = [t for t in tracks if t.get("handler") == "vide"]
at = [t for t in tracks if t.get("handler") == "soun"]
if walk.get("errors"): bad("container walk errors: %s" % walk["errors"][:3])
if not walk.get("fragments"): bad("container walk saw no fragments")
if len(tracks) != 2 or len(vt) != 1 or len(at) != 1: bad("source tracks are not exactly 1 video + 1 audio: %s" % [t.get("handler") for t in tracks])
# fail closed: a truncated tail or any gap/overlap means content is missing from the source or the repair
if not walk.get("tiles_exactly"): bad("source does not tile exactly (truncated last box/fragment: pending %s); a repair would silently drop the tail" % walk.get("pending"))
for t in tracks:
    if t.get("discontinuities"): bad("track %s has %d timestamp discontinuities (gap %.2fs, overlap %.2fs): content is missing or duplicated" % (t.get("handler"), t["discontinuities"], t.get("gap_s", 0), t.get("overlap_s", 0)))
if res["problems"]: finish()
expect = max(t["last_end_s"] for t in tracks) - min(t["first_start_s"] for t in tracks)
res["data"]["expected_duration"] = round(expect, 3)

pr = run([FP, "-v", "error", "-show_entries", "format=duration,size,format_name:stream=index,codec_type,codec_name,width,height,r_frame_rate,duration", "-of", "json", target])
if pr.returncode:
    bad("ffprobe failed: %s" % pr.stderr[-300:]); finish()
info = json.loads(pr.stdout)
streams = info.get("streams", [])
vs = [s for s in streams if s.get("codec_type") == "video"]
au = [s for s in streams if s.get("codec_type") == "audio"]
if len(vs) != 1 or len(au) != 1 or vs[0].get("codec_name") != p["codecs"][0] or au[0].get("codec_name") != p["codecs"][1]:
    bad("unexpected streams: %s" % [(s.get("codec_type"), s.get("codec_name")) for s in streams]); finish()
try:
    dur = float(info["format"]["duration"])
except Exception:
    bad("output has no duration: %s" % info.get("format")); finish()
res["data"]["duration"] = dur
if dur <= 0 or abs(dur - expect) > p["tol"]:
    bad("duration %.2fs vs container walk %.2fs (tolerance %ss)" % (dur, expect, p["tol"]))
vd, ad = float(vs[0].get("duration", dur)), float(au[0].get("duration", dur))
res["data"].update({"video_duration": vd, "audio_duration": ad})
if abs(vd - ad) > 3:
    bad("audio/video drift: video %.2fs audio %.2fs" % (vd, ad))
# per-stream duration must match what the source's own fragments say
if abs(vd - vt[0]["duration_s"]) > 2 or abs(ad - at[0]["duration_s"]) > 2:
    bad("per-stream duration differs from the source fragments: video %.2fs vs %.2fs, audio %.2fs vs %.2fs" % (vd, vt[0]["duration_s"], ad, at[0]["duration_s"]))
# every source sample must be in the output: compare the source's trun sample counts with the output's packets
pc = run([FP, "-v", "error", "-count_packets", "-show_entries", "stream=index,codec_type,nb_read_packets", "-of", "json", target])
if pc.returncode:
    bad("ffprobe packet count failed: %s" % pc.stderr[-300:]); finish()
counts = {s["codec_type"]: int(s.get("nb_read_packets") or -1) for s in json.loads(pc.stdout).get("streams", [])}
res["data"]["samples"] = {"video": [vt[0]["samples"], counts.get("video")], "audio": [at[0]["samples"], counts.get("audio")]}
if counts.get("video") != vt[0]["samples"] or counts.get("audio") != at[0]["samples"]:
    bad("sample count mismatch (source fragments vs output packets): video %s vs %s, audio %s vs %s" % (vt[0]["samples"], counts.get("video"), at[0]["samples"], counts.get("audio")))
try:
    n, d = vs[0]["r_frame_rate"].split("/")
    fps = float(n) / float(d)
except Exception:
    fps = 30.0
res["data"]["fps"] = fps

atoms = []
with open(target, "rb") as f:
    pos = 0
    while pos < size and len(atoms) < 64:
        f.seek(pos)
        h = f.read(16)
        s, t = int.from_bytes(h[:4], "big"), h[4:8].decode("latin1")
        if s == 1:
            s = int.from_bytes(h[8:16], "big")
        if s < 8:
            break
        atoms.append((t, pos, s))
        pos += s
names = [a[0] for a in atoms]
if "moov" not in names or "mdat" not in names or names.index("moov") > names.index("mdat") or "moof" in names or pos != size:
    bad("atom layout is not a complete faststart, non-fragmented file: %s" % atoms[:8])
res["data"]["atoms"] = atoms[:8]
if res["problems"]: finish()

w = min(20.0, dur / 4.0)
points = {"start": 0.0, "middle": max(0.0, dur / 2.0 - w / 2.0), "end": max(0.0, dur - w - min(20.0, dur * 0.1))}
checks = {}
for label, t in points.items():
    row = {}
    for kind, mp in (("video", "0:v:0"), ("audio", "0:a:0")):
        r = run([FF, "-hide_banner", "-v", "error", "-nostdin", "-ss", "%.3f" % t, "-t", "%.3f" % w, "-i", target, "-map", mp, "-f", "null", "-progress", "pipe:1", "-"])
        fr = re.findall(r"frame=(\d+)", r.stdout)
        ot = re.findall(r"out_time_us=(\d+)", r.stdout)
        row[kind] = {"rc": r.returncode, "stderr": r.stderr[-200:], "frames": int(fr[-1]) if fr else 0, "seconds": round(int(ot[-1]) / 1e6, 2) if ot else 0.0}
    checks[label] = {"at": round(t, 2), **row}
    v, a = row["video"], row["audio"]
    if v["rc"] or a["rc"] or v["stderr"].strip() or a["stderr"].strip():
        bad("decode errors at %s: %s" % (label, row))
    elif v["frames"] < 0.85 * fps * w or a["seconds"] < 0.85 * w:
        bad("too little decoded at %s: video %d frames, audio %.1fs (window %.1fs @ %.1ffps)" % (label, v["frames"], a["seconds"], w, fps))
res["data"]["decode"] = checks
if res["problems"]: finish()

if target == part:
    if os.path.exists(final):
        bad("final file already exists next to the part file"); finish()
    os.rename(part, final)
h = hashlib.md5()
with open(final, "rb") as f:
    while True:
        b = f.read(8 << 20)
        if not b: break
        h.update(b)
res["data"]["md5"] = h.hexdigest()
res["data"]["final"] = os.path.basename(final)
with open(os.path.join(D, "finalize.json"), "w", encoding="utf-8") as f:
    json.dump(res["data"], f)
finish()
'''

PUBVERIFY_PY = r'''
import sys, os, json, base64, re, subprocess, urllib.request
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
url, final, size, expect, tol = p["url"], p.get("final"), p["size"], p["expected_duration"], p["tol"]
FF, FP, NICE = p["ffmpeg"], p["ffprobe"], p.get("nice") or []
fps = p.get("fps") or 30.0
res = {"ok": False, "problems": [], "ranges": {}, "decode": {}, "public_duration": None}

def run(cmd, timeout=900):
    return subprocess.run(NICE + cmd, capture_output=True, text=True, errors="replace", timeout=timeout)

n = min(1 << 20, size)
for label, a in (("start", 0), ("middle", max(0, size // 2 - n // 2)), ("end", size - n)):
    b = a + n - 1
    want_cr = "bytes %d-%d/%d" % (a, b, size)
    try:
        req = urllib.request.Request(url, headers={"Range": "bytes=%d-%d" % (a, b)})
        with urllib.request.urlopen(req, timeout=120) as r:
            data, code, cr = r.read(n + 1), r.status, r.headers.get("Content-Range")   # bounded read: n+1 exposes an over-long body
        match = None
        if final and len(data) == n:
            with open(final, "rb") as f:
                f.seek(a); match = (f.read(n) == data)
        res["ranges"][label] = {"range": "%d-%d" % (a, b), "http": code, "content_range": cr, "bytes": len(data), "match": match}
        # required with or without a local copy: 206, the exact Content-Range (which carries the exact total size) and exactly n bytes
        if code != 206:
            res["problems"].append("range %s: http %s, expected 206" % (label, code))
        if cr != want_cr:
            res["problems"].append("range %s: Content-Range %r, expected %r" % (label, cr, want_cr))
        if len(data) != n:
            res["problems"].append("range %s: got %d bytes, expected exactly %d" % (label, len(data), n))
        if match is False:
            res["problems"].append("range %s: bytes differ from the local file" % label)
    except Exception as e:
        res["ranges"][label] = {"error": str(e)[:200]}
        res["problems"].append("range %s failed: %s" % (label, e))

pp = run([FP, "-v", "error", "-show_entries", "format=duration,size", "-of", "json", url], timeout=300)
if pp.returncode:
    res["problems"].append("public ffprobe failed: %s" % pp.stderr[-200:])
else:
    info = json.loads(pp.stdout)
    pd = float(info["format"]["duration"])
    res["public_duration"] = pd
    if pd <= 0 or abs(pd - expect) > tol:
        res["problems"].append("public duration %.2fs vs expected %.2fs" % (pd, expect))
    w = min(10.0, pd / 4.0)
    pts = {"start": 0.0, "middle": max(0.0, pd / 2 - w / 2), "end": max(0.0, pd - w - min(20.0, pd * 0.1))}
    for label, t in pts.items():
        r = run([FF, "-hide_banner", "-v", "error", "-nostdin", "-ss", "%.3f" % t, "-t", "%.3f" % w, "-i", url, "-f", "null", "-progress", "pipe:1", "-"], timeout=900)
        fr = re.findall(r"frame=(\d+)", r.stdout)
        frames = int(fr[-1]) if fr else 0
        res["decode"][label] = {"rc": r.returncode, "stderr": r.stderr[-200:], "frames": frames}
        if r.returncode or r.stderr.strip() or frames < 0.8 * fps * w:
            res["problems"].append("public decode %s: rc %s frames %d stderr %r" % (label, r.returncode, frames, r.stderr[-100:]))
res["ok"] = not res["problems"]
print(json.dumps(res))
'''

KILL_PY = r'''
import sys, os, json, base64, signal, time
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
D, job = p["work_dir"], p["job"]
try:
    pid = int(open(os.path.join(D, job + ".pid")).read().strip())
except Exception:
    print(json.dumps({"killed": False, "why": "no pid file"})); sys.exit(0)
if not os.path.isdir("/proc/self"):
    import subprocess
    subprocess.run(["bash", "-c", "kill %d" % pid], capture_output=True)
    print(json.dumps({"killed": True, "pids": [pid], "mode": "bash"})); sys.exit(0)
try:
    cmd = open("/proc/%d/cmdline" % pid, "rb").read().replace(b"\0", b" ").decode("utf-8", "replace")
except OSError:
    print(json.dumps({"killed": False, "why": "not running"})); sys.exit(0)
if job + ".sh" not in cmd:
    print(json.dumps({"killed": False, "why": "pid is not our job"})); sys.exit(0)
parents = {}
for q in os.listdir("/proc"):
    if q.isdigit():
        try:
            parents[int(q)] = int(open("/proc/%s/stat" % q).read().rsplit(")", 1)[1].split()[1])
        except Exception:
            pass
tree = {pid}
grew = True
while grew:
    grew = False
    for c, par in parents.items():
        if par in tree and c not in tree:
            tree.add(c); grew = True
for q in sorted(tree, reverse=True):
    try: os.kill(q, signal.SIGTERM)
    except OSError: pass
time.sleep(5)
for q in sorted(tree, reverse=True):
    if os.path.isdir("/proc/%d" % q):
        try: os.kill(q, signal.SIGKILL)
        except OSError: pass
print(json.dumps({"killed": True, "pids": sorted(tree)}))
'''

CLEAN_PY = r'''
import sys, os, json, base64
p = json.loads(base64.b64decode(sys.argv[1]).decode("utf-8"))
D, root = os.path.realpath(p["work_dir"]), os.path.realpath(p["work_root"])
removed = []
if D.startswith(root + os.sep + "repair-nyaphelia-") and os.path.isdir(D):
    for name in p["names"]:
        if os.sep in name or "/" in name or name in ("", ".", ".."):
            continue
        path = os.path.join(D, name)
        if os.path.isfile(path):
            os.remove(path)
            removed.append(name)
import shutil
print(json.dumps({"removed": removed, "free": shutil.disk_usage(root).free}))
'''

# ----------------------------------------------------------------------------- remote transport
class Remote:
    """Runs bash / python on the VPS over ssh (or locally for tests). The script travels on
    stdin, so no quoting problems and no files are written to the server's code directories."""

    def __init__(self, cfg: Config, sleep=time.sleep, log=None):
        self.cfg, self.sleep, self.log = cfg, sleep, log or (lambda *a: None)

    def _argv(self, remote_cmd: str, local_argv: list[str]) -> list[str]:
        if self.cfg.loopback:
            return local_argv
        return [self.cfg.ssh_exe, *self.cfg.ssh_opts, self.cfg.ssh_target, remote_cmd]

    def _run(self, argv, stdin: bytes, timeout, retries=3):
        last = None
        for i in range(retries + 1):
            try:
                r = subprocess.run(argv, input=stdin, capture_output=True, timeout=timeout)
            except subprocess.TimeoutExpired as e:
                raise Blocked(f"remote command timed out after {timeout}s") from e
            out = r.stdout.decode("utf-8", "replace")
            err = r.stderr.decode("utf-8", "replace")
            if r.returncode == 255 and not self.cfg.loopback and i < retries:   # ssh itself failed
                last = err.strip()[-200:]
                self.log(f"ssh failed ({last}); retry {i + 1}/{retries}")
                self.sleep(5 * (i + 1))
                continue
            return r.returncode, out, err
        raise Blocked(f"ssh unreachable: {last}")

    def bash(self, script: str, timeout=300, retries=3):
        rc, out, err = self._run(self._argv("bash -s", [self.cfg.bash_exe, "-s"]),
                                 script.encode("utf-8"), timeout, retries)
        return rc, out, err

    def python(self, code: str, payload: dict, timeout=300, retries=3) -> dict:
        arg = b64s(json.dumps(payload))
        py = self.cfg.remote_python
        rc, out, err = self._run(self._argv(f"{py} - {arg}", [py, "-", arg]), code.encode("utf-8"), timeout, retries)
        lines = [ln for ln in out.splitlines() if ln.startswith("{")]
        if rc != 0 or not lines:
            raise StageFailed(f"remote python failed (rc {rc}): {(err or out).strip()[-400:]}")
        return json.loads(lines[-1])

    def popen_append(self, remote_path: str) -> subprocess.Popen:
        cmd = f"cat >> {shlex.quote(remote_path)}"
        return subprocess.Popen(self._argv(cmd, [self.cfg.bash_exe, "-c", cmd]),
                                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


# ----------------------------------------------------------------------------- job scripts
def bootstrap_code(helpers: Path, kind: str) -> str:
    """One `python -c` program carrying fragwalk + (stream_src | file_src), so nothing is installed."""
    main = "stream_src.py" if kind == "url" else "file_src.py"
    frag = (helpers / "fragwalk.py").read_text(encoding="utf-8")
    src = (helpers / main).read_text(encoding="utf-8")
    code = (
        "import sys, zlib, base64, types\n"
        'm = types.ModuleType("fragwalk")\n'
        f'exec(compile(zlib.decompress(base64.b64decode("{b64z(frag)}")).decode(), "fragwalk.py", "exec"), m.__dict__)\n'
        'sys.modules["fragwalk"] = m\n'
        f'src = zlib.decompress(base64.b64decode("{b64z(src)}")).decode()\n'
        f'sys.argv = ["{main}"] + sys.argv[1:]\n'
        f'exec(compile(src, "{main}", "exec"), {{"__name__": "__main__", "__file__": "/nonexistent/{main}"}})\n'
    )
    assert "'" not in code
    return code


def _nice(cfg: Config) -> str:
    return " ".join(shlex.quote(x) for x in cfg.nice)


def render_job_remux(cfg: Config, plan: Plan, mode: str) -> str:
    boot = bootstrap_code(cfg.helpers, "url" if mode == "server" else "file")
    nice = _nice(cfg)
    if mode == "server":
        head = f"URL=$(printf %s '{b64s(plan.url)}' | base64 -d)\n"
        src = f'"$URL" {plan.src_size}'
    else:
        head = ""
        src = f"source.mp4 {plan.src_size}"
    return f"""#!/bin/bash
set -u
export LC_ALL=C.UTF-8
D={shlex.quote(plan.work_dir)}
cd "$D" || exit 99
echo $$ > job-remux.pid
rm -f job-remux.rc src.md5 progress.txt walk.json remux.part.mp4
{head}{nice} {shlex.quote(cfg.remote_python)} -c '{boot}' {src} src.md5 progress.txt walk.json 2>>stream.log \\
 | {nice} {shlex.quote(cfg.ffmpeg)} -nostdin -hide_banner -loglevel warning -f mp4 -i pipe:0 -map 0:v:0 -map 0:a:0 -c copy -movflags +faststart -f mp4 -y remux.part.mp4 2>>ffmpeg.log
rcs=("${{PIPESTATUS[@]}}")
echo "${{rcs[0]}} ${{rcs[1]}}" > job-remux.rc.tmp
mv -f job-remux.rc.tmp job-remux.rc
"""


def render_job_upload(cfg: Config, plan: Plan) -> str:
    final = f"{plan.work_dir}/{plan.new_name}"
    assert plan.new_name != plan.src_name, "never upload over the original"
    return f"""#!/bin/bash
set -u
export LC_ALL=C.UTF-8
D={shlex.quote(plan.work_dir)}
cd "$D" || exit 99
echo $$ > job-upload.pid
rm -f job-upload.rc
FINAL=$(printf %s '{b64s(final)}' | base64 -d)
{_nice(cfg)} {shlex.quote(cfg.ia_bin)} upload {shlex.quote(cfg.item)} "$FINAL" --retries=10 > upload.log 2>&1 < /dev/null
echo $? > job-upload.rc.tmp
mv -f job-upload.rc.tmp job-upload.rc
"""


def render_launcher(cfg: Config, work_dir: str, job: str, body: str) -> str:
    assert work_dir.startswith(cfg.work_root + "/repair-nyaphelia-"), work_dir
    assert "NR_JOB_EOF" not in body
    d = shlex.quote(work_dir)
    return f"""set -eu
export LC_ALL=C.UTF-8
D={d}
mkdir -p "$D"
if [ -f "$D/{job}.pid" ] && [ ! -f "$D/{job}.rc" ] && kill -0 "$(cat "$D/{job}.pid")" 2>/dev/null; then echo already-running; exit 0; fi
rm -f "$D/{job}.rc" "$D/{job}.pid" "$D/{job}.out"
cat > "$D/{job}.sh" <<'NR_JOB_EOF'
{body}
NR_JOB_EOF
chmod 700 "$D/{job}.sh"
if command -v setsid >/dev/null 2>&1; then
  setsid nohup bash "$D/{job}.sh" >"$D/{job}.out" 2>&1 </dev/null &
else
  nohup bash "$D/{job}.sh" >"$D/{job}.out" 2>&1 </dev/null &
fi
sleep 1
echo started
"""


# ----------------------------------------------------------------------------- the PC-side source (2026-11-27)
class LocalSource:
    """Adopts the parent's resumable-curl download without ever fighting it.

    The file is opened read-only. We act only when no transfer tool touches it:
      busy      -> wait (never start another transfer for the same file)
      complete  -> verify size + md5 -> adopt
      partial   -> after a quiet period with no writer, resume with ONE controlled curl
      absent    -> blocked (or fall back to the server stream if explicitly allowed)
    """

    def __init__(self, cfg: Config, plan: Plan, expect: dict, st: dict, save, log,
                 sleep=time.sleep, now=time.time, proc_lister=None, curl_runner=None):
        self.cfg, self.plan, self.expect, self.st, self.save, self.log = cfg, plan, expect, st, save, log
        self.sleep, self.now = sleep, now
        self.dir = cfg.local_root / plan.date
        self.path = self.dir / "source.mp4"
        self.proc_lister = proc_lister or list_transfer_processes
        self.curl_runner = curl_runner or self._run_curl

    # -- detection
    def matching_procs(self):
        """pids of transfer tools that mention our file/dir/URL; None if processes cannot be listed."""
        try:
            procs = self.proc_lister()
        except Exception as e:  # noqa: BLE001
            self.log(f"cannot list processes ({e}); relying on file activity only")
            return None
        needles = {str(self.dir).lower().replace("/", "\\"), str(self.path).lower().replace("/", "\\"),
                   urllib.parse.quote(self.plan.src_name, safe="").lower()}
        hits = []
        for pr in procs:
            name = (pr.get("name") or "").lower()
            cmd = (pr.get("cmd") or "").lower().replace("/", "\\")
            is_tool = any(name.startswith(t) for t in TRANSFER_TOOLS)
            # a shell wrapper that carries the transfer command may relaunch it: count it as the writer too
            is_wrapper = any(name.startswith(s) for s in SHELLS) and any(t in cmd for t in TRANSFER_TOOLS)
            if (is_tool or is_wrapper) and any(n in cmd for n in needles):
                hits.append(int(pr["pid"]))
        return hits

    def inspect(self) -> dict:
        pids = self.matching_procs()
        try:
            stt = self.path.stat()
            size, mtime = stt.st_size, stt.st_mtime
        except OSError:
            size = mtime = None
        total = self.expect["size"]
        info = {"kind": "", "size": size, "pids": pids or [], "total": total}
        if pids:
            info["kind"] = "busy"
        elif size is None:
            info["kind"] = "absent"
        elif size > total:
            info["kind"] = "oversize"
        elif size == total:
            info["kind"] = "complete"
        else:
            quiet = self.cfg.settle_s * (2 if pids is None else 1)
            info["kind"] = "busy" if self.now() - mtime < quiet else "partial"
            info["why"] = "written recently" if info["kind"] == "busy" else ""
        return info

    # -- md5 of the adopted bytes (cached by size+mtime so a restart does not rehash 10 GB)
    def verify(self) -> bool:
        stt = self.path.stat()
        c = self.st.get("local_md5") or {}
        if c.get("size") == stt.st_size and c.get("mtime_ns") == stt.st_mtime_ns and c.get("md5"):
            return c["md5"] == self.expect["md5"]
        h, done, last = hashlib.md5(), 0, self.now()
        with open(self.path, "rb") as f:          # read-only
            while True:
                b = f.read(8 << 20)
                if not b:
                    break
                h.update(b)
                done += len(b)
                if self.now() - last > 30:
                    self.log(f"  hashing local source {done / stt.st_size:.0%}")
                    last = self.now()
        self.st["local_md5"] = {"size": stt.st_size, "mtime_ns": stt.st_mtime_ns, "md5": h.hexdigest()}
        self.save()
        return h.hexdigest() == self.expect["md5"]

    # -- controlled resume
    def curl_args(self):
        exe = self.cfg.curl_exe or "curl.exe"
        return [exe, "--fail", "--location", "--retry", "5", "--connect-timeout", "15",
                "--continue-at", "-", "--output", str(self.path), self.plan.url]

    def _run_curl(self, args):
        logf = self.cfg.state_dir / f"curl-resume-{self.plan.date}.log"
        with open(logf, "ab") as lf:
            return subprocess.run(args, stdout=lf, stderr=lf).returncode

    def acquire(self):
        """Path of a verified local copy, or None if the caller may stream from the server."""
        deadline = self.now() + self.cfg.busy_timeout_min * 60
        resumes, last_msg = 0, None
        while True:
            i = self.inspect()
            k = i["kind"]
            if k == "busy":
                msg = (f"local source busy ({'curl pid ' + ','.join(map(str, i['pids'])) if i['pids'] else i.get('why')}): "
                       f"{gib(i['size']):.2f}/{gib(i['total']):.2f} GB")
                if msg != last_msg or True:
                    self.log("  " + msg + "; waiting, not starting another transfer")
                last_msg = msg
                if self.now() > deadline:
                    raise Blocked("timed out waiting for the local download to finish")
                self.sleep(self.cfg.busy_poll_s)
            elif k == "complete":
                if self.verify():
                    self.log(f"  adopted local source {self.path} ({i['size']} bytes, md5 verified)")
                    return self.path
                return self._unusable(f"local source is the right size but md5 {self.st['local_md5']['md5']} != {self.expect['md5']}")
            elif k == "oversize":
                return self._unusable(f"local source is {i['size']} bytes, larger than expected {i['total']}")
            elif k == "absent":
                return self._unusable(f"no local source at {self.path} and no download running", absent=True)
            else:  # partial and quiet
                if resumes >= self.cfg.max_resumes:
                    raise StageFailed(f"local download still incomplete after {resumes} controlled resumes")
                if self.matching_procs():          # re-check right before acting
                    continue
                self.log(f"  local source partial ({gib(i['size']):.2f}/{gib(i['total']):.2f} GB), nothing writing it: "
                         f"controlled curl resume #{resumes + 1}")
                rc = self.curl_runner(self.curl_args())
                resumes += 1
                self.log(f"  curl exited {rc}")

    def _unusable(self, why: str, absent=False):
        if self.cfg.fallback_server_stream:
            self.log(f"  {why}; falling back to a server-side stream (explicitly allowed)")
            return None
        if absent:
            raise Blocked(why + " (start the download, or pass --fallback-server-stream)")
        raise StageFailed(why + " (file left untouched; pass --fallback-server-stream to stream from the server instead)")


def list_transfer_processes():
    """[{pid,name,cmd}] for curl/wget/aria2c. Windows: CIM via PowerShell; elsewhere: ps."""
    if os.name == "nt":
        ps = ("Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^(curl|wget|aria2c)' -or "
              "($_.Name -match '^(powershell|pwsh|cmd|bash|sh)' -and $_.CommandLine -match '(curl|wget|aria2c)') } | "
              "Select-Object ProcessId,Name,CommandLine | ConvertTo-Json -Compress")
        r = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
                           capture_output=True, text=True, timeout=60)
        if r.returncode != 0:
            raise RuntimeError(r.stderr.strip()[-200:])
        txt = r.stdout.strip()
        if not txt:
            return []
        data = json.loads(txt)
        data = data if isinstance(data, list) else [data]
        return [{"pid": d["ProcessId"], "name": d["Name"], "cmd": d.get("CommandLine") or ""} for d in data]
    r = subprocess.run(["ps", "-eo", "pid=,comm=,args="], capture_output=True, text=True, timeout=30)
    out = []
    for ln in r.stdout.splitlines():
        parts = ln.strip().split(None, 2)
        if len(parts) >= 2 and parts[0].isdigit():
            out.append({"pid": int(parts[0]), "name": parts[1], "cmd": parts[2] if len(parts) > 2 else ""})
    return out


# ----------------------------------------------------------------------------- orchestrator
class Orchestrator:
    FILES = ("source.mp4", "source.part", "remux.part.mp4")
    DOCS = ("walk.json", "finalize.json", "staged.json", "progress.txt", "src.md5", "public-verify.json")
    JOBS = ("job-remux", "job-upload")

    def __init__(self, cfg: Config, remote: Remote | None = None, archive: Archive | None = None,
                 store: StateStore | None = None, log=None, sleep=time.sleep, now=time.time,
                 proc_lister=None, curl_runner=None, stop_after: str | None = None):
        self.cfg = cfg
        self.log = log or Logger(cfg.state_dir / "orchestrator.log")
        self.sleep, self.now = sleep, now
        self.remote = remote or Remote(cfg, sleep=sleep, log=self.log)
        self.archive = archive or Archive(cfg.base_url, cfg.item, sleep=sleep)
        self.store = store or StateStore(cfg.state_dir / "state.json")
        self.proc_lister, self.curl_runner = proc_lister, curl_runner
        self.stop_after = stop_after

    # ---- remote facts
    def facts(self, plan: Plan) -> dict:
        return self.remote.python(PROBE_PY, {
            "work_root": self.cfg.work_root, "work_dir": plan.work_dir, "rec_state": self.cfg.rec_state,
            "item": self.cfg.item, "jobs": list(self.JOBS),
            "files": list(self.FILES) + [plan.new_name], "docs": list(self.DOCS)})

    def _mark(self, plan: Plan, stage: str, note: str = ""):
        self.store.update(plan.date, stage=stage)
        self.store.event(plan.date, f"{stage} {note}".strip())
        self.log(f"[{plan.date}] {stage} {note}".rstrip())
        if self.stop_after == stage:
            raise StopRequested(stage)

    def _doc(self, facts: dict, name: str):
        txt = (facts.get("docs") or {}).get(name)
        try:
            return json.loads(txt) if txt else None
        except ValueError:
            return None

    # ---- gate & watch
    def gate(self, plan: Plan, need_bytes: int, what: str, require_idle=True) -> dict:
        deadline = self.now() + self.cfg.gate_timeout_min * 60
        last = None
        while True:
            f = self.facts(plan)
            ok, why = gate_decision(f, need_bytes, self.cfg, require_idle)
            if ok:
                return f
            if why != last:
                self.log(f"  gate ({what}): waiting - {why}")
                last = why
            if self.now() > deadline:
                raise Blocked(f"gate for {what} not open after {self.cfg.gate_timeout_min:g} min: {why}")
            self.sleep(self.cfg.gate_poll_s)

    def kill_job(self, plan: Plan, job: str):
        r = self.remote.python(KILL_PY, {"work_dir": plan.work_dir, "job": job})
        self.log(f"  stopped {job}: {r}")

    def wait_job(self, plan: Plan, job: str, label: str, launched: float, watch: bool = True) -> dict:
        """Poll a detached job. `watch` stops it if the live recorder needs the disk (uploads use none)."""
        while True:
            f = self.facts(plan)
            j = f["jobs"].get(job, {})
            if j.get("rc") is not None:
                return f
            if not j.get("alive"):
                if self.now() - launched < 30 and j.get("pid") is None:
                    self.sleep(2)
                    continue
                return f                      # died without an rc: caller treats it as failed
            reason = watch_decision(f, self.cfg) if watch else None
            if reason:
                self.log(f"  {label}: protecting the recorder - {reason}; stopping the job")
                self.kill_job(plan, job)
                raise Aborted(reason)
            prog = (f["docs"].get("progress.txt") or "").split()
            part = f["files"].get("remux.part.mp4") or 0
            pct = f"{int(prog[0]) / int(prog[1]):.0%} read, " if len(prog) >= 2 and prog[0].isdigit() and prog[1].isdigit() else ""
            self.log(f"  {label}: running - {pct}output {gib(part):.2f} GB, free {gib(f['free']):.1f} GB, "
                     f"recorder {f['recorder'].get('state')}")
            self.sleep(self.cfg.poll_s)

    def launch(self, plan: Plan, job: str, body: str) -> float:
        rc, out, err = self.remote.bash(render_launcher(self.cfg, plan.work_dir, job, body), timeout=120)
        if rc != 0 or not out.strip().endswith(("started", "already-running")):
            raise StageFailed(f"could not launch {job}: rc {rc} {(err or out).strip()[-300:]}")
        return self.now()

    # ---- stages
    def ensure_source(self, plan: Plan, st: dict, mode: str):
        """Stage a verified PC copy in local mode. Verify remote sources during remux."""
        if mode == "server":
            return
        f = self.facts(plan)
        if self._staged_ok(plan, f):
            return
        ls = LocalSource(self.cfg, plan, self.cfg.local_sources[plan.date], st, self.store.save, self.log,
                         sleep=self.sleep, now=self.now, proc_lister=self.proc_lister, curl_runner=self.curl_runner)
        path = ls.acquire()
        if path is None:
            raise _FallbackToServer()
        self.stage_to_remote(plan, path)

    def _staged_ok(self, plan: Plan, f: dict) -> bool:
        doc = self._doc(f, "staged.json")
        return bool(doc and doc.get("md5") == plan.src_md5 and f["files"].get("source.mp4") == plan.src_size)

    def stage_to_remote(self, plan: Plan, path: Path):
        D, total = plan.work_dir, plan.src_size
        part, final = f"{D}/source.part", f"{D}/source.mp4"
        self.remote.bash(f"mkdir -p {shlex.quote(D)}", timeout=60)
        bad_hash = 0
        for _ in range(self.cfg.stage_retries):
            f = self.facts(plan)
            if self._staged_ok(plan, f):
                return
            have_final = f["files"].get("source.mp4")
            if have_final == total:
                h = self.remote.python(HASH_PY, {"path": final, "write_doc": f"{D}/staged.json"}, timeout=3600)
                if h["md5"] == plan.src_md5:
                    self.log(f"  staged copy verified on the server (md5 {h['md5']})")
                    return
                bad_hash += 1
                if bad_hash > 1:
                    raise StageFailed("staged copy md5 mismatch twice")
                self.log("  staged copy md5 mismatch; discarding and resending")
                self.remote.bash(f"rm -f {shlex.quote(final)} {shlex.quote(part)} {shlex.quote(D + '/staged.json')}")
                continue
            off = f["files"].get("source.part") or 0
            if off > total:
                self.remote.bash(f"rm -f {shlex.quote(part)}")
                continue
            if off == total:
                self.remote.bash(f"mv -f {shlex.quote(part)} {shlex.quote(final)}")
                continue
            if f.get("writers"):
                self.log("  an earlier transfer is still closing its connection; waiting")
                self.sleep(5)
                continue
            self.gate(plan, (total - off) * 2 + total // 50, "staging the local source")
            self._send(plan, path, part, off)
        raise StageFailed("staging the local source did not finish")

    def _send(self, plan: Plan, path: Path, remote_part: str, off: int):
        total = plan.src_size
        self.log(f"  staging local source to the server from byte {off} of {total}")
        p = self.remote.popen_append(remote_part)
        sent, t0, last_probe, last_log = off, self.now(), self.now(), self.now()
        try:
            with open(path, "rb") as f:            # read-only
                f.seek(off)
                while sent < total:
                    b = f.read(min(4 << 20, total - sent))
                    if not b:
                        break
                    p.stdin.write(b)
                    sent += len(b)
                    if self.now() - last_log > 30:
                        rate = (sent - off) / max(1.0, self.now() - t0) / 1e6
                        self.log(f"  staging {sent / total:.0%} ({rate:.1f} MB/s)")
                        last_log = self.now()
                    if self.now() - last_probe > 60:
                        last_probe = self.now()
                        reason = watch_decision(self.facts(plan), self.cfg)
                        if reason:
                            p.kill()
                            raise Aborted(reason)
            p.stdin.close()
            p.wait(timeout=300)
            if p.returncode:
                self.log(f"  remote append exited {p.returncode}: {p.stderr.read().decode('utf-8', 'replace')[-200:]}")
        except (BrokenPipeError, OSError, subprocess.TimeoutExpired) as e:
            self.log(f"  staging connection dropped ({e}); will resume from the server's size")
            with contextlib_suppress():
                p.kill()
            self.sleep(3)
        finally:
            with contextlib_suppress():
                p.kill() if p.poll() is None else None
            for h in (p.stdin, p.stderr):
                with contextlib_suppress():
                    h.close()

    def remux_verdict(self, plan: Plan, f: dict):
        """('ok'|'bad'|'running'|'none'|'died', detail)."""
        j = f["jobs"].get("job-remux", {})
        if j.get("rc") is None:
            if j.get("alive"):
                return "running", ""
            return ("died", "job vanished without an exit code") if (j.get("pid") or f["files"].get("remux.part.mp4")) else ("none", "")
        reasons = []
        if j["rc"].split() != ["0", "0"]:
            reasons.append(f"pipeline exit codes {j['rc']!r}")
        prog = (f["docs"].get("progress.txt") or "").split()
        if len(prog) < 3 or prog[2] != "DONE" or int(prog[0]) != plan.src_size:
            reasons.append(f"streamer did not finish the full source: {prog}")
        got = (f["docs"].get("src.md5") or "").strip()
        if got != plan.src_md5:
            reasons.append(f"source md5 {got!r} != archive.org {plan.src_md5!r}")
        if not f["files"].get("remux.part.mp4"):
            reasons.append("no remux output")
        return ("bad", "; ".join(reasons)) if reasons else ("ok", "")

    def ensure_remux(self, plan: Plan, st: dict, mode: str):
        attempts = aborts = 0
        while True:
            f = self.facts(plan)
            if f["files"].get(plan.new_name) or self._doc(f, "finalize.json"):
                return
            verdict, why = self.remux_verdict(plan, f)
            if verdict == "ok":
                return
            if verdict == "running":
                launched = self.now() - 31
            else:
                if verdict in ("bad", "died"):
                    attempts += 1
                    self.store.event(plan.date, f"remux attempt failed: {why}")
                    self.log(f"  remux attempt failed: {why}")
                    if attempts >= self.cfg.max_attempts:
                        raise StageFailed(f"remux failed {attempts} times: {why}")
                    self.remote.bash(f"rm -f {shlex.quote(plan.work_dir)}/remux.part.mp4", timeout=60)
                need = plan.src_size + plan.src_size // 50
                self.gate(plan, need, "remux")
                launched = self.launch(plan, "job-remux", render_job_remux(self.cfg, plan, mode))
                self.log(f"  remux job started ({mode} source)")
            try:
                f = self.wait_job(plan, "job-remux", "remux", launched)
            except Aborted as a:
                aborts += 1
                self.store.event(plan.date, f"remux aborted: {a}")
                if aborts > self.cfg.max_aborts:
                    raise Blocked(f"remux aborted {aborts} times to protect the recorder")
                self.remote.bash(f"rm -f {shlex.quote(plan.work_dir)}/remux.part.mp4 {shlex.quote(plan.work_dir)}/job-remux.rc", timeout=60)
                self.sleep(self.cfg.gate_poll_s)
                continue

    def ensure_finalize(self, plan: Plan, st: dict) -> dict:
        f = self.facts(plan)
        fin = self._doc(f, "finalize.json")
        if fin and f["files"].get(plan.new_name) == fin.get("size"):
            return fin
        if fin and not f["files"].get(plan.new_name) and not f["files"].get("remux.part.mp4"):
            if self._listed(plan):                  # scratch already gone but the upload is on archive.org
                return fin
            raise StageFailed("the verified output file is missing from the server and was never uploaded; "
                              "run `reset --date ...` to redo this date")
        r = self.remote.python(FINALIZE_PY, {
            "work_dir": plan.work_dir, "part": f"{plan.work_dir}/remux.part.mp4",
            "final": f"{plan.work_dir}/{plan.new_name}", "walk": f"{plan.work_dir}/walk.json",
            "ffmpeg": self.cfg.ffmpeg, "ffprobe": self.cfg.ffprobe, "nice": list(self.cfg.nice),
            "codecs": list(self.cfg.codecs), "tol": 5}, timeout=4 * 3600)
        for w in r.get("warnings", []):
            self.log(f"  warning: {w}")
            self.store.event(plan.date, f"warning: {w}")
        if not r["ok"]:
            raise StageFailed("output failed verification: " + " | ".join(r["problems"]))
        d = r["data"]
        self.log(f"  verified: {d['duration']:.2f}s (container walk {d['expected_duration']:.2f}s), "
                 f"{d['size']} bytes, md5 {d['md5']}")
        return d

    def _listed(self, plan: Plan):
        meta = self.archive.metadata()
        for f in meta.get("files", []):
            if f.get("name") == plan.new_name:
                return f
        return None

    def ensure_uploaded(self, plan: Plan, st: dict, fin: dict):
        """Upload under the NEW name only, and never twice: a fresh metadata check precedes every launch."""
        attempts = 0
        while True:
            listed = self._listed(plan)
            if listed:
                if int(listed.get("size", -1)) != fin["size"]:
                    raise StageFailed(f"the (2) name is listed with size {listed.get('size')} != {fin['size']}; not overwriting")
                self.log("  new file is already listed on archive.org; not uploading again")
                return
            f = self.facts(plan)
            j = f["jobs"].get("job-upload", {})
            if j.get("alive"):
                launched = self.now() - 31             # an earlier launch (this run or a crashed one) is still going
            elif j.get("rc") is not None and j["rc"].strip() == "0":
                return                                 # upload finished; publication is awaited next
            else:
                if j.get("rc") is not None or j.get("pid"):      # a previous attempt failed or vanished
                    attempts += 1
                    self.log(f"  upload job ended without success (rc {j.get('rc')}); checking whether it landed anyway")
                    if self._wait_listed(plan, self.cfg.landed_check_s):
                        continue
                    if attempts >= self.cfg.max_attempts:
                        raise StageFailed(f"upload failed {attempts} times (see upload.log on the server)")
                self.gate(plan, 0, "upload")
                if self._listed(plan):                 # fresh check immediately before uploading
                    continue
                launched = self.launch(plan, "job-upload", render_job_upload(self.cfg, plan))
                self.log("  upload job started")
            self.wait_job(plan, "job-upload", "upload", launched, watch=False)

    def _wait_listed(self, plan: Plan, seconds: float) -> bool:
        end = self.now() + seconds
        while self.now() < end:
            if self._listed(plan):
                return True
            self.sleep(self.cfg.publish_poll_s)
        return False

    def ensure_published(self, plan: Plan, fin: dict) -> dict:
        end = self.now() + self.cfg.publish_timeout_h * 3600
        while True:
            listed = self._listed(plan)
            if listed and int(listed.get("size", -1)) == fin["size"]:
                if listed.get("md5") and listed["md5"] != fin["md5"]:
                    raise StageFailed(f"published md5 {listed['md5']} != local {fin['md5']}")
                if listed.get("md5"):
                    if _length(listed) <= 0:
                        self.log("  listed, waiting for archive.org to read the duration")
                    else:
                        return listed
            if self.now() > end:
                raise Blocked("the new file did not become listed with matching md5/size in time")
            self.log("  waiting for archive.org to publish the new file")
            self.sleep(self.cfg.publish_poll_s)

    def ensure_public_verified(self, plan: Plan, fin: dict, local_present: bool) -> dict:
        last = None
        for i in range(self.cfg.verify_retries):
            r = self.remote.python(PUBVERIFY_PY, {
                "url": self.archive.url(plan.new_name), "final": f"{plan.work_dir}/{plan.new_name}" if local_present else None,
                "size": fin["size"], "expected_duration": fin["expected_duration"], "tol": 5, "fps": fin.get("fps"),
                "ffmpeg": self.cfg.ffmpeg, "ffprobe": self.cfg.ffprobe, "nice": list(self.cfg.nice)}, timeout=3600)
            if r["ok"]:
                self.remote.bash(f"cat > {shlex.quote(plan.work_dir + '/public-verify.json')} <<'NR_EOF'\n{json.dumps(r)}\nNR_EOF", timeout=60)
                return r
            last = r["problems"]
            self.log(f"  public verification attempt {i + 1} failed: {last}")
            if i + 1 < self.cfg.verify_retries:
                self.sleep(self.cfg.verify_retry_s)
        raise StageFailed(f"public verification failed: {last}")

    def cleanup(self, plan: Plan):
        names = ["remux.part.mp4", "source.part", "source.mp4"]
        if not self.cfg.keep_remote_final:
            names.append(plan.new_name)
        r = self.remote.python(CLEAN_PY, {"work_dir": plan.work_dir, "work_root": self.cfg.work_root, "names": names})
        self.log(f"  cleaned {r['removed']}; free {gib(r['free']):.1f} GB")

    # ---- one date
    def process(self, date: str):
        meta = self.archive.metadata()
        plan = build_plan(meta, date, self.cfg, self.archive)
        st = self.store.get(date)
        if st.get("stage") == "done":
            self.log(f"[{date}] already done in saved state")
            return
        if plan.status in ("error", "conflict"):
            raise StageFailed(f"[{date}] {plan.reason}")
        if plan.status in ("not-needed", "sibling-repaired"):
            self._flag(plan)
            return
        f0 = self.facts(plan)
        ours = self._doc(f0, "finalize.json")
        if plan.status == "new-exists" and not ours:
            self._flag(plan)          # no provenance of ours: metadata alone proves nothing about playback
            return
        if plan.status == "new-exists" and self._doc(f0, "public-verify.json"):
            # our own earlier run already passed public verification (only the saved state was lost)
            self.store.update(date, stage="done", result="verified-earlier", finished=iso())
            self.log(f"[{date}] already repaired and publicly verified by an earlier run of this tool")
            return
        local = date in self.cfg.local_sources
        mode = "local" if local else "server"
        self.log(f"[{date}] {plan.src_name!r} {gib(plan.src_size):.2f} GB -> {plan.new_name!r} ({mode} source)")
        self.store.update(date, plan={"src_name": plan.src_name, "size": plan.src_size, "md5": plan.src_md5,
                                      "new_name": plan.new_name, "work_dir": plan.work_dir, "mode": mode})
        self._mark(plan, "planned")
        if not ours:
            try:
                self.ensure_source(plan, st, mode)
            except _FallbackToServer:
                mode = "server"
                self.ensure_source(plan, st, mode)
            self._mark(plan, "source", f"({mode})")
            self.ensure_remux(plan, st, mode)
            self._mark(plan, "remux")
        fin = self.ensure_finalize(plan, st)
        self.store.update(date, result={"md5": fin["md5"], "size": fin["size"], "duration": fin["duration"]})
        self._mark(plan, "finalize", f"md5 {fin['md5']}")
        self.ensure_uploaded(plan, st, fin)
        self._mark(plan, "upload")
        listed = self.ensure_published(plan, fin)
        self._mark(plan, "publish", f"length {listed.get('length')}")
        f = self.facts(plan)
        local_present = bool(f["files"].get(plan.new_name))
        pv = self.ensure_public_verified(plan, fin, local_present)
        self._mark(plan, "public-verify", f"public duration {pv.get('public_duration')}")
        self.cleanup(plan)
        self._mark(plan, "cleanup")
        self.store.update(date, stage="done", finished=iso())
        self.log(f"[{date}] DONE: {plan.new_name!r} verified publicly; original untouched")

    def _flag(self, plan: Plan):
        """A repaired-looking file exists that this tool did not make (or the original is no longer
        zero-length). Never classified as verified from metadata alone, never replaced or modified."""
        url = self.archive.url(plan.other_name) if plan.other_name else ""
        self.store.update(plan.date, stage=FLAGGED, result="external",
                          flag={"reason": plan.reason, "file": plan.other_name, "url": url})
        self.store.event(plan.date, f"FLAGGED: {plan.reason}")
        self.log(f"[{plan.date}] NEEDS SEPARATE PUBLIC PLAYBACK VERIFICATION: {plan.reason}: {plan.other_name!r} "
                 f"({url}). Not marked done; not modified, not replaced.")

    # ---- the queue
    def run(self, only=None, max_files=None):
        dates = [d for d in self.cfg.targets if not only or d in only]
        pending = [d for d in dates if self.store.get(d).get("stage") != "done"]
        done = 0
        while pending and (max_files is None or done < max_files):
            d = self._pick(pending)
            try:
                self.process(d)
            except StopRequested as s:
                self.log(f"stopped after stage {s}")
                return 0
            pending.remove(d)
            done += 1
        left = [d for d in pending]
        flagged = [d for d in dates if self.store.get(d).get("stage") == FLAGGED]
        self.log("all requested dates are done" if not left else f"remaining: {left}")
        if flagged:
            self.log("NEEDS SEPARATE PUBLIC PLAYBACK VERIFICATION (not verified by this tool):")
            for d in flagged:
                fl = self.store.get(d)["flag"]
                self.log(f"  {d}: {fl['file']}  {fl['url']}  ({fl['reason']})")
            return 4
        return 0

    def _pick(self, pending):
        """Newest first. With --defer-busy a date whose local download is still running waits its turn last."""
        if not self.cfg.defer_busy or len(pending) == 1:
            return pending[0]
        for d in pending:
            if d in self.cfg.local_sources:
                meta = self.archive.metadata()
                plan = build_plan(meta, d, self.cfg, self.archive)
                if plan.status == "todo":
                    ls = LocalSource(self.cfg, plan, self.cfg.local_sources[d], self.store.get(d), self.store.save,
                                     self.log, sleep=self.sleep, now=self.now, proc_lister=self.proc_lister)
                    if ls.inspect()["kind"] == "busy":
                        self.log(f"[{d}] local download still running; deferring it behind the others")
                        continue
            return d
        return pending[0]


class _FallbackToServer(Exception):
    pass


def contextlib_suppress():
    import contextlib
    return contextlib.suppress(Exception)


# ----------------------------------------------------------------------------- CLI
def cmd_plan(o: Orchestrator, cfg: Config):
    meta = o.archive.metadata()
    print(f"{'date':<11}{'status':<17}{'size GB':>8}  {'source':<7} name")
    for d in cfg.targets:
        p = build_plan(meta, d, cfg, o.archive)
        src = "local" if d in cfg.local_sources else "server"
        print(f"{d:<11}{p.status:<17}{gib(p.src_size):>8.2f}  {src:<7} {p.src_name}")
        if p.reason:
            print(f"{'':<11}  -> {p.reason}")
        if p.status == "todo":
            print(f"{'':<11}  new name: {p.new_name}")
    probe = Plan(cfg.targets[0], "todo", work_dir=f"{cfg.work_root}/repair-nyaphelia-probe", new_name="x")
    try:
        f = o.facts(probe)
        rec = f["recorder"]
        print(f"\nserver: free {gib(f['free']):.1f} GB, recorder {rec.get('state')} (pending uploads {rec.get('pending')}), "
              f"foreign uploads {f['foreign_uploads']}")
    except Exception as e:  # noqa: BLE001
        print(f"\nserver facts unavailable: {e}")
    for d, exp in cfg.local_sources.items():
        p = build_plan(meta, d, cfg, o.archive)
        ls = LocalSource(cfg, p, exp, o.store.get(d), lambda: None, lambda *a: None, proc_lister=o.proc_lister)
        i = ls.inspect()
        print(f"local {d}: {i['kind']}, {i['size']}/{exp['size']} bytes, transfer pids {i['pids']}")
    return 0


def cmd_status(o: Orchestrator, cfg: Config):
    print(f"state file: {o.store.path}")
    for d in cfg.targets:
        st = o.store.data["dates"].get(d)
        if not st:
            print(f"{d}  (not started)")
            continue
        res = st.get("result")
        extra = f" {res}" if isinstance(res, dict) else (f" [{res}]" if res else "")
        print(f"{d}  {st.get('stage'):<14}{extra}  updated {st.get('updated', '')}")
        if st.get("flag"):
            print(f"{'':<12}NEEDS SEPARATE PUBLIC PLAYBACK VERIFICATION: {st['flag']['file']}  {st['flag']['url']}")
        if st.get("history"):
            print(f"{'':<12}last: {st['history'][-1]}")
    return 0


def cmd_preflight(o: Orchestrator, cfg: Config):
    script = (f"echo host=$(hostname); for t in {shlex.quote(cfg.ffmpeg)} {shlex.quote(cfg.ffprobe)} "
              f"{shlex.quote(cfg.remote_python)} base64; do command -v $t >/dev/null && echo ok:$t || echo MISSING:$t; done; "
              f"[ -x {shlex.quote(cfg.ia_bin)} ] && echo ok:ia || echo MISSING:ia; "
              f"command -v ionice >/dev/null && echo ok:ionice || echo MISSING:ionice; "
              f"command -v setsid >/dev/null && echo ok:setsid || echo note:no-setsid; "
              f"[ -d {shlex.quote(cfg.work_root)} ] && echo ok:work_root || echo MISSING:work_root")
    rc, out, err = o.remote.bash(script, timeout=60)
    print(out.strip() or err.strip())
    return 0 if "MISSING" not in out else 2


def cmd_reset(o: Orchestrator, cfg: Config, dates):
    for d in dates:
        meta = o.archive.metadata()
        p = build_plan(meta, d, cfg, o.archive)
        if p.new_listed or p.status == "new-exists":
            raise StageFailed(f"[{d}] the (2) file is on archive.org; refusing to reset")
        f = o.facts(p)
        if any(j.get("alive") for j in f["jobs"].values()):
            raise StageFailed(f"[{d}] a remote job is still running; stop it first")
        names = ["remux.part.mp4", "source.part", "source.mp4", "walk.json", "finalize.json", "staged.json",
                 "progress.txt", "src.md5", "job-remux.rc", "job-remux.pid", "job-upload.rc", "job-upload.pid", p.new_name]
        r = o.remote.python(CLEAN_PY, {"work_dir": p.work_dir, "work_root": cfg.work_root, "names": names})
        o.store.data["dates"].pop(d, None)
        o.store.save()
        print(f"[{d}] reset; removed {r['removed']}")
    return 0


def build_parser():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=("plan", "status", "preflight", "run", "reset"))
    ap.add_argument("--date", action="append", help="restrict to this date (YYYY-MM-DD); repeatable")
    ap.add_argument("--max-files", type=int, help="stop after this many dates")
    ap.add_argument("--stop-after", choices=STAGES[:-1], help="stop cleanly after this stage of the first date")
    ap.add_argument("--ssh-target", default=os.environ.get("NREPAIR_SSH_TARGET", Config.ssh_target))
    ap.add_argument("--local-root", default=None, help="default %%LOCALAPPDATA%%\\NympheliaVodRepair")
    ap.add_argument("--margin-gb", type=float, default=Config.margin_gb)
    ap.add_argument("--live-floor-gb", type=float, default=Config.live_floor_gb)
    ap.add_argument("--abort-floor-gb", type=float, default=Config.abort_floor_gb)
    ap.add_argument("--defer-busy", action="store_true", help="when the local download is still running, do other dates first")
    ap.add_argument("--fallback-server-stream", action="store_true",
                    help="if the local source is absent/corrupt (and not being written), stream it on the server instead")
    ap.add_argument("--keep-remote-final", action="store_true", help="keep the repaired file on the server after verification")
    ap.add_argument("--busy-timeout-min", type=float, default=Config.busy_timeout_min)
    return ap


def main(argv=None) -> int:
    a = build_parser().parse_args(argv)
    cfg = Config(ssh_target=a.ssh_target, margin_gb=a.margin_gb, live_floor_gb=a.live_floor_gb,
                 abort_floor_gb=a.abort_floor_gb, defer_busy=a.defer_busy, keep_remote_final=a.keep_remote_final,
                 fallback_server_stream=a.fallback_server_stream, busy_timeout_min=a.busy_timeout_min)
    if a.local_root:
        cfg = dataclasses.replace(cfg, local_root=Path(a.local_root), state_dir=None)
    if a.date:
        bad = [d for d in a.date if d not in cfg.targets]
        if bad:
            print(f"not a confirmed target date: {bad}", file=sys.stderr)
            return 2
    o = Orchestrator(cfg, stop_after=a.stop_after)
    try:
        if a.command == "plan":
            return cmd_plan(o, cfg)
        if a.command == "status":
            return cmd_status(o, cfg)
        if a.command == "preflight":
            return cmd_preflight(o, cfg)
        if a.command == "reset":
            if not a.date:
                print("reset needs --date", file=sys.stderr)
                return 2
            with RunLock(cfg.state_dir / "run.lock"):
                return cmd_reset(o, cfg, a.date)
        with RunLock(cfg.state_dir / "run.lock"):
            return o.run(only=a.date, max_files=a.max_files)
    except Blocked as e:
        o.log(f"BLOCKED: {e}  (state saved; run again to resume)")
        return 3
    except StageFailed as e:
        o.log(f"FAILED: {e}  (nothing was changed on archive.org; fix the cause and run again)")
        return 2
    except KeyboardInterrupt:
        o.log("interrupted; remote jobs keep running, run again to resume")
        return 130


if __name__ == "__main__":
    sys.exit(main())
