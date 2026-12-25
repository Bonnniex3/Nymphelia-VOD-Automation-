#!/usr/bin/env python3
"""
vodrec.py - live recorder for channels that must be captured as they stream.

Twitch mutes audio segments in saved VODs (DMCA), so for these channels the VOD
is not an acceptable source - the live HLS stream is. Anything this misses is
gone for good, and that single fact drives every choice below.

    wait for live -> streamlink | ffmpeg -> ia upload -> verify -> delete
                                                             -> deploy hook

Why fragmented MP4 (-movflags +frag_keyframe+empty_moov+default_base_moof):
a plain MP4 has no moov atom until ffmpeg exits cleanly, so a kill -9 mid-stream
leaves an unplayable file. Measured on this box against the same stream:
the plain capture (493 MB) died with "moov atom not found"; the fragmented one
(276 MB) reported a correct duration and decoded cleanly end to end. Every
fragment is self-contained, so a crash costs the last few seconds rather than
the whole stream. It also replaces +faststart, which rewrites the entire file
at the end - 20+ minutes of I/O on a 20 GB capture, during which a crash loses
everything, and disk this box does not have.

Low disk has hysteresis: a capture closes itself below reserveGB (default 2),
but a new part only starts once reserveGB + diskResumeGB (default 5) is free,
so a full disk waits for the uploader instead of cutting 30-second fragments.
State for the status page goes to stateDir/vodrec-<channel>.json.

Long-lived daemon (vodrec.service), not a timer job: it has to idle for days
and then run for seven hours straight.

    vodrec.py --channel nyaphelia
    vodrec.py --channel nyaphelia --dry-run   # resolve title/name, record nothing
    vodrec.py --channel nyaphelia --once      # one stream then exit (testing)
"""

import argparse
import collections
import inspect
import json
import logging
import os
import queue
import re
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    import fcntl
except ImportError:
    fcntl = None

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vodsync  # noqa: E402  - same directory; shared config and helpers

log = logging.getLogger("vodrec")

GB = vodsync.GB
CHECK_SECONDS = 30                      # how often to sample the growing file
MIN_KEEP_BYTES = 8 * 1024 ** 2          # smaller than this is a false start, not a stream
HEARTBEAT_SECONDS = 1800                # prove we're alive in the journal while idle
MAX_QUIET_FAILURES = 5                  # consecutive live-check failures before ERROR
STATE_REFRESH_SECONDS = 1800            # re-stamp the status file this often even if nothing changed
ACTIVE_REFRESH_SECONDS = 300            # refresh status file every 5 min while recording / disk-wait
STATE_RETRY_SECONDS = 60                # retry failed status writes after 60s, not 30 min
FREE_GB_REFRESH_DELTA = 0.5             # refresh status file when free space moves by >= 0.5 GB
DEFAULT_POLL_SECONDS = 30               # default Twitch poll cadence (overridable in config)
CRASH_RECHECK_SECONDS = 15              # fast re-check after abnormal streamlink/ffmpeg exit
DRAIN_STREAMLINK_TIMEOUT = 10           # grace for streamlink SIGTERM before SIGKILL
DRAIN_FFMPEG_TIMEOUT = 30               # grace for ffmpeg to flush fragmented MP4 EOF
DRAIN_KILL_TIMEOUT = 5                  # wait after SIGKILL to reap child
SHUTDOWN_UPLOAD_WAIT_SECONDS = 60       # bounded shutdown wait to stay well under TimeoutStopSec=180
INLINE_CONFIRM_TIMEOUT_MIN = 1          # brief inline confirm; longer lag handled asynchronously
UPLOAD_RETRY_BACKOFFS = (300, 900, 1800, 3600)  # 5m -> 15m -> 30m -> 60m bounded upload retries
IA_CACHE_TTL_SECONDS = 1800             # cache archive.org file list for 30 min while idle
RECENT_NAMES_TTL_SECONDS = 72 * 3600    # remember recent filenames for 72h against IA index lag
PENDING_CONFIRM_POLL_SECONDS = 900      # poll unconfirmed uploads every 15 min for deploy hook
PENDING_CONFIRM_MAX_AGE_SECONDS = 48 * 3600  # stop polling unconfirmed uploads after 48h
STDERR_TAIL_LINES = 20                  # bounded stderr capture lines per child process
STDERR_MAX_LINE_LEN = 256               # max characters stored per stderr line

_UNSET = object()
_STAMP_PREFIX_RE = re.compile(r"^(\[\d{1,2}-\d{1,2}-\d{2,4}\])(?:\(\d+\))?(.*)$")


# --------------------------------------------------------------------------
# small helpers
# --------------------------------------------------------------------------
def _safe_free_gb(path, default=None):
    try:
        return vodsync.free_gb(path)
    except OSError as exc:
        log.warning("  could not read disk free space for %s: %s", path, exc)
        return default


def _safe_file_size(path, default=0):
    try:
        return path.stat().st_size
    except OSError:
        return default


def _wait_quiet(proc, timeout):
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        pass


def _redact(text, secret):
    if secret and secret in text:
        return text.replace(secret, "[REDACTED]")
    return text


def _start_stderr_drain(pipe, buf, max_line_len=STDERR_MAX_LINE_LEN):
    """Drain a subprocess stderr pipe into a bounded deque on a daemon thread."""
    if pipe is None:
        return None

    def _reader():
        try:
            for raw in pipe:
                if isinstance(raw, bytes):
                    line = raw.decode("utf-8", errors="replace")
                else:
                    line = str(raw)
                line = line.strip()
                if line:
                    buf.append(line[:max_line_len])
        except (OSError, ValueError):
            pass
        finally:
            try:
                pipe.close()
            except OSError:
                pass

    t = threading.Thread(target=_reader, daemon=True)
    t.start()
    return t


def _write_streamlink_auth(auth_path, token):
    """Atomically write 0600 streamlink auth config, skipping if unchanged."""
    auth_path = Path(auth_path)
    content = f"twitch-api-header=Authorization=OAuth {token}\n"
    try:
        st = auth_path.stat()
        mode_ok = (os.name == "nt") or (stat.S_IMODE(st.st_mode) == 0o600)
        if mode_ok and auth_path.read_text(encoding="utf-8") == content:
            return auth_path
    except OSError:
        pass

    auth_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=auth_path.parent,
        prefix=auth_path.name + ".",
        suffix=".tmp",
    )
    try:
        if os.name != "nt":
            os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        if os.name != "nt":
            os.chmod(tmp_name, 0o600)
        os.replace(tmp_name, auth_path)
    except BaseException:
        Path(tmp_name).unlink(missing_ok=True)
        raise
    return auth_path


def _call_ia_confirms(item_id, filename, timeout_min=INLINE_CONFIRM_TIMEOUT_MIN,
                      expected_size=None, stop_event=None):
    """Call vodsync.ia_confirms compatibly with both old and extended signatures."""
    if stop_event is not None and stop_event.is_set():
        return False
    fn = vodsync.ia_confirms
    kwargs = {"timeout_min": timeout_min}
    try:
        params = inspect.signature(fn).parameters
        has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
        if expected_size is not None and (has_var_kw or "expected_size" in params):
            kwargs["expected_size"] = expected_size
        if stop_event is not None and (has_var_kw or "stop_event" in params):
            kwargs["stop_event"] = stop_event
    except (TypeError, ValueError):
        pass
    return fn(item_id, filename, **kwargs)


def cleanup_stale_state_temps(cfg, login):
    """Remove leftover *.tmp files from previous interrupted state writes."""
    state_dir = Path(cfg.get("stateDir", "/opt/vodsync/state"))
    if not state_dir.is_dir():
        return 0
    removed = 0
    patterns = (
        f"vodrec-{login}.json.*.tmp",
        f"vodrec-{login}-*.json.*.tmp",
    )
    for pat in patterns:
        for tmp in state_dir.glob(pat):
            try:
                tmp.unlink(missing_ok=True)
                removed += 1
            except OSError as exc:
                log.warning("  could not remove stale temp file %s: %s", tmp.name, exc)
    if removed:
        log.info("  cleaned up %d stale state temp file(s)", removed)
    return removed


# --------------------------------------------------------------------------
# twitch
# --------------------------------------------------------------------------
def live_info(login, token=None):
    """
    (is_live, title) in ONE gql call. RAISES on query failure.

    Deliberately not vodsync.is_live, which returns False on any exception.
    For a 4x/day sync that's fine; here it would be the Windows failure all
    over again - a broken API or DNS would read as "not live" forever and the
    daemon would archive nothing while looking perfectly healthy.

    broadcastSettings.title resolves whether or not she is live; stream.title
    does not exist on this schema and silently returns null.
    """
    q = "query($l:String!){user(login:$l){stream{id} broadcastSettings{title}}}"
    data = vodsync.gql(q, {"l": login}, token)
    if not isinstance(data, dict):
        raise RuntimeError(f"twitch returned invalid response for {login}")
    errors = data.get("errors")
    if errors:
        raise RuntimeError(f"twitch gql error for {login}: {errors}")
    user = (data.get("data") or {}).get("user")
    if user is None:
        raise RuntimeError(f"twitch returned no user for {login}")
    stream = user.get("stream")
    title = ((user.get("broadcastSettings") or {}).get("title") or "").strip()
    return bool(stream), (title or "untitled stream")


# --------------------------------------------------------------------------
# naming, recent-name ledger, archive.org cache, & deferred confirms
# --------------------------------------------------------------------------
def stamp_now(cfg):
    """
    Date stamp in the streamer's local timezone, NOT the VM's.

    The box runs UTC; her evening streams start after 18:00 local, which is
    the next day in UTC. Stamping those in UTC would put them a day ahead of
    the 33 files already in the item (named by the Windows box in local time)
    and scramble the site's date sort.
    """
    tz = ZoneInfo(cfg.get("timezone", "America/Mexico_City"))
    return datetime.now(timezone.utc).astimezone(tz).strftime("%m-%d-%y")


def part_suffix(path, suffix):
    """Swap the trailing extension without Path.stem, which mangles dotted titles."""
    return path.parent / (path.name[:-len(".mp4")] + suffix)


def _normalize_taken_name(name):
    low = name.lower()
    if low.endswith(".part.mp4"):
        return low[:-len(".part.mp4")] + ".mp4"
    return low


def _unique_final_path(work, base_name, recent=None, exclude=None):
    """Pick a non-colliding .mp4 path in `work` (and not in `recent`), using (2), (3)..."""
    exclude_low = exclude.name.lower() if exclude is not None else None
    taken = set()
    try:
        for p in work.glob("*.mp4"):
            if exclude_low is not None and p.name.lower() == exclude_low:
                continue
            taken.add(p.name.lower())
            taken.add(_normalize_taken_name(p.name))
    except OSError:
        pass
    if recent is not None:
        taken |= {n.lower() for n in recent}

    candidate = work / base_name
    if not candidate.exists() and base_name.lower() not in taken:
        return candidate

    m = _STAMP_PREFIX_RE.match(base_name)
    for n in range(2, 100):
        if m:
            alt = f"{m.group(1)}({n}){m.group(2)}"
        elif base_name.lower().endswith(".mp4"):
            alt = f"{base_name[:-4]} ({n}).mp4"
        else:
            alt = f"{base_name} ({n})"
        alt_path = work / alt
        if not alt_path.exists() and alt.lower() not in taken:
            return alt_path
    raise RuntimeError(f"could not find a free filename for {base_name}")


class RecentNames:
    """
    Session + persisted set of recently recorded/uploaded filenames (pruned after 72h).

    Prevents pick_name() from reusing a filename that was uploaded and deleted
    locally but has not yet appeared in archive.org's metadata index.
    """

    def __init__(self, cfg, login, ttl_seconds=RECENT_NAMES_TTL_SECONDS, enabled=True):
        self.cfg = cfg
        self.login = login
        self.ttl_seconds = ttl_seconds
        self.enabled = enabled
        self.filename = f"vodrec-{login}-recent.json"
        self._mu = threading.Lock()
        self._entries = {}  # lower_name -> {"name": original_name, "at": wall_epoch}
        self._load()

    def _state_path(self):
        return Path(self.cfg.get("stateDir", "/opt/vodsync/state")) / self.filename

    def _prune_locked(self, now_wall=None):
        now_wall = time.time() if now_wall is None else now_wall
        cutoff = now_wall - self.ttl_seconds
        stale = [k for k, v in self._entries.items() if float(v.get("at", 0)) < cutoff]
        for k in stale:
            del self._entries[k]
        return bool(stale)

    def _load(self):
        path = self._state_path()
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        names = raw.get("names") if isinstance(raw, dict) else None
        if not isinstance(names, dict):
            return
        with self._mu:
            for name, ts in names.items():
                try:
                    self._entries[name.lower()] = {"name": str(name), "at": float(ts)}
                except (TypeError, ValueError):
                    continue
            self._prune_locked()

    def _save_locked(self):
        if not self.enabled:
            return
        payload = {
            "updatedAt": vodsync.utc_iso(),
            "names": {v["name"]: v["at"] for v in self._entries.values()},
        }
        vodsync.write_state(self.cfg, self.filename, payload)

    def add(self, name, now_wall=None):
        now_wall = time.time() if now_wall is None else now_wall
        with self._mu:
            self._prune_locked(now_wall)
            self._entries[name.lower()] = {"name": name, "at": now_wall}
            self._save_locked()

    def snapshot(self, now_wall=None):
        with self._mu:
            if self._prune_locked(now_wall):
                self._save_locked()
            return {v["name"] for v in self._entries.values()}

    def __iter__(self):
        return iter(self.snapshot())


class IAFilesCache:
    """
    Periodic cache of vodsync.ia_files(item_id).

    Refreshed while idle (default every 30 min) so going live never stalls for
    up to 180s waiting on slow archive.org metadata retries.
    """

    def __init__(self, ttl_seconds=IA_CACHE_TTL_SECONDS):
        self.ttl_seconds = ttl_seconds
        self._mu = threading.Lock()
        self._cache = {}  # item_id -> (monotonic_ts, [(name, seconds), ...])

    def is_stale(self, item_id):
        with self._mu:
            entry = self._cache.get(item_id)
            if entry is None:
                return True
            return (time.monotonic() - entry[0]) >= self.ttl_seconds

    def refresh(self, item_id):
        files = vodsync.ia_files(item_id)
        if files is not None:
            with self._mu:
                self._cache[item_id] = (time.monotonic(), list(files))
            return list(files)
        with self._mu:
            entry = self._cache.get(item_id)
            return list(entry[1]) if entry is not None else None

    def get_for_live(self, item_id):
        """Return cached files immediately if warm; fetch only on cold cache."""
        with self._mu:
            entry = self._cache.get(item_id)
            if entry is not None:
                return list(entry[1])
        return self.refresh(item_id)


class PendingConfirms:
    """
    Tracks uploaded filenames that were not yet listed by archive.org during
    the short inline confirm window, and polls periodically (up to 48h) so
    vercelDeployHook still fires once archive.org finishes indexing them.
    """

    def __init__(self, cfg, login, poll_seconds=PENDING_CONFIRM_POLL_SECONDS,
                 max_age_seconds=PENDING_CONFIRM_MAX_AGE_SECONDS, enabled=True):
        self.cfg = cfg
        self.login = login
        self.poll_seconds = poll_seconds
        self.max_age_seconds = max_age_seconds
        self.enabled = enabled
        self.filename = f"vodrec-{login}-pending.json"
        self._mu = threading.Lock()
        self._items = {}  # (item_id, name) -> wall_epoch
        self._last_poll = 0.0
        self._load()

    def _state_path(self):
        return Path(self.cfg.get("stateDir", "/opt/vodsync/state")) / self.filename

    def _prune_locked(self, now_wall=None):
        now_wall = time.time() if now_wall is None else now_wall
        cutoff = now_wall - self.max_age_seconds
        expired = [k for k, ts in self._items.items() if ts < cutoff]
        for k in expired:
            log.warning("  giving up waiting for archive.org indexing of %s after %.0fh",
                        k[1], self.max_age_seconds / 3600)
            del self._items[k]
        return bool(expired)

    def _load(self):
        path = self._state_path()
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        items = raw.get("items") if isinstance(raw, dict) else None
        if not isinstance(items, list):
            return
        with self._mu:
            for entry in items:
                if not isinstance(entry, dict):
                    continue
                item_id = entry.get("itemId")
                name = entry.get("name")
                try:
                    ts = float(entry.get("uploadedAt", 0))
                except (TypeError, ValueError):
                    continue
                if item_id and name:
                    self._items[(str(item_id), str(name))] = ts
            self._prune_locked()

    def _save_locked(self):
        if not self.enabled:
            return
        payload = {
            "updatedAt": vodsync.utc_iso(),
            "items": [
                {"itemId": item_id, "name": name, "uploadedAt": ts}
                for (item_id, name), ts in sorted(self._items.items())
            ],
        }
        vodsync.write_state(self.cfg, self.filename, payload)

    def add(self, item_id, name, now_wall=None):
        now_wall = time.time() if now_wall is None else now_wall
        with self._mu:
            self._prune_locked(now_wall)
            self._items[(item_id, name)] = now_wall
            self._save_locked()

    def remove(self, item_id, name):
        with self._mu:
            if (item_id, name) in self._items:
                del self._items[(item_id, name)]
                self._save_locked()
                return True
            return False

    def has_pending(self):
        with self._mu:
            return bool(self._items)

    def due_poll(self):
        with self._mu:
            if not self._items:
                return False
            return (time.monotonic() - self._last_poll) >= self.poll_seconds

    def poll(self, ch, ia_cache=None, now_wall=None):
        """Check archive.org for unconfirmed uploads and fire deploy hook on newly listed ones."""
        with self._mu:
            changed = self._prune_locked(now_wall)
            if not self._items:
                if changed:
                    self._save_locked()
                return 0
            self._last_poll = time.monotonic()
            by_item = {}
            for item_id, name in self._items:
                by_item.setdefault(item_id, []).append(name)

        confirmed = []
        for item_id, names in by_item.items():
            if ia_cache is not None:
                files = ia_cache.refresh(item_id)
            else:
                files = vodsync.ia_files(item_id)
            if files is None:
                continue
            remote_names = {n for n, _ in files}
            for name in names:
                if name in remote_names:
                    confirmed.append((item_id, name))

        if confirmed:
            with self._mu:
                for key in confirmed:
                    self._items.pop(key, None)
                self._save_locked()
            for _, name in confirmed:
                log.info("  archive.org published %s (deferred confirmation)", name)
            vodsync.fire_hook(
                ch.get("vercelDeployHook"),
                f"{len(confirmed)} newly published live recording(s)",
            )
        elif changed:
            with self._mu:
                self._save_locked()

        return len(confirmed)


def pick_name(work, item_id, channel, title, stamp, recent=None, remote_files=_UNSET):
    """
    "[MM-DD-YY] channel - title.mp4", with "(2)", "(3)" ... on collision.

    Matches the item's existing convention ("[12-19-25](2) nymphelia - ...")
    and the site's parser. Collisions are routine, not exceptional: a
    disconnect ends one recording and the next part starts immediately, and a
    second stream the same day looks identical.

    Checks local files (stripping .part.mp4), recent session/persisted names,
    and archive.org metadata (cached when available).
    """
    taken = set()
    try:
        for p in work.glob("*.mp4"):
            taken.add(p.name.lower())
            taken.add(_normalize_taken_name(p.name))
    except OSError as exc:
        log.warning("  could not scan %s for existing files: %s", work, exc)

    if recent is not None:
        taken |= {n.lower() for n in recent}

    remote = vodsync.ia_files(item_id) if remote_files is _UNSET else remote_files
    if remote is None:
        # A duplicate name is survivable (archive.org keeps both); missing the
        # stream is not. Carry on with local + recent knowledge only.
        log.warning("  archive.org unreadable - naming from local/recent files only")
    else:
        taken |= {n.lower() for n, _ in remote}

    for n in range(1, 100):
        suffix = "" if n == 1 else f"({n})"
        name = vodsync.safe_filename(f"[{stamp}]{suffix} {channel} - {title}") + ".mp4"
        if name.lower() not in taken:
            return work / name
    raise RuntimeError("could not find a free filename")


# --------------------------------------------------------------------------
# disk lock
# --------------------------------------------------------------------------
class WorkLock:
    """
    Held while a recording runs OR an upload is still pending, so the sync
    can't start a multi-GB download into the same 30 GB disk.

    Only vodrec ever takes this lock; vodsync merely tests it and defers. That
    asymmetry is the point - the recorder must never wait on the sync, because
    a missed stream is unrecoverable while a deferred download is not.
    """

    def __init__(self, path, retry_attempts=5, retry_delay=0.05):
        self.path = Path(path)
        self.retry_attempts = max(1, int(retry_attempts))
        self.retry_delay = float(retry_delay)
        self._fd = None
        self._n = 0
        self._mu = threading.Lock()

    def acquire(self):
        with self._mu:
            if self._fd is not None:
                self._n += 1
                return True
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(str(self.path), os.O_CREAT | os.O_RDWR, 0o644)
            except OSError as exc:
                log.error("  could not open lock file %s: %s", self.path, exc)
                return False

            if fcntl is not None:
                locked = False
                for attempt in range(self.retry_attempts):
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        locked = True
                        break
                    except OSError:
                        if attempt + 1 < self.retry_attempts:
                            time.sleep(self.retry_delay)
                if not locked:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    return False

            self._fd = fd
            self._n = 1
            return True

    def release(self):
        with self._mu:
            if self._n <= 0:
                return
            self._n -= 1
            if self._n == 0 and self._fd is not None:
                fd = self._fd
                self._fd = None
                try:
                    if fcntl is not None:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass


# --------------------------------------------------------------------------
# recording
# --------------------------------------------------------------------------
class Recorder:
    def __init__(self, cfg, ch, token=None, stop_event=None):
        self.cfg, self.ch, self.token = cfg, ch, token
        self.stop_event = stop_event if stop_event is not None else threading.Event()

    @property
    def stop_requested(self):
        return self.stop_event.is_set()

    @stop_requested.setter
    def stop_requested(self, value):
        if value:
            self.stop_event.set()
        else:
            self.stop_event.clear()

    def _argv(self, url, tmp, first_attempt, dry_run=False):
        sl = [self.cfg["streamlinkExe"]]
        if self.token:
            auth = Path(self.cfg.get("streamlinkAuthFile", "/opt/vodsync/.streamlink-auth"))
            if not dry_run:
                _write_streamlink_auth(auth, self.token)
            sl += ["--config", str(auth)]
        if first_attempt and self.ch.get("liveRestart", True):
            # Twitch reports live before the playlist is reliably servable, and
            # we poll on a 30s cycle - so some of the open may already be gone
            # by the time we connect. This pulls it back from the DVR buffer.
            # Only on the first attempt: on a stall/crash restart it would
            # re-fetch content we already have.
            sl += ["--hls-live-restart"]
        sl += [
            "--retry-streams", "5",
            "--retry-max", "12",
            "--stream-timeout", "60",
            "--stream-segment-attempts", "5",
            "--stream-segment-threads", "2",
            "--stdout", url, self.cfg.get("quality", "best"),
        ]
        ff = [
            self.cfg["ffmpegExe"], "-hide_banner", "-loglevel", "error", "-y",
            "-i", "pipe:0", "-c", "copy", "-map", "0:v?", "-map", "0:a?",
            "-bsf:a", "aac_adtstoasc",
            "-movflags", "+frag_keyframe+empty_moov+default_base_moof",
            "-max_muxing_queue_size", "1024",
            "-f", "mp4", str(tmp),
        ]
        return sl, ff

    def _drain(self, p1, p2, hard):
        """
        Stop streamlink first (up to 10s grace, then SIGKILL + 5s reap). That
        closes ffmpeg's stdin so ffmpeg sees EOF and flushes its fragmented MP4
        trailer cleanly (up to 30s grace, then SIGKILL + 5s reap).
        """
        if p1.poll() is None:
            try:
                p1.kill() if hard else p1.terminate()
            except OSError:
                pass
            try:
                p1.wait(timeout=DRAIN_KILL_TIMEOUT if hard else DRAIN_STREAMLINK_TIMEOUT)
            except subprocess.TimeoutExpired:
                log.warning("    streamlink didn't exit in %ds - killing it",
                            DRAIN_KILL_TIMEOUT if hard else DRAIN_STREAMLINK_TIMEOUT)
                try:
                    p1.kill()
                except OSError:
                    pass
                _wait_quiet(p1, DRAIN_KILL_TIMEOUT)

        if p2.poll() is None:
            try:
                p2.wait(timeout=DRAIN_FFMPEG_TIMEOUT)
            except subprocess.TimeoutExpired:
                log.warning("    ffmpeg didn't exit in %ds - killing it "
                            "(fragmented mp4, so the file stays playable)",
                            DRAIN_FFMPEG_TIMEOUT)
                try:
                    p2.kill()
                except OSError:
                    pass
                _wait_quiet(p2, DRAIN_KILL_TIMEOUT)

    def run(self, login, tmp, first_attempt=True, dry_run=False, tick=None):
        """Record until the stream ends. -> (reason, bytes); reason in
        ended | crashed | stalled | disk | stopped. `tick` is called every sample."""
        url = f"https://www.twitch.tv/{login}"
        sl, ff = self._argv(url, tmp, first_attempt, dry_run=dry_run)
        if dry_run:
            log.info("    [dry-run] %s", " ".join(sl))
            log.info("    [dry-run] %s", " ".join(ff))
            return "ended", 0

        work = tmp.parent
        reserve = float(self.cfg.get("reserveGB", 2))
        stall_s = float(self.ch.get("stallMinutes", 10)) * 60

        p1 = p2 = None
        t1 = t2 = None
        sl_err = collections.deque(maxlen=STDERR_TAIL_LINES)
        ff_err = collections.deque(maxlen=STDERR_TAIL_LINES)

        started = time.monotonic()
        last_size, last_growth = 0, started
        reason = "ended"

        try:
            p1 = subprocess.Popen(sl, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            t1 = _start_stderr_drain(p1.stderr, sl_err)
            p2 = subprocess.Popen(ff, stdin=p1.stdout, stderr=subprocess.PIPE)
            t2 = _start_stderr_drain(p2.stderr, ff_err)
            if p1.stdout is not None:
                p1.stdout.close()   # so streamlink gets SIGPIPE if ffmpeg dies

            next_check = time.monotonic() + CHECK_SECONDS
            while True:
                if self.stop_event.is_set():
                    log.info("    stop requested - closing cleanly")
                    reason = "stopped"
                    break

                now = time.monotonic()
                remaining = next_check - now
                if remaining > 0:
                    try:
                        p2.wait(timeout=min(1.0, remaining))
                        break
                    except subprocess.TimeoutExpired:
                        pass
                elif p2.poll() is not None:
                    break

                if self.stop_event.is_set():
                    log.info("    stop requested - closing cleanly")
                    reason = "stopped"
                    break

                now = time.monotonic()
                if now < next_check:
                    continue
                next_check = now + CHECK_SECONDS

                size = _safe_file_size(tmp)
                if tick:
                    tick()

                if size > last_size:
                    last_size, last_growth = size, now
                elif now - last_growth > stall_s:
                    # The failure that motivated the whole port: streamlink alive
                    # at 0% CPU writing nothing for hours. A healthy stream adds
                    # ~54 MB/min, so no growth for 10 min can't be a slow stream.
                    log.error("    STALLED - nothing written for %.0f min, restarting capture",
                              stall_s / 60)
                    reason = "stalled"
                    break

                free = _safe_free_gb(work)
                if free is not None and free < reserve:
                    log.warning("    disk down to %.1f GB - closing this part cleanly", free)
                    reason = "disk"
                    break

            if reason == "ended":
                try:
                    p2.wait(timeout=DRAIN_KILL_TIMEOUT)
                except subprocess.TimeoutExpired:
                    try:
                        p2.kill()
                    except OSError:
                        pass
                    _wait_quiet(p2, DRAIN_KILL_TIMEOUT)

                if p1.poll() is None:
                    try:
                        p1.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        log.warning("    streamlink still running after ffmpeg exited - terminating")
                        try:
                            p1.terminate()
                        except OSError:
                            pass
                        try:
                            p1.wait(timeout=5)
                        except subprocess.TimeoutExpired:
                            try:
                                p1.kill()
                            except OSError:
                                pass
                            _wait_quiet(p1, DRAIN_KILL_TIMEOUT)
            else:
                self._drain(p1, p2, hard=(reason == "stalled"))
        finally:
            for proc in (p1, p2):
                if proc is not None and proc.poll() is None:
                    try:
                        proc.kill()
                    except OSError:
                        pass
                    _wait_quiet(proc, DRAIN_KILL_TIMEOUT)
            for t in (t1, t2):
                if t is not None:
                    t.join(timeout=2.0)
            for proc in (p1, p2):
                if proc is not None:
                    for pipe in (proc.stdin, proc.stdout, proc.stderr):
                        if pipe is not None:
                            try:
                                pipe.close()
                            except OSError:
                                pass

        p1_rc = p1.returncode if p1 is not None else None
        p2_rc = p2.returncode if p2 is not None else None
        if reason == "ended" and ((p1_rc not in (None, 0)) or (p2_rc not in (None, 0))):
            reason = "crashed"
            log.warning("    capture exited abnormally (streamlink=%s, ffmpeg=%s)", p1_rc, p2_rc)
        elif p1_rc not in (None, 0) or p2_rc not in (None, 0):
            log.info("    child exit codes (streamlink=%s, ffmpeg=%s)", p1_rc, p2_rc)

        if sl_err and (reason in ("crashed", "stalled") or p1_rc not in (None, 0)):
            for line in sl_err:
                log.warning("    streamlink: %s", _redact(line, self.token))
        if ff_err and (reason in ("crashed", "stalled") or p2_rc not in (None, 0)):
            for line in ff_err:
                log.warning("    ffmpeg: %s", _redact(line, self.token))

        size = _safe_file_size(tmp)
        log.info("    capture ended (%s): %.2f GB in %.1f min",
                 reason, size / GB, (time.monotonic() - started) / 60)
        return reason, size


# --------------------------------------------------------------------------
# publishing (background, so a reconnect isn't missed while uploading)
# --------------------------------------------------------------------------
class UploadItem:
    __slots__ = ("path", "has_lock")

    def __init__(self, path, has_lock=True):
        self.path = Path(path)
        self.has_lock = bool(has_lock)


def _unpack_upload_item(item):
    if isinstance(item, UploadItem):
        return item.path, item.has_lock
    return Path(item), True


def enqueue_upload(q, path, has_lock=True, status=None):
    if status is not None:
        status.upload_queued()
    q.put(UploadItem(path, has_lock=has_lock))


def _check_already_on_ia(item_id, path, ch, pending_confirms=None, recent_names=None):
    """Return True if archive.org already holds `path` with the exact local byte size."""
    local_size = _safe_file_size(path)
    if local_size <= 0:
        return False
    sizes = vodsync.ia_file_sizes(item_id)
    if sizes is None:
        return False
    if sizes.get(path.name) != local_size:
        return False

    log.info("  %s already on archive.org (matching %d bytes) - skipping re-upload",
             path.name, local_size)
    if recent_names is not None:
        recent_names.add(path.name)
    if pending_confirms is not None:
        pending_confirms.remove(item_id, path.name)
    vodsync.fire_hook(ch.get("vercelDeployHook"), "live recording")
    if ch.get("deleteAfterUpload", True):
        path.unlink(missing_ok=True)
        free = _safe_free_gb(path.parent)
        if free is not None:
            log.info("  deleted local copy (%.1f GB free)", free)
    return True


def publish(path, ch, cfg, stop_event=None, pending_confirms=None, recent_names=None):
    item_id = ch["defaultItemId"]
    local_size = _safe_file_size(path)
    if not vodsync.ia_upload(item_id, path, cfg):
        log.error("  upload failed - keeping %s for retry", path.name)
        return False

    if recent_names is not None:
        recent_names.add(path.name)

    confirmed = _call_ia_confirms(
        item_id,
        path.name,
        timeout_min=INLINE_CONFIRM_TIMEOUT_MIN,
        expected_size=local_size or None,
        stop_event=stop_event,
    )
    if confirmed:
        log.info("  archive.org published %s", path.name)
        if pending_confirms is not None:
            pending_confirms.remove(item_id, path.name)
        vodsync.fire_hook(ch.get("vercelDeployHook"), "live recording")
    else:
        # Publishing is a queued task on their side and can lag for hours.
        # Free the disk and lock now, and track the filename so we fire the
        # deploy hook once archive.org lists it.
        log.info("  accepted by archive.org, still queued for publishing")
        if pending_confirms is not None:
            pending_confirms.add(item_id, path.name)

    if ch.get("deleteAfterUpload", True):
        path.unlink(missing_ok=True)
        free = _safe_free_gb(path.parent)
        if free is not None:
            log.info("  deleted local copy (%.1f GB free)", free)
        else:
            log.info("  deleted local copy")
    return True


def uploader(q, ch, cfg, lock, status=None, stop_event=None,
             pending_confirms=None, recent_names=None):
    """
    Uploads off the main loop with bounded-backoff retries. A 20 GB upload takes
    ~30 min; doing it inline would leave the daemon blind to Twitch for that
    whole window - exactly the window in which she reconnects and part (2)
    should start.
    """
    stop_event = stop_event if stop_event is not None else threading.Event()
    item_id = ch["defaultItemId"]

    while True:
        item = q.get()
        if item is None:
            q.task_done()
            return

        path, has_lock = _unpack_upload_item(item)
        if stop_event.is_set():
            log.info("  shutdown in progress - leaving %s on disk for next startup recovery",
                     path.name)
            if status:
                status.upload_deferred()
            q.task_done()
            if has_lock:
                lock.release()
            continue

        ok = False
        deferred = False
        try:
            attempt = 0
            while True:
                if not path.exists():
                    log.warning("  %s disappeared before upload completed", path.name)
                    ok = True
                    break

                if not has_lock:
                    has_lock = lock.acquire()

                if attempt > 0 and _check_already_on_ia(
                    item_id, path, ch,
                    pending_confirms=pending_confirms,
                    recent_names=recent_names,
                ):
                    ok = True
                    break

                try:
                    ok = publish(
                        path, ch, cfg,
                        stop_event=stop_event,
                        pending_confirms=pending_confirms,
                        recent_names=recent_names,
                    )
                except Exception:
                    log.exception("  publishing %s failed (attempt %d)", path.name, attempt + 1)
                    ok = False

                if ok:
                    break

                if stop_event.is_set():
                    deferred = True
                    log.info("  shutdown requested - leaving %s on disk for next startup",
                             path.name)
                    break

                if status:
                    status.upload_attempt_failed(path.name)

                delay = UPLOAD_RETRY_BACKOFFS[min(attempt, len(UPLOAD_RETRY_BACKOFFS) - 1)]
                attempt += 1
                log.warning("  upload of %s failed (attempt %d) - retrying in %.0f min",
                            path.name, attempt, delay / 60)
                if stop_event.wait(delay):
                    deferred = True
                    log.info("  shutdown requested during retry wait - leaving %s on disk",
                             path.name)
                    break
        except Exception:
            log.exception("  unexpected uploader error for %s", path.name)
        finally:
            if status:
                if deferred:
                    status.upload_deferred()
                else:
                    status.upload_done(path.name, ok)
            q.task_done()
            if has_lock:
                lock.release()


# --------------------------------------------------------------------------
# status file (for the status page)
# --------------------------------------------------------------------------
class Status:
    """
    vodrec-<channel>.json in stateDir. Rewritten when the state, detail,
    upload queue, last upload, or free disk space (>= 0.5 GB) changes, plus
    periodic re-stamps (every 5 min while recording/disk-wait, every 30 min
    while idle, retrying failed writes after 60s).
    Shared with the uploader thread, hence the mutex around every read/write.
    """

    def __init__(self, cfg, login, work, q=None, enabled=True):
        self.cfg, self.login, self.work, self.q = cfg, login, work, q
        self.enabled = enabled
        self._state = "idle"
        self._detail = "starting"
        self._last_upload = None
        self._pending = 0
        self._key = None
        self._at = 0.0
        self._last_free = None
        self._last_write_ok = True
        self._mu = threading.Lock()

    @property
    def state(self):
        with self._mu:
            return self._state

    @property
    def detail(self):
        with self._mu:
            return self._detail

    @property
    def last_upload(self):
        with self._mu:
            return dict(self._last_upload) if self._last_upload is not None else None

    @property
    def pending(self):
        with self._mu:
            return self._pending

    def set(self, state, detail=""):
        with self._mu:
            self._state, self._detail = state, detail
            self._flush_locked()

    def upload_queued(self):
        with self._mu:
            self._pending += 1
            self._flush_locked()

    def upload_attempt_failed(self, name):
        with self._mu:
            self._last_upload = {"name": name, "ok": False, "at": vodsync.utc_iso()}
            self._flush_locked()

    def upload_deferred(self):
        with self._mu:
            self._pending = max(0, self._pending - 1)
            self._flush_locked()

    def upload_done(self, name, ok):
        with self._mu:
            self._pending = max(0, self._pending - 1)
            self._last_upload = {"name": name, "ok": bool(ok), "at": vodsync.utc_iso()}
            self._flush_locked()

    def flush(self):
        with self._mu:
            self._flush_locked()

    def _flush_locked(self):
        if not self.enabled:
            return
        pending = self._pending
        last_upload = dict(self._last_upload) if self._last_upload is not None else None
        key = (self._state, self._detail, pending, repr(last_upload))
        now = time.monotonic()

        try:
            free = round(vodsync.free_gb(self.work), 1)
        except OSError:
            free = None

        free_shifted = False
        if self._key is not None:
            if free is not None and self._last_free is not None:
                free_shifted = abs(free - self._last_free) >= FREE_GB_REFRESH_DELTA
            elif free != self._last_free:
                free_shifted = True

        if not self._last_write_ok:
            refresh_s = STATE_RETRY_SECONDS
        elif self._state in ("recording", "disk-wait"):
            refresh_s = ACTIVE_REFRESH_SECONDS
        else:
            refresh_s = STATE_REFRESH_SECONDS

        if (
            self._key is not None
            and key == self._key
            and not free_shifted
            and (now - self._at) < refresh_s
        ):
            return

        payload = {
            "updatedAt": vodsync.utc_iso(),
            "state": self._state,
            "detail": self._detail,
            "freeGB": free,
            "pendingUploads": pending,
            "lastUpload": last_upload,
        }
        result = vodsync.write_state(self.cfg, f"vodrec-{self.login}.json", payload)
        self._at = now
        self._key = key
        if result is False:
            self._last_write_ok = False
        else:
            self._last_write_ok = True
            self._last_free = free


# --------------------------------------------------------------------------
# main loop
# --------------------------------------------------------------------------
def recover(work, q, lock, ch=None, status=None, recent_names=None, pending_confirms=None):
    """
    Hand anything a previous run left behind to the uploader.

    Deliberately unlike vodsync's reconcile_workdir, which DELETES partials:
    there a partial is re-downloadable, here it is the only copy that will
    ever exist. So a *.part.mp4 is promoted and uploaded, not discarded.
    """
    work = Path(work)
    for part in sorted(work.glob("*.part.mp4")):
        size = _safe_file_size(part, default=-1)
        if size < 0:
            continue
        if size < MIN_KEEP_BYTES:
            log.info("  discarding tiny leftover %s", part.name[:60])
            part.unlink(missing_ok=True)
            continue
        base_name = part.name[:-len(".part.mp4")] + ".mp4"
        final = _unique_final_path(work, base_name, recent=recent_names, exclude=part)
        try:
            part.rename(final)
        except OSError as exc:
            log.error("  could not promote leftover %s: %s", part.name[:60], exc)
            continue
        log.info("  recovered interrupted recording: %s (%.2f GB)",
                 final.name[:60], _safe_file_size(final) / GB)

    leftovers = [
        p for p in sorted(work.glob("*.mp4"))
        if not p.name.lower().endswith(".part.mp4")
    ]
    if not leftovers:
        return

    remote_sizes = None
    item_id = ch["defaultItemId"] if ch is not None else None
    if item_id:
        remote_sizes = vodsync.ia_file_sizes(item_id)

    for leftover in leftovers:
        local_size = _safe_file_size(leftover, default=-1)
        if local_size < 0:
            continue
        if (
            remote_sizes is not None
            and local_size > 0
            and remote_sizes.get(leftover.name) == local_size
        ):
            log.info("  leftover already on archive.org (matching size), skipping re-upload: %s",
                     leftover.name[:60])
            if recent_names is not None:
                recent_names.add(leftover.name)
            was_pending = (
                pending_confirms is not None
                and item_id is not None
                and pending_confirms.remove(item_id, leftover.name)
            )
            deleted = False
            if ch is None or ch.get("deleteAfterUpload", True):
                leftover.unlink(missing_ok=True)
                deleted = True
            if ch is not None and (deleted or was_pending):
                vodsync.fire_hook(ch.get("vercelDeployHook"), "recovered recording")
            continue

        log.info("  queueing leftover for upload: %s", leftover.name[:60])
        has_lock = lock.acquire()
        if not has_lock:
            log.error("  could not acquire disk lock for leftover %s - queueing anyway",
                      leftover.name[:60])
        enqueue_upload(q, leftover, has_lock=has_lock, status=status)
        if recent_names is not None:
            recent_names.add(leftover.name)


def nap(rec_or_event, seconds):
    """Sleep up to `seconds`, waking immediately on stop_event."""
    ev = rec_or_event.stop_event if hasattr(rec_or_event, "stop_event") else rec_or_event
    ev.wait(max(0.0, float(seconds)))


def wait_for_space(login, token, work, need_gb, resume_gb, poll_s, rec, status=None):
    """
    Gate before starting a part. -> "ok" | "ended" | "stopped".

    Free space >= need_gb: go straight ahead. Otherwise wait, polling at the
    normal interval, until it climbs back to resume_gb (> the capture's stop
    threshold - that gap is the hysteresis). Without it, a part that ends at
    "disk down to 2 GB" is followed at once by another that ends 30 s later,
    for hours, uploading ~140 tiny fragments of one stream.

    One warning when the wait starts, one line when it ends - never one per poll.
    """
    free = _safe_free_gb(work)
    if free is not None and free >= need_gb:
        return "ok"

    log.warning("  disk at %s GB, need %.1f GB free to start a part - "
                "waiting for uploads to free space",
                f"{free:.1f}" if free is not None else "?", resume_gb)
    if status:
        status.set("disk-wait", f"waiting for {resume_gb:.1f} GB free")
    failures = 0
    while True:
        if rec.stop_event.wait(max(0.0, float(poll_s))):
            return "stopped"
        if rec.stop_event.is_set():
            return "stopped"
        if status:
            status.flush()

        free = _safe_free_gb(work)
        if free is not None and free >= resume_gb:
            log.info("  disk recovered to %.1f GB - resuming", free)
            return "ok"

        try:
            live = live_info(login, token)[0]
            if failures >= MAX_QUIET_FAILURES and status:
                status.set("disk-wait", f"waiting for {resume_gb:.1f} GB free")
            failures = 0
        except Exception as exc:
            failures += 1       # stay in the wait; just don't log every poll
            if failures == 1:
                log.warning("  live check failed while waiting for disk (%s)", exc)
            elif failures >= MAX_QUIET_FAILURES:
                log.error("  live check failing while waiting for disk [%d in a row]", failures)
                if status:
                    status.set("error", f"live check failing while waiting for disk: {exc}"[:200])
            continue
        if not live:
            log.info("  stream ended while waiting for disk space (%s GB free)",
                     f"{free:.1f}" if free is not None else "?")
            return "ended"


def make_signal_handler(stop_event, signal_holder):
    """
    Create an async-signal-safe SIGTERM/SIGINT handler.

    NEVER logs inside the signal handler (avoids reentrant logging deadlocks).
    """
    def on_term(signum, _frm):
        if signal_holder[0] is None:
            signal_holder[0] = signum
        stop_event.set()
    return on_term


def watch(ch, cfg, dry_run=False, once=False, stop_event=None):
    login = ch["channel"].lower()
    token = cfg.get("twitchAuthToken") if ch.get("needsAuth") else None
    work = Path(ch["workDir"])
    work.mkdir(parents=True, exist_ok=True)
    poll_s = int(ch.get("pollSeconds", cfg.get("pollSeconds", DEFAULT_POLL_SECONDS)))
    lock = WorkLock(cfg.get("lockFile", "/opt/vodsync/.recording.lock"))
    # A capture stops below reserveGB; a new part may only start above
    # reserveGB + diskResumeGB. The gap (hysteresis) stops stop/start thrash.
    reserve = float(cfg.get("reserveGB", 2))
    resume_gb = reserve + max(float(cfg.get("diskResumeGB", 5)), 0.5)   # always strictly above the stop

    log.info("watching %s (poll %ds, tz %s) -> archive.org/%s", login, poll_s,
             cfg.get("timezone", "America/Mexico_City"), ch["defaultItemId"])

    stop_event = stop_event if stop_event is not None else threading.Event()
    signal_holder = [None]
    stop_logged = [False]

    def log_stop_if_needed():
        if stop_event.is_set() and not stop_logged[0]:
            stop_logged[0] = True
            sig = signal_holder[0]
            if sig is not None:
                try:
                    sig_name = signal.Signals(sig).name
                except ValueError:
                    sig_name = f"signal {sig}"
                log.info("%s received - closing cleanly", sig_name)
            else:
                log.info("stop requested - closing cleanly")

    rec = Recorder(cfg, ch, token, stop_event=stop_event)

    if threading.current_thread() is threading.main_thread():
        on_term = make_signal_handler(stop_event, signal_holder)
        signal.signal(signal.SIGTERM, on_term)
        signal.signal(signal.SIGINT, on_term)

    if not dry_run:
        cleanup_stale_state_temps(cfg, login)

    q = queue.Queue()
    status = Status(cfg, login, work, q, enabled=not dry_run)
    recent_names = RecentNames(cfg, login, enabled=not dry_run)
    ia_cache = IAFilesCache()
    pending_confirms = PendingConfirms(cfg, login, enabled=not dry_run)

    up = None
    if not dry_run:
        up = threading.Thread(
            target=uploader,
            args=(q, ch, cfg, lock, status, stop_event, pending_confirms, recent_names),
            daemon=True,
        )
        up.start()
        recover(
            work, q, lock,
            ch=ch,
            status=status,
            recent_names=recent_names,
            pending_confirms=pending_confirms,
        )
    status.set("idle", f"{login} offline")

    failures = 0
    last_beat = 0.0

    while not stop_event.is_set():
        try:
            live, title = live_info(login, token)
            failures = 0
        except Exception as exc:
            if stop_event.is_set():
                break
            failures += 1
            msg = "live check failed (%s) [%d in a row]"
            if failures >= MAX_QUIET_FAILURES:
                # Loud, because "quietly assumes offline forever" is precisely
                # how this system has failed before.
                log.error(msg + " - NOT recording; twitch or the network is broken",
                          exc, failures)
                status.set("error", f"live check failing: {exc}"[:200])
            else:
                log.warning(msg, exc, failures)
            stop_event.wait(poll_s)
            continue

        if stop_event.is_set():
            break

        if not live:
            now = time.monotonic()
            if now - last_beat > HEARTBEAT_SECONDS:
                free = _safe_free_gb(work)
                if free is not None:
                    log.info("idle - %s offline, %.1f GB free", login, free)
                else:
                    log.info("idle - %s offline, disk free unknown", login)
                last_beat = now
            status.set("idle", f"{login} offline")      # no-op unless changed / due a re-stamp
            if not dry_run:
                if pending_confirms.has_pending() and pending_confirms.due_poll():
                    pending_confirms.poll(ch, ia_cache=ia_cache)
                elif ia_cache.is_stale(ch["defaultItemId"]):
                    ia_cache.refresh(ch["defaultItemId"])
            stop_event.wait(poll_s)
            continue

        if stop_event.is_set():
            break

        log.info("=== %s IS LIVE: %s ===", login, title[:70])
        stamp = stamp_now(cfg)
        first = True
        headroom = True     # first part (or one after a disk stop) needs resume_gb, not just reserve
        reason = "ended"

        # Keep capturing while she stays live: a stall or crash closes one part
        # and the next begins without losing stream context; a full disk closes
        # it too, and the next part waits for space (wait_for_space).
        while not stop_event.is_set():
            if not dry_run:
                gate = wait_for_space(login, token, work, resume_gb if headroom else reserve,
                                      resume_gb, poll_s, rec, status)
                if gate != "ok":
                    break
            if stop_event.is_set():
                break

            remote_files = ia_cache.get_for_live(ch["defaultItemId"])
            target = pick_name(
                work, ch["defaultItemId"], ch["channel"], title, stamp,
                recent=recent_names, remote_files=remote_files,
            )
            tmp = part_suffix(target, ".part.mp4")
            log.info("  recording -> %s", target.name)

            if dry_run:
                rec.run(login, tmp, first, dry_run=True)
                return

            if not lock.acquire():
                log.error("  another vodrec holds the disk lock - not recording")
                status.set("error", "another vodrec holds the disk lock")
                break
            try:
                status.set("recording", target.name)
                reason, size = rec.run(login, tmp, first, tick=status.flush)
                if size < MIN_KEEP_BYTES:
                    log.warning("  only %.1f MB captured - discarding", size / 1048576)
                    tmp.unlink(missing_ok=True)
                else:
                    if target.exists():
                        target = _unique_final_path(work, target.name, recent=recent_names, exclude=tmp)
                    tmp.rename(target)
                    recent_names.add(target.name)
                    if stop_event.is_set() or reason == "stopped":
                        log.info("  shutdown in progress - leaving %s on disk for next startup recovery",
                                 target.name)
                    else:
                        # Acquire uploader's lock ref BEFORE finally releases recording's ref
                        # so the OS flock never drops during handoff (_n: 1 -> 2 -> 1).
                        has_lock = lock.acquire()
                        if not has_lock:
                            log.error("  could not acquire lock for upload handoff of %s - queueing anyway",
                                      target.name)
                        enqueue_upload(q, target, has_lock=has_lock, status=status)
            finally:
                lock.release()

            first = False
            headroom = (reason == "disk")

            if stop_event.is_set() or reason == "stopped":
                break
            if reason == "ended":
                break                        # clean stream end
            if reason == "crashed":
                log.warning("  abnormal capture exit - re-checking live status in %ds",
                            CRASH_RECHECK_SECONDS)
                if stop_event.wait(CRASH_RECHECK_SECONDS):
                    break
            try:                             # stalled / disk / crashed: still live?
                if not live_info(login, token)[0]:
                    break
            except Exception as exc:
                log.warning("  live check after %s failed (%s)", reason, exc)
                break
            log.info("  still live - continuing as the next part")

        if status.state != "error":
            status.set("idle", f"{login} offline")
        if stop_event.is_set() or once:
            break
        if not dry_run and pending_confirms.has_pending() and pending_confirms.due_poll():
            pending_confirms.poll(ch, ia_cache=ia_cache)
        stop_event.wait(poll_s)

    log_stop_if_needed()
    if up is not None:
        pending = status.pending
        if pending:
            log.info("waiting for %d pending upload(s)", pending)
        q.put(None)
        if stop_event.is_set():
            up.join(timeout=SHUTDOWN_UPLOAD_WAIT_SECONDS)
            if up.is_alive():
                log.warning("uploader still active after %ds shutdown grace - exiting cleanly",
                            SHUTDOWN_UPLOAD_WAIT_SECONDS)
        else:
            while up.is_alive():
                up.join(timeout=1.0)
                if stop_event.is_set():
                    log_stop_if_needed()
                    up.join(timeout=SHUTDOWN_UPLOAD_WAIT_SECONDS)
                    if up.is_alive():
                        log.warning("uploader still active after %ds shutdown grace - exiting cleanly",
                                    SHUTDOWN_UPLOAD_WAIT_SECONDS)
                    break
    status.set("idle", "stopped")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", required=True, help="channel key from config.json")
    ap.add_argument("--dry-run", action="store_true",
                    help="resolve title/filename and print commands, record nothing")
    ap.add_argument("--once", action="store_true", help="record one stream then exit")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")

    cfg = vodsync.load_config()
    ch = cfg["channels"].get(args.channel)
    if not ch:
        log.error("no such channel: %s", args.channel)
        return 2
    if not ch.get("liveRecord"):
        log.error("%s is not a liveRecord channel", args.channel)
        return 2
    if ch.get("syncFromTwitch"):
        # The one combination that would quietly defeat the point of all this.
        log.error("%s has both liveRecord and syncFromTwitch - refusing to run, "
                  "the synced VOD would have muted audio", args.channel)
        return 2
    if ch.get("needsAuth") and not (cfg.get("twitchAuthToken") or "").strip():
        log.error("%s has needsAuth=true but twitchAuthToken is missing - refusing to run",
                  args.channel)
        return 2

    watch(ch, cfg, args.dry_run, args.once)
    return 0


if __name__ == "__main__":
    sys.exit(main())
