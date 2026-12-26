#!/usr/bin/env python3
"""
vodsync.py - Linux port of the VOD sync pipeline (nymphelia / kukuroneko).

One pass across configured channels (Phase 1 fast reconcile/publish check across
all channels, Phase 2 round-robin downloads & uploads):

    twitch VOD list  ->  what's missing  ->  download+remux (piped)  ->
    ia upload  ->  verify on archive.org  ->  delete local  ->  deploy hook

Serial by design: the box has ~27 GB of disk and 1 vCPU, so only one VOD is
ever on disk. streamlink is piped straight into ffmpeg, so we never store the
.ts and the .mp4 at the same time (halves peak disk vs. the Windows version).

Run a pass:      vodsync.py --once
See the plan:    vodsync.py --once --dry-run
One channel:     vodsync.py --once --channel nymphelia

Invoked by systemd (vodsync.timer). Every channel is still attempted when one
fails and a failed VOD is retried next pass, but the pass then exits 1 so
systemd records the failure. A pass deferred to a live recording exits 0.
Each pass leaves vodsync.json in stateDir for the status page.
"""

import argparse
import codecs
import collections
import configparser
import email.utils
import errno
import gzip
import http.client
import inspect
import json
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    import fcntl
except ImportError:
    fcntl = None

try:
    import requests
except ImportError:
    requests = None

HERE = Path(__file__).resolve().parent
CONFIG_PATH = HERE / "config.json"
STATE_PATH = HERE / "synced-vods.json"

TWITCH_GQL = "https://gql.twitch.tv/gql"
TWITCH_CLIENT_ID = "kimne78kx3ncx6brgo4mv6wki5h1ko"  # public web client id
MIN_AGE_MINUTES = 30       # don't touch a VOD younger than this
MAX_ATTEMPTS = 5           # give up on a VOD after this many failures
GB = 1024 ** 3

_ORIG_URLOPEN = urllib.request.urlopen
_THREAD_LOCAL = threading.local()

_STDERR_LINE_LIMIT = 256
_STDERR_MAX_LINES = 20

_AUTH_ERR_PATTERNS = (
    "401",
    "unauthorized",
    "invalid oauth",
    "authentication failed",
    "authorization failed",
    "failed to authenticate",
)

log = logging.getLogger("vodsync")


# --------------------------------------------------------------------------
# config / state
# --------------------------------------------------------------------------
def load_config():
    with open(CONFIG_PATH, encoding="utf-8") as fh:
        return json.load(fh)


def _fsync_dir(path):
    """Best-effort fsync on a directory (POSIX only)."""
    try:
        dfd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)
    except (OSError, AttributeError):
        pass


def load_state():
    if not STATE_PATH.exists():
        return {}
    try:
        with open(STATE_PATH, encoding="utf-8") as fh:
            data = json.load(fh)
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup = STATE_PATH.with_name(f"{STATE_PATH.name}.corrupt-{ts}")
        try:
            shutil.copy2(STATE_PATH, backup)
            log.error("state file %s is corrupt (%s); backed up to %s", STATE_PATH, exc, backup)
        except OSError as copy_exc:
            log.error("state file %s is corrupt (%s); backup failed: %s", STATE_PATH, exc, copy_exc)
        raise RuntimeError(f"state file {STATE_PATH} is corrupt: {exc}") from exc
    if not isinstance(data, dict):
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        backup = STATE_PATH.with_name(f"{STATE_PATH.name}.corrupt-{ts}")
        try:
            shutil.copy2(STATE_PATH, backup)
            log.error("state file %s is not a JSON object (%s); backed up to %s",
                      STATE_PATH, type(data).__name__, backup)
        except OSError as copy_exc:
            log.error("state file %s is not a JSON object (%s); backup failed: %s",
                      STATE_PATH, type(data).__name__, copy_exc)
        raise RuntimeError(f"state file {STATE_PATH} must be a JSON object, got {type(data).__name__}")
    return data


def save_state(state):
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=STATE_PATH.parent, prefix=STATE_PATH.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(state, fh, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, STATE_PATH)
        _fsync_dir(STATE_PATH.parent)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _do_persist(state, persist, dry_run=False):
    if dry_run or not persist:
        return
    if callable(persist):
        persist(state)
    elif persist is True:
        save_state(state)


def utc_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_state(cfg, name, payload):
    """
    Drop a small JSON file into stateDir for the status page.

    Written to a temp file in the same directory and renamed over the target,
    so a reader never sees half a file. Best-effort: a full disk or bad
    permissions must not take down a sync pass or the live recorder.
    """
    try:
        d = Path(cfg.get("stateDir", "/opt/vodsync/state"))
        d.mkdir(parents=True, exist_ok=True)
        now = time.time()
        for stale in d.glob(f"{name}.*.tmp"):
            try:
                if (now - stale.stat().st_mtime) > 60:
                    stale.unlink(missing_ok=True)
            except OSError:
                pass
        fd, tmp = tempfile.mkstemp(dir=d, prefix=name + ".", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=2, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.chmod(tmp, 0o644)        # mkstemp is 0600; the status page may be another user
            os.replace(tmp, d / name)
            _fsync_dir(d)
        except BaseException:
            Path(tmp).unlink(missing_ok=True)
            raise
        return True
    except Exception as exc:
        log.warning("could not write state file %s: %s", name, exc)
        return False


def append_discovery_ledger(cfg, record):
    """
    Append one compact JSON record to <stateDir>/discovery-ledger.jsonl.
    Best-effort: never crashes a sync pass.
    """
    try:
        d = Path(cfg.get("stateDir", "/opt/vodsync/state"))
        d.mkdir(parents=True, exist_ok=True)
        path = d / "discovery-ledger.jsonl"
        line = (json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n").encode("utf-8")
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        fd = os.open(str(path), flags, 0o644)
        try:
            view = memoryview(line)
            written = 0
            while written < len(line):
                n = os.write(fd, view[written:])
                if n <= 0:
                    break
                written += n
        finally:
            os.close(fd)
        return True
    except Exception as exc:
        log.warning("could not append discovery ledger: %s", exc)
        return False


# --------------------------------------------------------------------------
# http helpers
# --------------------------------------------------------------------------
def _get_requests_session():
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update({"User-Agent": "vodsync"})
        _THREAD_LOCAL.session = sess
    return sess


def _parse_retry_after(value, default_delay):
    if not value:
        return default_delay
    val = str(value).strip()
    if val.isdigit():
        return min(max(float(val), 1.0), 120.0)
    try:
        dt = email.utils.parsedate_to_datetime(val)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        delta = (dt - datetime.now(timezone.utc)).total_seconds()
        return min(max(delta, 1.0), 120.0)
    except Exception:
        return default_delay


def _http_status(exc):
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return code
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if isinstance(status, int):
        return status
    return None


def _is_permanent_4xx(status):
    return status is not None and 400 <= status < 500 and status != 429


def _response_header(resp, name):
    headers = getattr(resp, "headers", None)
    if headers is not None and hasattr(headers, "get"):
        return headers.get(name)
    info = getattr(resp, "info", None)
    if callable(info):
        h = info()
        if h is not None and hasattr(h, "get"):
            return h.get(name)
    return None


def http_json(url, data=None, headers=None, timeout=60, tries=3):
    tries = max(1, int(tries))
    body = json.dumps(data).encode("utf-8") if data is not None else None
    hdrs = {"Content-Type": "application/json", "User-Agent": "vodsync"}
    hdrs.update(headers or {})

    use_requests = (urllib.request.urlopen is _ORIG_URLOPEN and requests is not None)
    if not use_requests and not any(k.lower() == "accept-encoding" for k in hdrs):
        hdrs["Accept-Encoding"] = "gzip"

    catch_types = (
        urllib.error.URLError,
        OSError,
        http.client.HTTPException,
        json.JSONDecodeError,
        UnicodeDecodeError,
        zlib.error,
    )
    if requests is not None:
        catch_types = catch_types + (requests.RequestException,)

    last = None
    for attempt in range(1, tries + 1):
        delay = 3 * attempt
        try:
            if use_requests:
                sess = _get_requests_session()
                if body is not None:
                    resp = sess.post(url, data=body, headers=hdrs, timeout=timeout)
                else:
                    resp = sess.get(url, headers=hdrs, timeout=timeout)
                if resp.status_code >= 400:
                    retry_after = resp.headers.get("Retry-After")
                    err = requests.HTTPError(
                        f"HTTP {resp.status_code} for {url}", response=resp
                    )
                    if _is_permanent_4xx(resp.status_code):
                        raise err
                    if resp.status_code in (429, 503):
                        delay = _parse_retry_after(retry_after, delay)
                    last = err
                    if attempt < tries:
                        time.sleep(delay)
                    continue
                return json.loads(resp.content.decode("utf-8"))
            else:
                req = urllib.request.Request(url, data=body, headers=hdrs)
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    raw = resp.read()
                    enc = _response_header(resp, "Content-Encoding") or ""
                    if "gzip" in enc.lower() and raw:
                        raw = gzip.decompress(raw)
                    return json.loads(raw.decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if _is_permanent_4xx(exc.code):
                raise
            if exc.code in (429, 503):
                hdr_ra = exc.headers.get("Retry-After") if getattr(exc, "headers", None) else None
                delay = _parse_retry_after(hdr_ra, delay)
            last = exc
            if attempt < tries:
                time.sleep(delay)
        except catch_types as exc:
            status = _http_status(exc)
            if _is_permanent_4xx(status):
                raise
            last = exc
            if attempt < tries:
                time.sleep(delay)
    raise last


def gql(query, variables, token=None):
    # A token is only needed for channels whose VODs are subscriber-only -
    # unauthenticated requests don't list them at all.
    headers = {"Client-ID": TWITCH_CLIENT_ID}
    if token:
        headers["Authorization"] = f"OAuth {token}"
    return http_json(TWITCH_GQL, {"query": query, "variables": variables}, headers, timeout=30)


def _is_schema_rejection(errors, data_val):
    if data_val is not None or not errors:
        return False
    if not isinstance(errors, list):
        return False
    for err in errors:
        msg = (err.get("message") if isinstance(err, dict) else str(err)) or ""
        low = msg.lower()
        if ("cannot query field" in low or "unknown field" in low
                or "field \"game\"" in low or "field 'game'" in low
                or ("game" in low and "field" in low)):
            return True
    return False


def twitch_vods(login, token=None, tries=4, with_category=False):
    """
    The channel's saved broadcasts, oldest first.

    with_category additionally asks for each VOD's Twitch category (`game`) and
    returns it as v["category"] (None when Twitch has none). Only channels that
    route by category ask: every other channel sends the exact query it always
    did. If Twitch rejects the extra field outright (a schema error, `data` is
    null) the query is repeated without it and routing falls back to the title.

    Twitch fails this query intermittently (~1 call in 4) in a way that is easy
    to misread: it answers 200 with `data.user` populated but an EMPTY videos
    list, and reports the failure only in a sibling `errors` array
    ({"message": "service error", "path": ["user","videos"]}). Taken at face
    value that looks like "this channel has no VODs", so the pass reports
    itself up to date and silently archives nothing. Retry, and if it never
    succeeds raise rather than pretending the channel is empty.
    """
    tries = max(1, int(tries))

    def build(category):
        return ("query($login:String!){user(login:$login){videos"
                "(first:100,type:ARCHIVE,sort:TIME){edges{node{id title publishedAt lengthSeconds"
                + (" game{name}" if category else "") + "}}}}}")

    q = build(with_category)
    last = None
    attempt = 0
    while attempt < tries:
        attempt += 1
        data = gql(q, {"login": login}, token)
        if not isinstance(data, dict):
            last = f"unexpected response type: {type(data).__name__}"
            if attempt < tries:
                time.sleep(4 * attempt)
            continue
        errors = data.get("errors")
        user = (data.get("data") or {}).get("user") if isinstance(data.get("data"), dict) else None
        if user is not None and not errors:
            out = []
            for edge in ((user.get("videos") or {}).get("edges") or []):
                if not isinstance(edge, dict):
                    continue
                n = edge.get("node")
                if not isinstance(n, dict) or not n.get("id"):
                    continue
                pub_raw = n.get("publishedAt")
                if not isinstance(pub_raw, str) or not pub_raw:
                    log.warning("  skipping malformed VOD %s with missing publishedAt", n.get("id"))
                    continue
                try:
                    published = datetime.fromisoformat(pub_raw.replace("Z", "+00:00"))
                    if published.tzinfo is None:
                        published = published.replace(tzinfo=timezone.utc)
                except ValueError:
                    log.warning("  skipping malformed VOD %s with bad publishedAt=%r", n.get("id"), pub_raw)
                    continue
                v = {
                    "id": str(n["id"]),
                    "title": n.get("title") or "",
                    "published": published,
                    "seconds": float(n.get("lengthSeconds") or 0),
                }
                if with_category:
                    game = n.get("game")
                    v["category"] = (game.get("name") if isinstance(game, dict) else None) or None
                out.append(v)
            out.sort(key=lambda v: v["published"])
            return out
        if with_category and _is_schema_rejection(errors, data.get("data")):
            log.warning("  twitch rejected the category field (%s) - routing by title only", errors)
            with_category = False
            q = build(False)
            last = errors
            # Schema fallback shouldn't burn an attempt (important when tries=1)
            attempt -= 1
            continue
        last = errors or "no user object"
        if attempt < tries:
            time.sleep(4 * attempt)
    raise RuntimeError(f"twitch videos query failed after {tries} attempts: {last}")


def _aware_ts(raw):
    """Parse an ISO timestamp; None unless it is a string carrying a timezone."""
    if not isinstance(raw, str) or not raw:
        return None
    try:
        ts = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts if ts.tzinfo is not None else None


def _latest_finished_before_stream(video, latest_id, stream):
    """True only when `video` is verifiably the finished latest VOD of an earlier broadcast."""
    if not isinstance(video, dict) or not isinstance(stream, dict):
        return False
    if str(video.get("id")) != str(latest_id) or video.get("status") != "RECORDED":
        return False
    secs = video.get("lengthSeconds")
    if isinstance(secs, bool) or not isinstance(secs, (int, float)) or not secs > 0:
        return False
    started, live_since = _aware_ts(video.get("createdAt")), _aware_ts(stream.get("createdAt"))
    if started is None or live_since is None:
        return False
    return started + timedelta(seconds=secs, minutes=MIN_AGE_MINUTES) <= live_since


def is_live(login, token=None, latest_id=None):
    """
    True when the channel is currently live OR when live status cannot be
    confirmed (fail closed so an in-progress broadcast is never archived truncated).

    With `latest_id` (the newest VOD) the answer instead means "protect that VOD":
    when live it is False only if the VOD is verified as a RECORDED, finished
    broadcast that ended at least MIN_AGE_MINUTES before the current stream began.
    """
    try:
        if latest_id is None:
            data = gql("query($l:String!){user(login:$l){stream{id}}}", {"l": login}, token)
        else:
            data = gql("query($l:String!,$id:ID!){user(login:$l){stream{id createdAt}} "
                       "video(id:$id){id status createdAt lengthSeconds}}",
                       {"l": login, "id": str(latest_id)}, token)
        if not isinstance(data, dict) or data.get("errors"):
            log.warning("  is_live check returned errors for %s (%s) - assuming live (fail closed)",
                        login, data.get("errors") if isinstance(data, dict) else type(data).__name__)
            return True
        user = (data.get("data") or {}).get("user") if isinstance(data.get("data"), dict) else None
        if user is None:
            log.warning("  is_live check returned no user for %s - assuming live (fail closed)", login)
            return True
        stream = user.get("stream")
        if latest_id is not None and stream and _latest_finished_before_stream(
                data["data"].get("video"), latest_id, stream):
            log.info("  %s is live but VOD %s is a finished earlier broadcast - not protecting it",
                     login, latest_id)
            return False
        return bool(stream)
    except Exception as exc:
        log.warning("  is_live check failed for %s (%s) - assuming live (fail closed)", login, exc)
        return True


def _is_truthy_flag(val):
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return val != 0
    if isinstance(val, str):
        return val.strip().lower() in ("true", "1", "yes")
    return False


def _ia_metadata(item_id, cache=None):
    """
    Fetch and parse an Archive.org item's original files once -> (files_list, sizes_dict),
    or None if metadata cannot be read or lacks a valid 'files' list.
    """
    if cache is not None and item_id in cache:
        return cache[item_id]
    try:
        meta = http_json(f"https://archive.org/metadata/{item_id}", timeout=60, tries=3)
    except Exception as exc:
        log.warning("archive.org metadata failed for %s: %s", item_id, exc)
        return None
    if not isinstance(meta, dict) or not isinstance(meta.get("files"), list):
        log.warning("archive.org metadata missing 'files' list for %s", item_id)
        return None
    files_list = []
    sizes_dict = {}
    for f in meta["files"]:
        if not isinstance(f, dict):
            continue
        if f.get("source") != "original":
            continue
        if _is_truthy_flag(f.get("deleted")) or _is_truthy_flag(f.get("old_version")):
            continue
        name = f.get("name")
        if not isinstance(name, str) or not name:
            continue
        try:
            sz = int(f.get("size") or 0)
        except (ValueError, TypeError):
            sz = 0
        sizes_dict[name] = sz
        if re.search(r"\.(mp4|mkv|webm|ts)$", name, re.I):
            files_list.append((name, parse_seconds(f.get("length"))))
    result = (files_list, sizes_dict)
    if cache is not None:
        cache[item_id] = result
    return result


def ia_files(item_id):
    """
    Original video files in an IA item -> [(name, seconds|None)].
    Returns None (not []) when metadata can't be read, so callers can tell
    "empty item" from "archive.org unreachable" and refuse to re-download.
    """
    res = _ia_metadata(item_id)
    return res[0] if res is not None else None


def ia_file_sizes(item_id):
    """{filename: size} for an item's originals, or None if unreadable."""
    res = _ia_metadata(item_id)
    return res[1] if res is not None else None


_ORIG_IA_FILES = ia_files
_ORIG_IA_FILE_SIZES = ia_file_sizes


def _get_ia_files(item_id, cache=None):
    if ia_files is not _ORIG_IA_FILES:
        return ia_files(item_id)
    res = _ia_metadata(item_id, cache=cache)
    return res[0] if res is not None else None


def _get_ia_file_sizes(item_id, cache=None):
    if ia_file_sizes is not _ORIG_IA_FILE_SIZES:
        return ia_file_sizes(item_id)
    res = _ia_metadata(item_id, cache=cache)
    return res[1] if res is not None else None


def parse_seconds(value):
    if not value:
        return None
    value = str(value).strip()
    if re.fullmatch(r"\d+(\.\d+)?", value):
        return float(value)
    parts = value.split(":")
    try:
        if len(parts) == 3:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + float(parts[2])
        if len(parts) == 2:
            return int(parts[0]) * 60 + float(parts[1])
    except ValueError:
        pass
    return None


# --------------------------------------------------------------------------
# matching an archived filename back to its twitch VOD
# --------------------------------------------------------------------------
BOILERPLATE = {"socials", "discord", "merch", "links", "video", "vods"}


def tokens(text, channel):
    words = re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).split()
    drop = BOILERPLATE | {channel.lower()}
    return {w for w in words if len(w) > 1 and w not in drop}


def title_score(a, b, channel):
    ta, tb = tokens(a, channel), tokens(b, channel)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / len(ta | tb)


def _strip_channel_prefix(title, channel):
    if not title or not channel:
        return title or ""
    return re.sub(rf"^{re.escape(channel)}\s*-\s*", "", title, count=1, flags=re.I)


def _norm_title_exact(text, channel):
    cleaned = _strip_channel_prefix(text or "", channel)
    cleaned = re.sub(r"\s+", " ", cleaned).strip().casefold()
    return cleaned


# "[M-D-YY] channel - title.mp4" or "[M-D-YY](2) channel - title.mp4" - what this pipeline writes.
FILENAME_RE = re.compile(
    r"^\[(\d{1,2})-(\d{1,2})-(\d{2,4})\](?:\s*\(\d+\))?\s*(.*?)(?:\.(?:mp4|mkv|webm|ts))?$", re.I
)
# "channel - YYYY-MM-DD - title - [id].mp4" - an older convention some items
# were filled with by hand. Without it those VODs parse as unrecognised, so
# they never claim their Twitch id and get downloaded and uploaded a second
# time under the other naming scheme.
FILENAME_ALT_RE = re.compile(
    r"^[A-Za-z0-9_.]+\s*-\s*(\d{4})-(\d{1,2})-(\d{1,2})\s*-\s*(.*?)(?:\.(?:mp4|mkv|webm|ts))?$", re.I)
# trailing " - [1234567890]" that the alternate convention appends
TRAILING_ID_RE = re.compile(r"\s*-\s*\[\d+\]\s*$")


def parse_filename(name):
    """Archive filename -> (date, title), for either naming convention."""
    m = FILENAME_RE.match(name)
    if m:
        mo, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        title = m.group(4)
    else:
        m = FILENAME_ALT_RE.match(name)
        if not m:
            return None
        year, mo, day = int(m.group(1)), int(m.group(2)), int(m.group(3))
        title = m.group(4)
    if year < 100:
        year += 2000
    try:
        return datetime(year, mo, day).date(), TRAILING_ID_RE.sub("", title)
    except ValueError:
        return None


def claim_vod(vods, title, file_date, seconds, channel, tz=None, claimed_ids=None, state=None,
              vod_tokens=None):
    """Which twitch VOD does this archived file correspond to? id or None."""
    if isinstance(tz, str):
        tz = ZoneInfo(tz)
    target_tokens = tokens(title, channel)
    norm_target = _norm_title_exact(title, channel)
    best = None
    for v in vods:
        if target_tokens:
            vt = vod_tokens[v["id"]] if (vod_tokens is not None and v["id"] in vod_tokens) else tokens(v["title"], channel)
            if not vt:
                continue
            score = len(target_tokens & vt) / len(target_tokens | vt)
            if score < 0.5:
                continue
            exact = 1 if _norm_title_exact(v["title"], channel) == norm_target else 0
        else:
            # Emoji / CJK / symbol-only titles have no ASCII alphanumeric tokens:
            # fall back to exact normalized title match.
            if not norm_target:
                continue
            if _norm_title_exact(v["title"], channel) != norm_target:
                continue
            score = 1.0
            exact = 1

        pub_date = v["published"].astimezone(tz).date() if tz is not None else v["published"].astimezone().date()
        days = abs((pub_date - file_date).days)
        if days > 2:
            continue

        v_secs = v.get("seconds") or 0
        if seconds and v_secs:
            diff = abs(seconds - v_secs)
            if diff > max(600.0, 0.35 * max(seconds, v_secs)):
                continue
            cost = diff
        else:
            cost = 0

        # Ids already claimed in this scan stay last (one-to-one); the
        # archived-state flag only breaks ties after title/date/duration fit.
        claimed_now = 1 if (claimed_ids and v["id"] in claimed_ids) else 0
        archived = 1 if (state and str(state.get(v["id"], "")) == "archived") else 0
        key = (claimed_now, -exact, -score, days, cost, archived)
        if best is None or key < best[0]:
            best = (key, v["id"])
    return best[1] if best else None


# --------------------------------------------------------------------------
# the pipeline for one VOD
# --------------------------------------------------------------------------
def safe_filename(name):
    """Strip control chars & characters that break shells / IA, bounded to <=200 UTF-8 bytes."""
    name = re.sub(r"[\x00-\x1f\x7f]", "", name or "")
    name = re.sub(r'[\\/:*?"<>|]', "", name)
    name = re.sub(r"\s+", " ", name).strip()
    encoded = name.encode("utf-8")
    if len(encoded) > 200:
        name = encoded[:200].decode("utf-8", errors="ignore")
    name = name.strip().rstrip(" .").strip()
    return name or "untitled"


def pick_filename(stamp, channel_name, title, taken_lower):
    """
    Pick "[MM-DD-YY] channel - title.mp4", appending (2), (3), ... right after
    the date bracket whenever the candidate collides with `taken_lower`.
    """
    n = 1
    while True:
        suffix = "" if n == 1 else f"({n})"
        candidate = safe_filename(f"[{stamp}]{suffix} {channel_name} - {title}") + ".mp4"
        if candidate.lower() not in taken_lower:
            return candidate
        n += 1


# --------------------------------------------------------------------------
# routing one VOD to one of a channel's collections (opt-in per channel)
# --------------------------------------------------------------------------
# A channel without a "routing" block is untouched: everything goes to
# defaultItemId exactly as before. With one, e.g.
#
#   "routing": {"asmrCollection": "asmr", "varietyCollection": "gaming",
#               "asmrCategories": ["ASMR"], "asmrTitleKeywords": ["asmr"]}
#
# the Twitch category decides when Twitch reports one (ASMR category -> the ASMR
# collection, any other category -> variety). Only when a VOD has no category
# does the title decide (contains a keyword -> ASMR, otherwise variety).
def channel_items(ch):
    """Every archive.org item a channel can hold, default first, no duplicates."""
    cols = ch.get("collections")
    col_vals = list(cols.values()) if isinstance(cols, dict) else []
    return list(dict.fromkeys([ch["defaultItemId"]] + col_vals))


def routing_problem(ch):
    """Why this channel's routing block is unusable (a string), or None if fine."""
    r = ch.get("routing")
    if not r:
        return None
    if not isinstance(r, dict):
        return f"routing must be an object, got {type(r).__name__}"
    cols = ch.get("collections")
    if not isinstance(cols, dict):
        return "routing requires a collections object"
    for field in ("asmrCollection", "varietyCollection"):
        col_name = r.get(field)
        if not isinstance(col_name, str) or col_name not in cols or not cols[col_name]:
            return f"routing.{field}={col_name!r} is not one of the channel's collections"
    return None


def route_item(ch, title, category=None):
    """-> (item_id, why). The channel's default item when it has no routing."""
    r = ch.get("routing")
    if not r or not isinstance(r, dict):
        return ch["defaultItemId"], "default"
    cols = ch.get("collections") or {}
    keywords = [k for k in (r.get("asmrTitleKeywords") or []) if isinstance(k, str) and k]
    categories = {c.casefold() for c in (r.get("asmrCategories") or []) if isinstance(c, str) and c}
    title_str = title if isinstance(title, str) else ""
    cat_str = category if isinstance(category, str) else ""
    title_asmr = any(k.casefold() in title_str.casefold() for k in keywords)
    if cat_str:
        is_asmr = cat_str.casefold() in categories
        why = f"category {cat_str!r}"
        if title_asmr and not is_asmr:
            why += " (title mentions ASMR but category wins)"
    else:
        is_asmr = title_asmr
        why = "no category, title says ASMR" if is_asmr else "no category, title has no ASMR"
    return cols[r["asmrCollection" if is_asmr else "varietyCollection"]], why


# A routed download remembers where it is going in "<file>.mp4.dest", so a file
# left behind by a crash or a failed upload is retried into the SAME item rather
# than guessed again (the category is not in the filename).
def dest_marker(path):
    return path.with_name(path.name + ".dest")


def remember_destination(path, item_id):
    marker = dest_marker(path)
    marker.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=marker.parent, prefix=marker.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(item_id + "\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, marker)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def recall_destination(ch, path):
    """-> (item_id, why) for a leftover file in a routed channel's workDir."""
    try:
        item_id = dest_marker(path).read_text(encoding="utf-8").strip()
    except OSError:
        item_id = None
    if item_id in channel_items(ch):
        return item_id, "remembered destination"
    parsed = parse_filename(path.name)
    raw_title = parsed[1] if parsed else path.stem
    clean_title = _strip_channel_prefix(raw_title, ch.get("channel", ""))
    item_id, why = route_item(ch, clean_title)
    return item_id, ("destination marker unusable, " if dest_marker(path).exists() else "no destination marker, ") + why


def remove_local(path):
    path.unlink(missing_ok=True)
    dest_marker(path).unlink(missing_ok=True)


def estimate_gb(seconds):
    """Rough size estimate: observed ~3.2 GB per hour for these 1080p streams."""
    return (seconds / 3600.0) * 3.2 if seconds else 12.0


def _existing_ancestor(path):
    p = Path(path)
    while not p.exists() and p != p.parent:
        p = p.parent
    return p


def free_gb(path):
    return shutil.disk_usage(_existing_ancestor(path)).free / GB


def local_stamp(cfg, when):
    """
    "MM-DD-YY" in the streamer's timezone, NOT the VM's.

    The box runs UTC. Evening streams start after 18:00 local, which is already
    the next day in UTC, so stamping in UTC puts them a day ahead of the files
    the Windows box named in local time and scrambles the site's date sort.
    """
    tz = ZoneInfo(cfg.get("timezone", "America/Mexico_City"))
    return when.astimezone(tz).strftime("%m-%d-%y")


def recording_in_progress(cfg):
    """
    True while vodrec holds the disk lock.

    Only vodrec ever takes it; we just test and step aside. A live stream can't
    be re-fetched, a VOD download can - so the recorder always wins.
    """
    if fcntl is None:
        return False
    path = Path(cfg.get("lockFile", "/opt/vodsync/.recording.lock"))
    if not path.exists():
        return False
    try:
        with open(path, "a") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fh, fcntl.LOCK_UN)
        return False
    except BlockingIOError:
        return True
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return True
        if exc.errno != errno.ENOENT:
            log.warning("could not probe recording lock %s: %s", path, exc)
        return False
    except Exception:
        return False


def iter_bounded_lines(stream, max_chars, strip_all=False, read_bytes=4096):
    """
    Yield lines from a binary pipe, UTF-8 decoded with replacement and clipped to
    the first `max_chars` characters. Trailing CR/LF is dropped; with `strip_all`
    the line is stripped on both sides and blank lines are skipped. Memory stays
    within `read_bytes` + `max_chars` however long a line is; the rest of an
    over-long line is discarded through its newline.
    """
    decoder = codecs.getincrementaldecoder("utf-8")("replace")
    strip = None if strip_all else "\r\n"
    head, extra, pending = "", False, False   # kept prefix; non-strippable text past cap; line in progress
    while True:
        piece = stream.readline(read_bytes)
        text = decoder.decode(piece, not piece)
        pending = pending or bool(piece)
        end = not piece or text.endswith("\n")
        if strip_all and not head:
            text = text.lstrip()
        room = max_chars - len(head)
        head += text[:room]
        extra = extra or bool(text[room:].strip(strip))
        if not end:
            continue
        if pending:
            line = head if extra else head.rstrip(strip)
            if line or not strip_all:
                yield line
        if not piece:
            return
        head, extra, pending = "", False, False


def _drain_stream(stream, buf):
    """Read lines from a subprocess pipe into a bounded deque (line-capped, UTF-8 replace)."""
    try:
        for text in iter_bounded_lines(stream, _STDERR_LINE_LIMIT):
            buf.append(text)
    except Exception:
        pass
    finally:
        try:
            stream.close()
        except Exception:
            pass


def _terminate_proc(proc, grace=5.0):
    if proc is None:
        return
    try:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=grace)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    pass
    except OSError:
        pass


def _ensure_streamlink_auth(auth_conf, token):
    """Write 0600 streamlink auth config atomically, skipping rewrite if unchanged."""
    desired = f"twitch-api-header=Authorization=OAuth {token}\n"
    try:
        st = auth_conf.stat()
        mode_ok = (os.name == "nt") or ((st.st_mode & 0o777) == 0o600)
        if mode_ok and auth_conf.read_text(encoding="utf-8") == desired:
            return
    except OSError:
        pass
    auth_conf.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=auth_conf.parent, prefix=auth_conf.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(desired)
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, 0o600)
        os.replace(tmp, auth_conf)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _build_ffmpeg_cmd(cfg, tmp, seconds, use_moov_size=True):
    if use_moov_size and seconds and seconds > 0:
        moov = max(8 * 1024 * 1024, int(seconds * 2048))
        extra = ["-moov_size", str(moov)]
    else:
        extra = ["-movflags", "+faststart"]
    return [
        cfg["ffmpegExe"], "-hide_banner", "-loglevel", "error", "-y",
        "-i", "pipe:0", "-c", "copy", "-map", "0:v?", "-map", "0:a?",
        "-bsf:a", "aac_adtstoasc", *extra, "-f", "mp4", str(tmp),
    ]


def _run_download_pipe(sl, ff, tmp, work, cfg, stop_event=None):
    tmp.unlink(missing_ok=True)
    sl_buf = collections.deque(maxlen=_STDERR_MAX_LINES)
    ff_buf = collections.deque(maxlen=_STDERR_MAX_LINES)
    p1 = None
    p2 = None
    t1 = None
    t2 = None
    aborted_reason = None
    stall_secs = float(cfg.get("stallMinutes", 10)) * 60.0
    reserve = float(cfg.get("reserveGB", 2))
    check_interval = max(0.05, float(cfg.get("watchdogIntervalSeconds", 5)))

    try:
        p1 = subprocess.Popen(sl, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if fcntl is not None and p1.stdout is not None:
            try:
                fcntl.fcntl(p1.stdout, 1031, 1024 * 1024)   # F_SETPIPE_SZ (Linux)
            except (OSError, ValueError, TypeError):
                pass
        p2 = subprocess.Popen(ff, stdin=p1.stdout, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        if p1.stdout is not None:
            p1.stdout.close()  # let p1 get SIGPIPE if p2 dies

        if p1.stderr is not None:
            t1 = threading.Thread(target=_drain_stream, args=(p1.stderr, sl_buf), daemon=True)
            t1.start()
        if p2.stderr is not None:
            t2 = threading.Thread(target=_drain_stream, args=(p2.stderr, ff_buf), daemon=True)
            t2.start()

        last_size = 0
        last_growth = time.monotonic()

        while p2.poll() is None:
            if stop_event is not None and stop_event.is_set():
                aborted_reason = "shutdown requested"
                break
            wait_step = min(check_interval, 1.0) if stop_event is not None else check_interval
            try:
                p2.wait(timeout=wait_step)
                break
            except subprocess.TimeoutExpired:
                pass
            if stop_event is not None and stop_event.is_set():
                aborted_reason = "shutdown requested"
                break
            if recording_in_progress(cfg):
                aborted_reason = "live recording started mid-download"
                break
            if free_gb(work) < reserve:
                aborted_reason = f"low disk ({free_gb(work):.1f} GB < {reserve:.1f} GB reserve)"
                break
            try:
                cur_size = tmp.stat().st_size
            except OSError:
                cur_size = 0
            now_m = time.monotonic()
            if cur_size > last_size:
                last_size = cur_size
                last_growth = now_m
            elif stall_secs > 0 and (now_m - last_growth) >= stall_secs:
                aborted_reason = f"stalled (no growth for {stall_secs / 60:.1f} min)"
                break

        if aborted_reason:
            _terminate_proc(p1)
            _terminate_proc(p2)
        else:
            p2.wait()
            if p1.poll() is None:
                try:
                    p1.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    _terminate_proc(p1)
    finally:
        _terminate_proc(p1)
        _terminate_proc(p2)
        if t1 is not None:
            t1.join(timeout=5)
        if t2 is not None:
            t2.join(timeout=5)
        for proc in (p1, p2):
            if proc is not None:
                for pipe in (getattr(proc, "stdin", None), getattr(proc, "stdout", None), getattr(proc, "stderr", None)):
                    if pipe is not None:
                        try:
                            pipe.close()
                        except Exception:
                            pass

    p1_rc = p1.returncode if p1 is not None else -1
    p2_rc = p2.returncode if p2 is not None else -1
    return p1_rc, p2_rc, list(sl_buf), list(ff_buf), aborted_reason


def _is_auth_failure(sl_lines):
    joined = "\n".join(sl_lines).lower()
    return any(pat in joined for pat in _AUTH_ERR_PATTERNS)


def download_and_remux(vod, out_path, cfg, token=None, dry_run=False, stop_event=None):
    """
    streamlink -> stdout -> ffmpeg -> moov-first mp4.

    Piping means the .ts never hits disk, so peak usage is just the finished
    mp4 (the Windows version needed room for both at once).
    """
    _THREAD_LOCAL.last_download_abort = None
    _THREAD_LOCAL.last_download_auth_error = False

    url = f"https://www.twitch.tv/videos/{vod['id']}"
    tmp = out_path.with_suffix(".part.mp4")

    seg_threads = int(cfg.get("streamSegmentThreads", 4))
    ringbuf = str(cfg.get("ringbufferSize", "32M"))

    # No --twitch-disable-ads: streamlink 8.5 has already disabled it ("will be
    # removed in the future"), and once removed it becomes a hard error that
    # would break every download here.
    sl = [cfg["streamlinkExe"]]
    if token:
        # Handed over in a 0600 config file rather than on the command line:
        # argv is world-readable via `ps`, and this token authenticates the
        # whole Twitch account, not just the one channel.
        auth_conf = Path(cfg.get("streamlinkAuthFile", "/opt/vodsync/.streamlink-auth"))
        if not dry_run:
            _ensure_streamlink_auth(auth_conf, token)
        sl += ["--config", str(auth_conf)]
    sl += [
        "--stream-segment-threads", str(seg_threads),
        "--ringbuffer-size", ringbuf,
        "--stream-timeout", "60",
        "--stream-segment-attempts", "5",
        "--stdout", url, cfg.get("quality", "best"),
    ]
    seconds = float(vod.get("seconds") or 0)
    use_moov = seconds > 0
    ff = _build_ffmpeg_cmd(cfg, tmp, seconds, use_moov_size=use_moov)

    if dry_run:
        log.info("    [dry-run] %s | %s", " ".join(sl), " ".join(ff))
        return False

    log.info("    downloading + remuxing -> %s", out_path.name)
    started = time.monotonic()
    p1_rc, p2_rc, sl_lines, ff_lines, aborted = _run_download_pipe(
        sl, ff, tmp, out_path.parent, cfg, stop_event=stop_event
    )

    if use_moov and aborted is None and p2_rc != 0 and "moov_size" in "\n".join(ff_lines).lower():
        log.warning("    ffmpeg rejected -moov_size; retrying with +faststart")
        ff = _build_ffmpeg_cmd(cfg, tmp, seconds, use_moov_size=False)
        p1_rc, p2_rc, sl_lines, ff_lines, aborted = _run_download_pipe(
            sl, ff, tmp, out_path.parent, cfg, stop_event=stop_event
        )

    if aborted or p1_rc != 0 or p2_rc != 0 or not tmp.exists() or tmp.stat().st_size == 0:
        _THREAD_LOCAL.last_download_abort = aborted
        if _is_auth_failure(sl_lines):
            _THREAD_LOCAL.last_download_auth_error = True
        detail = aborted or "; ".join((ff_lines[-3:] + sl_lines[-3:])[-4:])
        log.error("    download/remux failed (streamlink=%s ffmpeg=%s): %s",
                  p1_rc, p2_rc, detail[:300])
        tmp.unlink(missing_ok=True)
        return False

    tmp.replace(out_path)
    mins = (time.monotonic() - started) / 60.0
    log.info("    done: %.2f GB in %.1f min", out_path.stat().st_size / GB, mins)
    return True


_ORIG_DOWNLOAD_AND_REMUX = download_and_remux


def _call_download_and_remux(vod, out_path, cfg, token=None, dry_run=False, stop_event=None):
    """Call download_and_remux while staying compatible with 5-arg test mocks."""
    if download_and_remux is _ORIG_DOWNLOAD_AND_REMUX:
        return download_and_remux(vod, out_path, cfg, token=token, dry_run=dry_run, stop_event=stop_event)
    try:
        params = inspect.signature(download_and_remux).parameters
    except (ValueError, TypeError):
        return download_and_remux(vod, out_path, cfg, token)
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    if has_varkw or "stop_event" in params:
        return download_and_remux(vod, out_path, cfg, token, dry_run=dry_run, stop_event=stop_event)
    return download_and_remux(vod, out_path, cfg, token)


def _load_ia_s3_keys():
    """Find Archive.org S3 access/secret keys from IA_CONFIG_FILE, XDG/internetarchive/ia.ini, ~/.config/ia.ini, or ~/.ia."""
    candidates = []
    env_path = os.environ.get("IA_CONFIG_FILE")
    if env_path:
        candidates.append(Path(env_path))
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        candidates.append(Path(xdg) / "internetarchive" / "ia.ini")
        candidates.append(Path(xdg) / "ia.ini")
    candidates.append(Path.home() / ".config" / "internetarchive" / "ia.ini")
    candidates.append(Path.home() / ".config" / "ia.ini")
    candidates.append(Path.home() / ".ia")

    for p in candidates:
        try:
            if not p.is_file():
                continue
            parser = configparser.ConfigParser(interpolation=None)
            parser.read(p, encoding="utf-8")
            if parser.has_section("s3"):
                access = parser.get("s3", "access", fallback="").strip()
                secret = parser.get("s3", "secret", fallback="").strip()
                if access and secret:
                    return access, secret
        except Exception:
            continue
    return None


def _run_bounded_command(cmd, timeout, stdin_bytes=None):
    """Run a command with overall timeout and bounded stdout/stderr tails."""
    out_buf = collections.deque(maxlen=_STDERR_MAX_LINES)
    err_buf = collections.deque(maxlen=_STDERR_MAX_LINES)
    proc = None
    t_out = None
    t_err = None
    timed_out = False
    try:
        proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if stdin_bytes is not None and proc.stdin is not None:
            try:
                proc.stdin.write(stdin_bytes)
                proc.stdin.flush()
            except BrokenPipeError:
                pass
            finally:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
        if proc.stdout is not None:
            t_out = threading.Thread(target=_drain_stream, args=(proc.stdout, out_buf), daemon=True)
            t_out.start()
        if proc.stderr is not None:
            t_err = threading.Thread(target=_drain_stream, args=(proc.stderr, err_buf), daemon=True)
            t_err.start()
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            _terminate_proc(proc)
    finally:
        _terminate_proc(proc)
        if t_out is not None:
            t_out.join(timeout=5)
        if t_err is not None:
            t_err.join(timeout=5)
        if proc is not None:
            for pipe in (proc.stdin, proc.stdout, proc.stderr):
                if pipe is not None:
                    try:
                        pipe.close()
                    except Exception:
                        pass
    rc = -1 if timed_out else (proc.returncode if proc is not None else -1)
    return rc, list(out_buf), list(err_buf), timed_out


def _curl_escape(val):
    return val.replace("\\", "\\\\").replace('"', '\\"')


def ia_upload(item_id, path, cfg):
    path = Path(path)
    try:
        size = path.stat().st_size
    except OSError as exc:
        log.error("    upload failed: cannot stat %s: %s", path, exc)
        return False

    timeout = max(1800, min(28800, int(size / 100_000)))
    use_curl = cfg.get("uploadEngine", "curl") != "ia"
    curl_exe = (cfg.get("curlExe") or shutil.which("curl")) if use_curl else None
    s3_keys = _load_ia_s3_keys() if (use_curl and curl_exe) else None

    if use_curl and curl_exe and s3_keys:
        access, secret = s3_keys
        encoded_name = urllib.parse.quote(path.name, safe="")
        url = f"https://s3.us.archive.org/{item_id}/{encoded_name}"
        log.info("    uploading to archive.org/%s (curl)", item_id)
        cfg_lines = [
            f'header = "Authorization: LOW {_curl_escape(access)}:{_curl_escape(secret)}"',
            f'header = "x-archive-size-hint: {size}"',
        ]
        if cfg.get("noDerive"):
            cfg_lines.append('header = "x-archive-queue-derive: 0"')
        stdin_bytes = ("\n".join(cfg_lines) + "\n").encode("utf-8")
        cmd = [
            curl_exe,
            "--globoff",
            "-K", "-",
            "--upload-file", str(path),
            "--http1.1",
            "--keepalive-time", "60",
            "--connect-timeout", "30",
            "--speed-limit", "25000",
            "--speed-time", "180",
            "--retry", "6",
            "--retry-delay", "30",
            "--retry-all-errors",
            "--fail-with-body",
            "-sS",
            url,
        ]
        rc, out_lines, err_lines, timed_out = _run_bounded_command(
            cmd, timeout=timeout, stdin_bytes=stdin_bytes
        )
        if timed_out:
            log.error("    curl: upload timed out after %ds", timeout)
            return False
        if rc != 0:
            tail = (err_lines or out_lines)[-4:]
            for line in tail:
                safe_line = line.replace(secret, "***").replace(access, "***")
                log.error("    curl: %s", safe_line.strip())
            return False
        return True

    log.info("    uploading to archive.org/%s", item_id)
    cmd = [
        cfg["iaExe"], "upload", item_id, str(path),
        "--retries=10", "--retries-sleep=30", f"--size-hint={size}",
    ]
    if cfg.get("noDerive"):
        cmd.append("--no-derive")
    rc, out_lines, err_lines, timed_out = _run_bounded_command(cmd, timeout=timeout)
    if timed_out:
        log.error("    ia: upload timed out after %ds", timeout)
        return False
    if rc != 0:
        tail = (err_lines or out_lines)[-4:]
        for line in tail:
            log.error("    ia: %s", line.strip())
        return False
    return True


def ia_confirms(item_id, filename, timeout_min=45, expected_size=None, stop_event=None):
    """Poll until archive.org lists the file (and matches expected_size when given)."""
    deadline = time.monotonic() + max(0.0, float(timeout_min)) * 60.0
    schedule = (15, 30, 45, 60)
    attempt = 0
    while True:
        if stop_event is not None and stop_event.is_set():
            return False
        if expected_size is not None:
            if ia_file_sizes is not _ORIG_IA_FILE_SIZES:
                sizes = ia_file_sizes(item_id)
            else:
                meta = _ia_metadata(item_id)
                sizes = meta[1] if meta is not None else None
            if sizes is not None and filename in sizes and sizes[filename] == expected_size:
                return True
        else:
            files = ia_files(item_id)
            if files is not None and any(n == filename for n, _ in files):
                return True

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        wait = min(schedule[min(attempt, len(schedule) - 1)], remaining)
        attempt += 1
        if stop_event is not None:
            if stop_event.wait(wait):
                return False
        else:
            time.sleep(wait)


_ORIG_IA_CONFIRMS = ia_confirms


def _call_ia_confirms(item_id, filename, timeout_min=45, expected_size=None, stop_event=None):
    """Call ia_confirms while staying compatible with 3-arg test mocks."""
    if ia_confirms is _ORIG_IA_CONFIRMS:
        return ia_confirms(item_id, filename, timeout_min=timeout_min,
                           expected_size=expected_size, stop_event=stop_event)
    try:
        params = inspect.signature(ia_confirms).parameters
    except (ValueError, TypeError):
        return ia_confirms(item_id, filename, timeout_min=timeout_min)
    has_varkw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs = {"timeout_min": timeout_min}
    if has_varkw or "expected_size" in params:
        kwargs["expected_size"] = expected_size
    if has_varkw or "stop_event" in params:
        kwargs["stop_event"] = stop_event
    return ia_confirms(item_id, filename, **kwargs)


def fire_hook(url, reason):
    """Trigger a deploy webhook via POST; any 2xx response succeeds even with non-JSON/empty body."""
    if not url:
        return
    hdrs = {"Content-Type": "application/json", "User-Agent": "vodsync"}
    body = b"{}"
    use_requests = (urllib.request.urlopen is _ORIG_URLOPEN and requests is not None)
    catch_types = (urllib.error.URLError, OSError, http.client.HTTPException)
    if requests is not None:
        catch_types = catch_types + (requests.RequestException,)

    tries = 2
    last = None
    for attempt in range(1, tries + 1):
        delay = 3 * attempt
        try:
            if use_requests:
                sess = _get_requests_session()
                resp = sess.post(url, data=body, headers=hdrs, timeout=30)
                if 200 <= resp.status_code < 300:
                    log.info("  deploy hook fired (%s)", reason)
                    return
                err = requests.HTTPError(f"HTTP {resp.status_code}", response=resp)
                if _is_permanent_4xx(resp.status_code):
                    raise err
                if resp.status_code in (429, 503):
                    delay = _parse_retry_after(resp.headers.get("Retry-After"), delay)
                last = err
            else:
                req = urllib.request.Request(url, data=body, headers=hdrs)
                with urllib.request.urlopen(req, timeout=30) as resp:
                    status = getattr(resp, "status", None)
                    if status is None and hasattr(resp, "getcode"):
                        status = resp.getcode()
                    resp.read()
                    if status is None or (200 <= status < 300):
                        log.info("  deploy hook fired (%s)", reason)
                        return
                    last = RuntimeError(f"HTTP {status}")
        except urllib.error.HTTPError as exc:
            if _is_permanent_4xx(exc.code):
                last = exc
                break
            if exc.code in (429, 503):
                hdr_ra = exc.headers.get("Retry-After") if getattr(exc, "headers", None) else None
                delay = _parse_retry_after(hdr_ra, delay)
            last = exc
        except catch_types as exc:
            if _is_permanent_4xx(_http_status(exc)):
                last = exc
                break
            last = exc
        if attempt < tries:
            time.sleep(delay)
    log.warning("  deploy hook failed: %s", last)


def _leftover_state_key(item_id, filename):
    return f"leftover:{item_id}:{filename}"


def _parse_uploaded_age_hours(status_str):
    """Parse 'uploaded:<iso>' -> age in hours, or None if malformed."""
    try:
        iso = status_str.split(":", 1)[1]
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
    except (ValueError, IndexError, TypeError):
        return None


def _parse_leftover_upload(val):
    """Parse 'uploaded:<size>:<iso>' -> (size_int, age_hours) or None."""
    if not isinstance(val, str) or not val.startswith("uploaded:"):
        return None
    parts = val.split(":", 2)
    if len(parts) != 3:
        return None
    try:
        sz = int(parts[1])
        dt = datetime.fromisoformat(parts[2])
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        hours = (datetime.now(timezone.utc) - dt).total_seconds() / 3600.0
        return sz, hours
    except (ValueError, TypeError):
        return None


def _clear_leftover_state(state, filename):
    if state is None:
        return False
    suffix = ":" + filename
    removed = False
    for k in [k for k in list(state.keys()) if isinstance(k, str) and k.startswith("leftover:") and k.endswith(suffix)]:
        state.pop(k, None)
        removed = True
    return removed


def reconcile_workdir(ch, cfg, errors=None, dry_run=False, meta_cache=None, state=None,
                      persist=None, stop_event=None):
    """
    Clear files an earlier pass left behind: uploaded but not yet listed by
    archive.org (its indexing can lag well past our confirmation window), or
    interrupted mid-flight.

    Without this, ONE unconfirmed file wedges the channel permanently - it
    holds disk, the next VOD then fails its free-space check, and every later
    pass stops in exactly the same place.

    Failed re-uploads are appended to `errors`; "uploaded but not yet
    confirmed" is archive.org lag, not a failure.
    """
    errors = errors if errors is not None else []
    work = Path(ch["workDir"])
    if not work.exists():
        return False

    for part in work.glob("*.part.mp4"):      # interrupted download, never usable
        if dry_run:
            log.info("  [dry-run] would discard partial download %s", part.name[:50])
        else:
            log.info("  discarding partial download %s", part.name[:50])
            part.unlink(missing_ok=True)

    # Clean orphan .mp4.dest markers regardless of whether routing is currently enabled
    for marker in work.glob("*.mp4.dest"):
        if not marker.with_name(marker.name[:-len(".dest")]).exists():
            if dry_run:
                log.info("  [dry-run] would discard orphan marker %s", marker.name[:50])
            else:
                marker.unlink(missing_ok=True)

    routed = bool(ch.get("routing"))
    leftovers = []
    for path in sorted(work.glob("*.mp4")):
        try:
            sz = path.stat().st_size
        except OSError:
            continue
        if sz == 0:
            if dry_run:
                log.warning("  [dry-run] would discard 0-byte leftover %s", path.name[:50])
            else:
                log.warning("  discarding empty (0-byte) leftover %s", path.name[:50])
                remove_local(path)
            continue
        leftovers.append(path)

    if not leftovers:
        return False

    # A routed channel can hold a leftover in any of its items, so look in all
    # of them before deciding it was never uploaded.
    remotes = {}
    for item in (channel_items(ch) if routed else [ch["defaultItemId"]]):
        remotes[item] = _get_ia_file_sizes(item, cache=meta_cache)
        if remotes[item] is None:
            log.warning("  %d leftover file(s) but archive.org unreadable - leaving them", len(leftovers))
            return False

    dirty = False
    recovered_published = 0
    delete_after = ch.get("deleteAfterUpload", True)
    confirm_min = cfg.get("reconcileConfirmTimeoutMin", cfg.get("confirmTimeoutMin", 1))

    for path in leftovers:
        if stop_event is not None and stop_event.is_set():
            log.info("  shutdown requested - stopping leftover reconcile")
            break
        if recording_in_progress(cfg):
            log.info("  live recording started - stopping leftover reconcile")
            break
        local = path.stat().st_size
        if routed:
            item_id, how = recall_destination(ch, path)
            log.info("  leftover %s -> %s (%s)", path.name[:50], item_id, how)
        else:
            item_id = ch["defaultItemId"]
        size = remotes[item_id].get(path.name)
        if any(r.get(path.name) == local for r in remotes.values()):
            if dry_run:
                log.info("  [dry-run] leftover already on archive.org: %s", path.name[:50])
                continue
            if _clear_leftover_state(state, path.name):
                dirty = True
                recovered_published += 1
                _do_persist(state, persist, dry_run)
            if delete_after:
                remove_local(path)
                log.info("  leftover already on archive.org, deleted locally: %s", path.name[:50])
            else:
                log.info("  leftover already on archive.org (keeping local copy): %s", path.name[:50])
            continue

        # Avoid re-uploading a leftover already accepted by IA within the last 48h
        if state is not None:
            prev_up = _parse_leftover_upload(state.get(_leftover_state_key(item_id, path.name)))
            if prev_up is not None and prev_up[0] == local and prev_up[1] < 48:
                log.info("  leftover %s uploaded %.1fh ago, archive.org still publishing it",
                         path.name[:50], prev_up[1])
                continue

        why = "never uploaded" if size is None else f"size mismatch (local {local}, remote {size})"
        if dry_run:
            log.info("  [dry-run] leftover %s - would re-upload %s -> %s", why, path.name[:50], item_id)
            continue
        log.info("  leftover %s - re-uploading %s", why, path.name[:50])
        if not ia_upload(item_id, path, cfg):
            errors.append(f"re-upload of leftover {path.name[:50]} failed")
            log.warning("  re-upload not confirmed; will retry next pass")
            break
        if meta_cache is not None:
            meta_cache.pop(item_id, None)
        if _call_ia_confirms(item_id, path.name, timeout_min=confirm_min,
                             expected_size=local, stop_event=stop_event):
            if _clear_leftover_state(state, path.name):
                dirty = True
                _do_persist(state, persist, dry_run)
            recovered_published += 1
            if delete_after:
                remove_local(path)
                log.info("  re-upload confirmed, deleted locally")
            else:
                log.info("  re-upload confirmed (keeping local copy)")
        else:
            if state is not None:
                state[_leftover_state_key(item_id, path.name)] = f"uploaded:{local}:{utc_iso()}"
                dirty = True
                _do_persist(state, persist, dry_run)
            log.warning("  re-upload not confirmed; will retry next pass")

    if recovered_published and not dry_run:
        fire_hook(ch.get("vercelDeployHook"), f"{recovered_published} recovered leftover(s)")
    return dirty


# --------------------------------------------------------------------------
# one channel (phased so main() can run Phase 1 across all channels, then
# Phase 2 round-robin, while sync_channel() still works standalone)
# --------------------------------------------------------------------------
class _ChannelPlan:
    def __init__(self, key, ch, token, routed, work, errors):
        self.key = key
        self.ch = ch
        self.token = token
        self.routed = routed
        self.work = work
        self.errors = errors
        self.pending = collections.deque()
        self.taken_names = set()
        self.dirty = False
        self.uploaded = 0
        self.confirmed = 0
        self.stopped = False


def _should_write_ledger(cfg, persist, dry_run):
    if dry_run:
        return False
    return ("stateDir" in cfg) or (persist is not None)


def _prepare_channel(key, ch, cfg, state, dry_run=False, errors=None, meta_cache=None,
                     persist=None, stop_event=None):
    """
    Phase 1 for one channel: validate config, reconcile leftovers, query Twitch,
    claim already-archived VODs, fire newly-published hooks, and build the
    pending download batch.
    """
    errors = errors if errors is not None else []
    login = ch["channel"].lower()
    # Only channels that opt in use the account token, so the existing public
    # channels keep making plain unauthenticated requests.
    token = cfg.get("twitchAuthToken") if ch.get("needsAuth") else None
    if ch.get("needsAuth") and not token:
        log.error("  %s needs auth but no twitchAuthToken is set - skipping", key)
        errors.append("needs auth but no twitchAuthToken is set")
        return None
    log.info("=== %s ===%s", key, "  (authenticated)" if token else "")
    problem = routing_problem(ch)
    if problem:
        # Never guess a destination: a misrouted upload can't be undone from here.
        log.error("  %s - skipping", problem)
        errors.append(problem)
        return None
    routed = bool(ch.get("routing"))

    work = Path(ch["workDir"])
    if not dry_run:
        work.mkdir(parents=True, exist_ok=True)
    plan = _ChannelPlan(key, ch, token, routed, work, errors)

    if reconcile_workdir(ch, cfg, errors, dry_run=dry_run, meta_cache=meta_cache,
                         state=state, persist=persist, stop_event=stop_event):
        plan.dirty = True

    try:
        vods = twitch_vods(login, token, with_category=routed)
    except Exception as exc:
        log.error("  twitch VOD list failed: %s", exc)
        errors.append(f"twitch VOD list failed: {exc}")
        return plan
    if not vods:
        log.info("  no saved VODs on twitch")
        return plan

    # Skip the in-progress broadcast, and anything too fresh to have finalised.
    now = datetime.now(timezone.utc)
    newest = vods[-1]
    live = is_live(login, token, newest["id"])   # True = protect the newest VOD
    eligible = []
    for v in vods:
        if live and v["id"] == newest["id"]:
            log.info("  skipping %s - channel is live (in-progress broadcast)", v["id"])
            continue
        if (now - v["published"]) < timedelta(minutes=MIN_AGE_MINUTES):
            continue
        eligible.append(v)

    unchecked = [v for v in eligible if str(state.get(v["id"], "")) not in ("archived", "gaveup")]
    if not unchecked:
        log.info("  up to date (%d eligible VODs checked)", len(eligible))
        return plan

    # What's already archived? (permanent -> remembered in state)
    item_ids = list(dict.fromkeys(list((ch.get("collections") or {}).values()) + [ch["defaultItemId"]]))
    tz = ZoneInfo(cfg.get("timezone", "America/Mexico_City"))
    vod_tokens = {v["id"]: tokens(v["title"], login) for v in eligible}
    claimed = {}       # vod_id -> (item_id, filename)
    meta_failed = False
    remote_names = set()

    for item in item_ids:
        files = _get_ia_files(item, cache=meta_cache)
        if files is None:
            meta_failed = True
            continue
        for name, seconds in files:
            remote_names.add(name.lower())
            parsed = parse_filename(name)
            if not parsed:
                continue
            vid = claim_vod(
                eligible, parsed[1], parsed[0], seconds, login,
                tz=tz, claimed_ids=claimed, state=state, vod_tokens=vod_tokens,
            )
            if vid and vid not in claimed:
                claimed[vid] = (item, name)

    published = 0      # uploads archive.org has published since the last pass
    missing = []
    state_changed_here = False
    for v in unchecked:
        status = str(state.get(v["id"], ""))
        if v["id"] in claimed:
            if status != "archived":
                if status.startswith("uploaded:"):
                    # It went live on archive.org only now, so the site build
                    # fired at upload time could not have included it. This is
                    # the point at which a rebuild actually picks it up.
                    published += 1
                    log.info("  %s is now published on archive.org", v["id"])
                    if _should_write_ledger(cfg, persist, dry_run):
                        c_item, c_name = claimed[v["id"]]
                        append_discovery_ledger(cfg, {
                            "event": "published",
                            "channel": key,
                            "vodId": str(v["id"]),
                            "stamp": local_stamp(cfg, v["published"]),
                            "publishedAt": v["published"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "iaItem": c_item,
                            "videoFile": c_name,
                            "ts": utc_iso(),
                        })
                if not dry_run:
                    state[v["id"]] = "archived"
                    plan.dirty = True
                    state_changed_here = True
            continue
        if status.startswith("uploaded:"):
            hours = _parse_uploaded_age_hours(status)
            if hours is None:
                log.warning("  %s has malformed uploaded timestamp (%r) - fetching again", v["id"], status)
            elif hours < 48:
                log.info("  %s uploaded %.1fh ago, archive.org still publishing it", v["id"], hours)
                continue
            else:
                log.warning("  %s uploaded %.0fh ago and never appeared - fetching again", v["id"], hours)
        missing.append(v)

    if state_changed_here:
        _do_persist(state, persist, dry_run)

    if published and not dry_run:
        fire_hook(ch.get("vercelDeployHook"), f"{published} newly published")

    if not missing:
        log.info("  up to date (%d eligible VODs checked)", len(eligible))
        return plan

    if meta_failed:
        # Can't confirm what's archived -> every VOD looks missing. Never
        # download in that state; we'd upload duplicates.
        log.warning("  archive.org unreadable this pass - skipping downloads to avoid duplicates")
        errors.append("archive.org unreadable - downloads skipped")
        return plan

    # Track filenames that cannot be reused for a new VOD:
    # - any remote original filename
    # - any local file that belongs to an already-uploaded VOD (leftover marker in state
    #   or deleteAfterUpload=False keeping completed files locally)
    taken = set(remote_names)
    if work.exists():
        delete_after = ch.get("deleteAfterUpload", True)
        uploaded_leftovers = {
            k.split(":", 2)[2].lower()
            for k in state.keys()
            if isinstance(k, str) and k.startswith("leftover:") and len(k.split(":", 2)) == 3
        }
        for p in work.glob("*.mp4"):
            low = p.name.lower()
            if not delete_after or low in uploaded_leftovers:
                taken.add(low)
    plan.taken_names = taken

    cap = int(ch.get("syncMaxPerPass", 3))
    batch = missing[:cap]
    log.info("  %d missing; taking %d this pass (oldest first)", len(missing), len(batch))
    plan.pending.extend(batch)
    return plan


def _process_one_vod(plan, v, cfg, state, dry_run=False, meta_cache=None,
                     persist=None, stop_event=None):
    """
    Phase 2 step for one VOD in `plan`.
    Returns True to keep processing this channel, False if this channel should
    stop for the pass (upload failure / auth error / live recording / shutdown).
    """
    ch = plan.ch
    work = plan.work
    errors = plan.errors

    if stop_event is not None and stop_event.is_set():
        log.info("  shutdown requested - stopping this pass")
        plan.stopped = True
        return False
    if recording_in_progress(cfg):
        # She went live mid-pass. A pass can run for hours, so re-check
        # between VODs rather than squatting on the disk until it ends.
        log.info("  live recording started - stopping this pass")
        plan.stopped = True
        return False

    stamp = local_stamp(cfg, v["published"])
    name = pick_filename(stamp, ch["channel"], v["title"], plan.taken_names)
    plan.taken_names.add(name.lower())
    target = work / name
    item_id, route_why = route_item(ch, v["title"], v.get("category"))
    published_iso = v["published"].astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    safe_log_title = re.sub(r"[\r\n]+", " ", v["title"])[:60]

    # Estimate + error margin + a hard reserve that is never consumed, so a
    # big VOD can't fill the disk out from under the rest of the box.
    est = estimate_gb(v["seconds"])
    need = est * 1.10 + cfg.get("reserveGB", 2)

    log.info("  VOD %s  [%s] %s", v["id"], stamp, safe_log_title)
    log.info("    source published at %s", published_iso)
    # Always logged (also for single-destination channels): chat-sync binds a VOD to its Archive item from this line.
    log.info("    routed to %s (%s)", item_id, route_why)

    already_local = False
    try:
        already_local = target.exists() and target.stat().st_size > 0
    except OSError:
        already_local = False

    if not already_local:
        disk_target = _existing_ancestor(work)
        free_now = free_gb(disk_target)
        if free_now < need:
            total = shutil.disk_usage(disk_target).total / GB
            if need > total * 0.9:
                # No amount of waiting frees enough - the disk is simply too
                # small for this VOD. Say so plainly instead of retrying
                # silently on every pass forever.
                log.error("    VOD needs ~%.1f GB but the disk is only %.0f GB - cannot fetch "
                          "this one without more space; skipping it", need, total)
                if not dry_run:
                    state[v["id"]] = "gaveup"
                    plan.dirty = True
                    _do_persist(state, persist, dry_run)
                errors.append(f"VOD {v['id']} needs ~{need:.0f} GB, disk is {total:.0f} GB")
                return True
            log.warning("    only %.1f GB free, need ~%.1f GB - skipping oversized VOD",
                        free_now, need)
            errors.append(f"low disk: {free_now:.1f} GB free, VOD {v['id']} needs ~{need:.1f} GB")
            return True

    if dry_run:
        log.info("    [dry-run] would download ~%.1f GB -> %s", estimate_gb(v["seconds"]), item_id)
        return True

    if plan.routed:
        remember_destination(target, item_id)

    write_ledger = _should_write_ledger(cfg, persist, dry_run)
    if already_local:
        log.info("    reusing existing local file -> %s", target.name)
    else:
        if write_ledger:
            append_discovery_ledger(cfg, {
                "event": "download_started",
                "channel": plan.key,
                "vodId": str(v["id"]),
                "stamp": stamp,
                "publishedAt": published_iso,
                "iaItem": item_id,
                "videoFile": target.name,
                "ts": utc_iso(),
            })
        _THREAD_LOCAL.last_download_abort = None
        _THREAD_LOCAL.last_download_auth_error = False
        if not _call_download_and_remux(v, target, cfg, plan.token, stop_event=stop_event):
            dest_marker(target).unlink(missing_ok=True)
            aborted = getattr(_THREAD_LOCAL, "last_download_abort", None)
            auth_err = getattr(_THREAD_LOCAL, "last_download_auth_error", False)
            if auth_err:
                log.error("    authentication failed for %s - stopping channel without burning attempts", plan.key)
                errors.append(f"auth failed downloading VOD {v['id']}")
                plan.stopped = True
                return False
            if aborted and ("live recording" in aborted or "shutdown" in aborted):
                log.info("    download interrupted (%s) - will retry next pass", aborted)
                plan.stopped = True
                return False
            attempts = int(state.get(v["id"], 0)) if str(state.get(v["id"], "0")).isdigit() else 0
            attempts += 1
            state[v["id"]] = "gaveup" if attempts >= MAX_ATTEMPTS else attempts
            plan.dirty = True
            _do_persist(state, persist, dry_run)
            errors.append(f"download of VOD {v['id']} failed (attempt {attempts})")
            if attempts >= MAX_ATTEMPTS:
                log.warning("    giving up on %s after %d attempts", v["id"], attempts)
            return True

    if not ia_upload(item_id, target, cfg):
        log.error("    upload failed; keeping file for next pass")
        errors.append(f"upload of VOD {v['id']} failed")
        plan.stopped = True
        return False

    if meta_cache is not None:
        meta_cache.pop(item_id, None)

    if write_ledger:
        append_discovery_ledger(cfg, {
            "event": "upload_accepted",
            "channel": plan.key,
            "vodId": str(v["id"]),
            "stamp": stamp,
            "publishedAt": published_iso,
            "iaItem": item_id,
            "videoFile": target.name,
            "ts": utc_iso(),
        })

    try:
        expected_size = target.stat().st_size
    except OSError:
        expected_size = None

    confirm_min = cfg.get("confirmTimeoutMin", 1)
    # A successful upload means archive.org has the bytes; publishing them into
    # the item is a queued task on their side that can lag for hours. Confirm
    # briefly, persist state BEFORE deleting locally, then free the disk.
    if _call_ia_confirms(item_id, target.name, timeout_min=confirm_min,
                         expected_size=expected_size, stop_event=stop_event):
        log.info("    archive.org published %s", target.name)
        state[v["id"]] = "archived"
        plan.confirmed += 1
        if write_ledger:
            append_discovery_ledger(cfg, {
                "event": "published",
                "channel": plan.key,
                "vodId": str(v["id"]),
                "stamp": stamp,
                "publishedAt": published_iso,
                "iaItem": item_id,
                "videoFile": target.name,
                "ts": utc_iso(),
            })
    else:
        log.info("    accepted by archive.org, still queued for publishing")
        state[v["id"]] = "uploaded:" + utc_iso()

    plan.dirty = True
    plan.uploaded += 1
    # Persist durable state BEFORE deleting local copy so a crash never causes re-download
    _do_persist(state, persist, dry_run)

    if ch.get("deleteAfterUpload", True):
        remove_local(target)
        log.info("    deleted local copy (%.1f GB free)", free_gb(work))

    return True


def sync_channel(key, ch, cfg, state, dry_run=False, errors=None,
                 persist=None, meta_cache=None, stop_event=None):
    """
    One channel's pass. Returns >0 uploads, -1 state changed only, 0 nothing.
    Failures are logged AND appended to `errors` so main can set the exit code.
    """
    errors = errors if errors is not None else []
    cache = meta_cache if meta_cache is not None else {}
    plan = _prepare_channel(
        key, ch, cfg, state, dry_run=dry_run, errors=errors,
        meta_cache=cache, persist=persist, stop_event=stop_event,
    )
    if plan is None:
        return 0

    while plan.pending and not plan.stopped:
        v = plan.pending.popleft()
        if not _process_one_vod(
            plan, v, cfg, state, dry_run=dry_run, meta_cache=cache,
            persist=persist, stop_event=stop_event,
        ):
            break

    if plan.uploaded and plan.confirmed and not dry_run:
        fire_hook(ch.get("vercelDeployHook"), f"{plan.confirmed} new VOD(s)")
    return plan.uploaded if plan.uploaded else (-1 if plan.dirty else 0)


_ORIG_SYNC_CHANNEL = sync_channel


# --------------------------------------------------------------------------
def summarize_errors(errors):
    """List of error strings -> one short string for the status file, or None."""
    if not errors:
        return None
    text = "; ".join(errors[:3])
    return text + (f" (+{len(errors) - 3} more)" if len(errors) > 3 else "")


def _acquire_process_lock(cfg):
    """Acquire exclusive non-blocking process lock. Returns open file handle, or None if busy."""
    if fcntl is None:
        return True
    state_dir = Path(cfg.get("stateDir", "/opt/vodsync/state"))
    lock_path = Path(cfg.get("vodsyncLockFile", state_dir / "vodsync.lock"))
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = open(lock_path, "a+")
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return fh
    except BlockingIOError:
        fh.close()
        return None
    except OSError as exc:
        fh.close()
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return None
        raise


def _release_process_lock(handle):
    if handle is None or handle is True:
        return
    try:
        if fcntl is not None:
            fcntl.flock(handle, fcntl.LOCK_UN)
    except OSError:
        pass
    try:
        handle.close()
    except OSError:
        pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="run a single pass (systemd uses this)")
    ap.add_argument("--dry-run", action="store_true", help="show what would happen, change nothing")
    ap.add_argument("--channel", help="only this channel key")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")

    cfg = load_config()
    channels = cfg.get("channels") or {}
    if args.channel and args.channel not in channels:
        log.error("unknown channel: %s", args.channel)
        return 2

    lock_handle = None
    if not args.dry_run:
        lock_handle = _acquire_process_lock(cfg)
        if lock_handle is None:
            log.info("another vodsync pass is already running - exiting")
            return 0

    stop_event = threading.Event()
    prev_sigterm = None
    prev_sigint = None

    def _on_signal(signum, _frame):
        log.warning("received signal %s - stopping cleanly", signum)
        stop_event.set()

    try:
        prev_sigterm = signal.signal(signal.SIGTERM, _on_signal)
        prev_sigint = signal.signal(signal.SIGINT, _on_signal)
    except (ValueError, OSError, AttributeError):
        prev_sigterm = None
        prev_sigint = None

    results = {}        # channel key -> status for vodsync.json
    wrote_running = False
    finalized = False

    # The last real pass's result is carried forward while deferred or still
    # running: a channel that was failing must not look fixed just because
    # she went live, nor stay red for the hours a catch-up pass takes.
    prev = {}
    try:
        raw_prev = json.loads(
            (Path(cfg.get("stateDir", "/opt/vodsync/state")) / "vodsync.json").read_text(encoding="utf-8")
        )
        if isinstance(raw_prev, dict):
            prev = raw_prev
    except (OSError, ValueError):
        prev = {}
    prev_channels = prev.get("channels") if isinstance(prev.get("channels"), dict) else {}
    carried = {
        "finishedAt": prev.get("finishedAt"),
        "ok": bool(prev.get("ok", True)),
        "channels": dict(prev_channels),
    }

    try:
        state = load_state()
        changed = False

        if recording_in_progress(cfg):
            # A live capture owns the disk. Downloading a 10 GB VOD alongside a
            # 20 GB recording would starve the one thing that can't be re-fetched.
            # Reported in --dry-run too: "nothing would happen" is the honest answer.
            # Deferring is the design working, not a failure: exit 0.
            log.info("live recording in progress - deferring this pass")
            if not args.dry_run:
                write_state(cfg, "vodsync.json", {**carried, "finishedAt": utc_iso(),
                                                  "deferred": True, "running": False})
                finalized = True
            return 0

        if not args.dry_run:
            write_state(cfg, "vodsync.json", {**carried, "deferred": False, "running": True,
                                              "startedAt": utc_iso()})
            wrote_running = True

        active = [
            (key, ch) for key, ch in channels.items()
            if (not args.channel or key == args.channel) and ch.get("syncFromTwitch")
        ]
        persist = (lambda s: save_state(s)) if not args.dry_run else None

        if sync_channel is not _ORIG_SYNC_CHANNEL:
            # Preserve direct sync_channel monkeypatching in tests.
            for key, ch in active:
                if stop_event.is_set() or recording_in_progress(cfg):
                    break
                errors = []
                uploaded = 0
                try:
                    result = sync_channel(key, ch, cfg, state, args.dry_run, errors)
                    changed = changed or (result != 0)
                    uploaded = max(result, 0) if isinstance(result, int) else 0
                except Exception as exc:
                    log.exception("  %s failed: %s", key, exc)
                    errors.append(f"unexpected error: {exc}")
                results[key] = {
                    "ok": not errors,
                    "error": summarize_errors(errors),
                    "newVods": uploaded,
                }
        else:
            meta_cache = {}
            plans = []
            errors_by_key = {}
            last_logged_channel = None

            # Phase 1: fast reconcile + publish checks + deploy hooks across all channels
            for key, ch in active:
                if stop_event.is_set():
                    log.info("shutdown requested - stopping before %s", key)
                    break
                if recording_in_progress(cfg):
                    log.info("live recording started - stopping before %s", key)
                    break
                ch_errors = []
                errors_by_key[key] = ch_errors
                try:
                    plan = _prepare_channel(
                        key, ch, cfg, state, dry_run=args.dry_run, errors=ch_errors,
                        meta_cache=meta_cache, persist=persist, stop_event=stop_event,
                    )
                    if plan is not None:
                        plans.append(plan)
                        last_logged_channel = key
                        changed = changed or plan.dirty
                except Exception as exc:
                    log.exception("  %s failed: %s", key, exc)
                    ch_errors.append(f"unexpected error: {exc}")

            # Phase 2: round-robin 1 VOD per channel per round so one busy
            # channel cannot starve all other channels.
            while True:
                if stop_event.is_set() or recording_in_progress(cfg):
                    break
                progressed = False
                for plan in plans:
                    if plan.stopped or not plan.pending:
                        continue
                    if stop_event.is_set() or recording_in_progress(cfg):
                        break
                    progressed = True
                    v = plan.pending.popleft()
                    if last_logged_channel != plan.key:
                        log.info("=== %s ===%s", plan.key, "  (authenticated)" if plan.token else "")
                        last_logged_channel = plan.key
                    try:
                        _process_one_vod(
                            plan, v, cfg, state, dry_run=args.dry_run, meta_cache=meta_cache,
                            persist=persist, stop_event=stop_event,
                        )
                        changed = changed or plan.dirty
                    except Exception as exc:
                        log.exception("  %s failed: %s", plan.key, exc)
                        plan.errors.append(f"unexpected error: {exc}")
                        plan.stopped = True
                if not progressed:
                    break

            for plan in plans:
                if plan.uploaded and plan.confirmed and not args.dry_run:
                    fire_hook(plan.ch.get("vercelDeployHook"), f"{plan.confirmed} new VOD(s)")

            plan_by_key = {p.key: p for p in plans}
            for key, _ch in active:
                if key not in errors_by_key:
                    continue
                ch_errors = errors_by_key[key]
                plan = plan_by_key.get(key)
                results[key] = {
                    "ok": not ch_errors,
                    "error": summarize_errors(ch_errors),
                    "newVods": plan.uploaded if plan is not None else 0,
                }

        if changed and not args.dry_run:
            save_state(state)

        failed = sum(1 for r in results.values() if not r["ok"])
        interrupted = stop_event.is_set() or recording_in_progress(cfg)
        if args.channel or interrupted:
            final_channels = dict(carried["channels"])
            final_channels.update(results)
            overall_ok = all(
                bool(r.get("ok", True)) for r in final_channels.values() if isinstance(r, dict)
            )
        else:
            final_channels = results
            overall_ok = not failed

        if failed:
            log.error("pass complete - %d channel(s) had errors", failed)
        else:
            log.info("pass complete")
        if not args.dry_run:
            write_state(cfg, "vodsync.json", {
                "finishedAt": utc_iso(),
                "ok": overall_ok,
                "deferred": False,
                "running": False,
                "channels": final_channels,
            })
            finalized = True
        return 1 if failed else 0
    finally:
        if wrote_running and not finalized and not args.dry_run:
            merged = dict(carried["channels"])
            merged.update(results)
            write_state(cfg, "vodsync.json", {
                "finishedAt": utc_iso(),
                "ok": False,
                "deferred": False,
                "running": False,
                "channels": merged,
            })
        if prev_sigterm is not None:
            try:
                signal.signal(signal.SIGTERM, prev_sigterm)
            except (ValueError, OSError):
                pass
        if prev_sigint is not None:
            try:
                signal.signal(signal.SIGINT, prev_sigint)
            except (ValueError, OSError):
                pass
        _release_process_lock(lock_handle)


if __name__ == "__main__":
    sys.exit(main())
