#!/usr/bin/env python3
"""
vodsync.py - Linux port of the VOD sync pipeline (nymphelia / kukuroneko).

One serial pass, one VOD at a time:

    twitch VOD list  ->  what's missing  ->  download+remux (piped)  ->
    ia upload  ->  verify on archive.org  ->  delete local  ->  deploy hook

Serial by design: the box has ~27 GB of disk and 1 vCPU, so only one VOD is
ever on disk. streamlink is piped straight into ffmpeg, so we never store the
.ts and the .mp4 at the same time (halves peak disk vs. the Windows version).

Run a pass:      vodsync.py --once
See the plan:    vodsync.py --once --dry-run
One channel:     vodsync.py --once --channel nymphelia

Invoked by systemd (vodsync.timer). Exit code is non-zero only on config /
setup errors - a failed VOD is logged and retried next pass.
"""

import argparse
import fcntl
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
CONFIG_PATH = HERE / "config.json"
STATE_PATH = HERE / "synced-vods.json"

TWITCH_GQL = "https://gql.twitch.tv/gql"
TWITCH_CLIENT_ID = "kimne78kx3ncx6brgo4mv6wki5h1ko"  # public web client id
MIN_AGE_MINUTES = 30       # don't touch a VOD younger than this
MAX_ATTEMPTS = 5           # give up on a VOD after this many failures
GB = 1024 ** 3

log = logging.getLogger("vodsync")


# --------------------------------------------------------------------------
# config / state
# --------------------------------------------------------------------------
def load_config():
    with open(CONFIG_PATH, encoding="utf-8") as fh:
        return json.load(fh)


def load_state():
    if not STATE_PATH.exists():
        return {}
    try:
        with open(STATE_PATH, encoding="utf-8") as fh:
            return json.load(fh)
    except (json.JSONDecodeError, OSError):
        log.warning("state file unreadable; starting fresh")
        return {}


def save_state(state):
    tmp = STATE_PATH.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=2, sort_keys=True)
    tmp.replace(STATE_PATH)


# --------------------------------------------------------------------------
# http helpers
# --------------------------------------------------------------------------
def http_json(url, data=None, headers=None, timeout=60, tries=3):
    body = json.dumps(data).encode() if data is not None else None
    hdrs = {"Content-Type": "application/json", "User-Agent": "vodsync"}
    hdrs.update(headers or {})
    last = None
    for attempt in range(1, tries + 1):
        try:
            req = urllib.request.Request(url, data=body, headers=hdrs)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode())
        except (urllib.error.URLError, OSError, json.JSONDecodeError) as exc:
            last = exc
            if attempt < tries:
                time.sleep(3 * attempt)
    raise last


def gql(query, variables, token=None):
    # A token is only needed for channels whose VODs are subscriber-only -
    # unauthenticated requests don't list them at all.
    headers = {"Client-ID": TWITCH_CLIENT_ID}
    if token:
        headers["Authorization"] = f"OAuth {token}"
    return http_json(TWITCH_GQL, {"query": query, "variables": variables}, headers, timeout=30)


def twitch_vods(login, token=None, tries=4):
    """
    The channel's saved broadcasts, oldest first.

    Twitch fails this query intermittently (~1 call in 4) in a way that is easy
    to misread: it answers 200 with `data.user` populated but an EMPTY videos
    list, and reports the failure only in a sibling `errors` array
    ({"message": "service error", "path": ["user","videos"]}). Taken at face
    value that looks like "this channel has no VODs", so the pass reports
    itself up to date and silently archives nothing. Retry, and if it never
    succeeds raise rather than pretending the channel is empty.
    """
    q = ("query($login:String!){user(login:$login){videos"
         "(first:100,type:ARCHIVE,sort:TIME){edges{node{id title publishedAt lengthSeconds}}}}}")
    last = None
    for attempt in range(1, tries + 1):
        data = gql(q, {"login": login}, token)
        errors = data.get("errors")
        user = (data.get("data") or {}).get("user")
        if user is not None and not errors:
            out = []
            for edge in ((user.get("videos") or {}).get("edges") or []):
                n = edge["node"]
                out.append({
                    "id": str(n["id"]),
                    "title": n["title"] or "",
                    "published": datetime.fromisoformat(n["publishedAt"].replace("Z", "+00:00")),
                    "seconds": float(n.get("lengthSeconds") or 0),
                })
            out.sort(key=lambda v: v["published"])
            return out
        last = errors or "no user object"
        if attempt < tries:
            time.sleep(4 * attempt)
    raise RuntimeError(f"twitch videos query failed after {tries} attempts: {last}")


def is_live(login, token=None):
    try:
        data = gql("query($l:String!){user(login:$l){stream{id}}}", {"l": login}, token)
        return bool(((data.get("data") or {}).get("user") or {}).get("stream"))
    except Exception:
        return False


def ia_files(item_id):
    """
    Original video files in an IA item -> [(name, seconds|None)].
    Returns None (not []) when metadata can't be read, so callers can tell
    "empty item" from "archive.org unreachable" and refuse to re-download.
    """
    try:
        meta = http_json(f"https://archive.org/metadata/{item_id}", timeout=60, tries=3)
    except Exception as exc:
        log.warning("archive.org metadata failed for %s: %s", item_id, exc)
        return None
    out = []
    for f in meta.get("files") or []:
        if f.get("source") != "original":
            continue
        if not re.search(r"\.(mp4|mkv|webm|ts)$", f.get("name", ""), re.I):
            continue
        out.append((f["name"], parse_seconds(f.get("length"))))
    return out


def ia_file_sizes(item_id):
    """{filename: size} for an item's originals, or None if unreadable."""
    try:
        meta = http_json(f"https://archive.org/metadata/{item_id}", timeout=60, tries=3)
    except Exception as exc:
        log.warning("archive.org metadata failed for %s: %s", item_id, exc)
        return None
    return {f["name"]: int(f.get("size") or 0)
            for f in (meta.get("files") or []) if f.get("source") == "original"}


def parse_seconds(value):
    if not value:
        return None
    value = str(value)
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


# "[M-D-YY] channel - title.mp4" - what this pipeline writes.
FILENAME_RE = re.compile(r"^\[(\d{1,2})-(\d{1,2})-(\d{2,4})\]\s*(.*?)(?:\.(?:mp4|mkv|webm|ts))?$", re.I)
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


def claim_vod(vods, title, file_date, seconds, channel):
    """Which twitch VOD does this archived file correspond to? id or None."""
    best = None
    for v in vods:
        score = title_score(v["title"], title, channel)
        if score < 0.5:
            continue
        days = abs((v["published"].astimezone().date() - file_date).days)
        if days > 2:
            continue
        cost = abs((seconds or 0) - v["seconds"]) if seconds and v["seconds"] else 0
        key = (-score, days, cost)
        if best is None or key < best[0]:
            best = (key, v["id"])
    return best[1] if best else None


# --------------------------------------------------------------------------
# the pipeline for one VOD
# --------------------------------------------------------------------------
def safe_filename(name):
    """Strip characters that break shells / IA, keep it readable."""
    name = re.sub(r'[\\/:*?"<>|]', "", name)
    name = re.sub(r"\s+", " ", name).strip()
    return name[:180]


def estimate_gb(seconds):
    """Rough size estimate: observed ~3.2 GB per hour for these 1080p streams."""
    return (seconds / 3600.0) * 3.2 if seconds else 12.0


def free_gb(path):
    return shutil.disk_usage(path).free / GB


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
    path = Path(cfg.get("lockFile", "/opt/vodsync/.recording.lock"))
    if not path.exists():
        return False
    try:
        with open(path, "a") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(fh, fcntl.LOCK_UN)
        return False
    except OSError:
        return True
    except Exception:
        return False


def download_and_remux(vod, out_path, cfg, token=None, dry_run=False):
    """
    streamlink -> stdout -> ffmpeg -> faststart mp4.

    Piping means the .ts never hits disk, so peak usage is just the finished
    mp4 (the Windows version needed room for both at once).
    """
    url = f"https://www.twitch.tv/videos/{vod['id']}"
    tmp = out_path.with_suffix(".part.mp4")
    tmp.unlink(missing_ok=True)

    # No --twitch-disable-ads: streamlink 8.5 has already disabled it ("will be
    # removed in the future"), and once removed it becomes a hard error that
    # would break every download here.
    sl = [cfg["streamlinkExe"]]
    if token:
        # Handed over in a 0600 config file rather than on the command line:
        # argv is world-readable via `ps`, and this token authenticates the
        # whole Twitch account, not just the one channel.
        auth_conf = Path(cfg.get("streamlinkAuthFile", "/opt/vodsync/.streamlink-auth"))
        auth_conf.write_text(f"twitch-api-header=Authorization=OAuth {token}\n")
        auth_conf.chmod(0o600)
        sl += ["--config", str(auth_conf)]
    sl += ["--stdout", url, cfg.get("quality", "best")]
    # Video + audio only. Twitch's HLS carries a timed_id3 metadata track that
    # MP4 cannot hold ("could not find tag for codec timed_id3"); the trailing
    # ? makes each mapping optional so a stream-less VOD doesn't abort.
    ff = [cfg["ffmpegExe"], "-hide_banner", "-loglevel", "error", "-y",
          "-i", "pipe:0", "-c", "copy", "-map", "0:v?", "-map", "0:a?",
          "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart", "-f", "mp4", str(tmp)]

    if dry_run:
        log.info("    [dry-run] %s | %s", " ".join(sl), " ".join(ff))
        return False

    log.info("    downloading + remuxing -> %s", out_path.name)
    started = time.time()
    p1 = subprocess.Popen(sl, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    p2 = subprocess.Popen(ff, stdin=p1.stdout, stderr=subprocess.PIPE)
    p1.stdout.close()  # let p1 get SIGPIPE if p2 dies
    _, err = p2.communicate()
    p1.wait()

    if p1.returncode != 0 or p2.returncode != 0 or not tmp.exists() or tmp.stat().st_size == 0:
        log.error("    download/remux failed (streamlink=%s ffmpeg=%s): %s",
                  p1.returncode, p2.returncode, (err or b"").decode()[:300])
        tmp.unlink(missing_ok=True)
        return False

    tmp.rename(out_path)
    mins = (time.time() - started) / 60
    log.info("    done: %.2f GB in %.1f min", out_path.stat().st_size / GB, mins)
    return True


def ia_upload(item_id, path, cfg):
    log.info("    uploading to archive.org/%s", item_id)
    proc = subprocess.run([cfg["iaExe"], "upload", item_id, str(path), "--retries=10"],
                          capture_output=True, text=True)
    if proc.returncode != 0:
        tail = (proc.stderr or proc.stdout or "").strip().splitlines()[-4:]
        for line in tail:
            log.error("    ia: %s", line.strip())
        return False
    return True


def ia_confirms(item_id, filename, timeout_min=45):
    """Poll until archive.org lists the file (so deleting locally is safe)."""
    deadline = time.time() + timeout_min * 60
    while time.time() < deadline:
        files = ia_files(item_id)
        if files is not None and any(n == filename for n, _ in files):
            return True
        time.sleep(30)
    return False


def fire_hook(url, reason):
    if not url:
        return
    try:
        http_json(url, data={}, timeout=30, tries=2)
        log.info("  deploy hook fired (%s)", reason)
    except Exception as exc:
        log.warning("  deploy hook failed: %s", exc)


def reconcile_workdir(ch, cfg):
    """
    Clear files an earlier pass left behind: uploaded but not yet listed by
    archive.org (its indexing can lag well past our confirmation window), or
    interrupted mid-flight.

    Without this, ONE unconfirmed file wedges the channel permanently - it
    holds disk, the next VOD then fails its free-space check, and every later
    pass stops in exactly the same place.
    """
    work = Path(ch["workDir"])

    for part in work.glob("*.part.mp4"):      # interrupted download, never usable
        log.info("  discarding partial download %s", part.name[:50])
        part.unlink(missing_ok=True)

    leftovers = sorted(work.glob("*.mp4"))
    if not leftovers:
        return
    item_id = ch["defaultItemId"]
    remote = ia_file_sizes(item_id)
    if remote is None:
        log.warning("  %d leftover file(s) but archive.org unreadable - leaving them", len(leftovers))
        return

    for path in leftovers:
        local = path.stat().st_size
        size = remote.get(path.name)
        if size == local:
            path.unlink(missing_ok=True)
            log.info("  leftover already on archive.org, deleted locally: %s", path.name[:50])
            continue
        why = "never uploaded" if size is None else f"size mismatch (local {local}, remote {size})"
        log.info("  leftover %s - re-uploading %s", why, path.name[:50])
        if ia_upload(item_id, path, cfg) and ia_confirms(item_id, path.name, timeout_min=20):
            path.unlink(missing_ok=True)
            log.info("  re-upload confirmed, deleted locally")
        else:
            log.warning("  re-upload not confirmed; will retry next pass")


# --------------------------------------------------------------------------
# one channel
# --------------------------------------------------------------------------
def sync_channel(key, ch, cfg, state, dry_run=False):
    login = ch["channel"].lower()
    # Only channels that opt in use the account token, so the existing public
    # channels keep making plain unauthenticated requests.
    token = cfg.get("twitchAuthToken") if ch.get("needsAuth") else None
    if ch.get("needsAuth") and not token:
        log.error("  %s needs auth but no twitchAuthToken is set - skipping", key)
        return 0
    log.info("=== %s ===%s", key, "  (authenticated)" if token else "")

    work = Path(ch["workDir"])
    work.mkdir(parents=True, exist_ok=True)
    reconcile_workdir(ch, cfg)

    try:
        vods = twitch_vods(login, token)
    except Exception as exc:
        log.error("  twitch VOD list failed: %s", exc)
        return 0
    if not vods:
        log.info("  no saved VODs on twitch")
        return 0

    # Skip the in-progress broadcast, and anything too fresh to have finalised.
    now = datetime.now(timezone.utc)
    live = is_live(login, token)
    newest = vods[-1]
    newest_hot = live and (now - newest["published"]) < timedelta(hours=24)
    eligible = []
    for v in vods:
        if newest_hot and v["id"] == newest["id"]:
            log.info("  skipping %s - channel is live (in-progress broadcast)", v["id"])
            continue
        if (now - v["published"]) < timedelta(minutes=MIN_AGE_MINUTES):
            continue
        eligible.append(v)

    # What's already archived? (permanent -> remembered in state)
    item_ids = list(dict.fromkeys(list(ch.get("collections", {}).values()) + [ch["defaultItemId"]]))
    claimed, meta_failed = set(), False
    for item in item_ids:
        files = ia_files(item)
        if files is None:
            meta_failed = True
            continue
        for name, seconds in files:
            parsed = parse_filename(name)
            if not parsed:
                continue
            vid = claim_vod(eligible, parsed[1], parsed[0], seconds, login)
            if vid:
                claimed.add(vid)

    dirty = False
    published = 0      # uploads archive.org has published since the last pass
    missing = []
    for v in eligible:
        status = str(state.get(v["id"], ""))
        if status in ("archived", "gaveup"):
            continue
        if v["id"] in claimed:
            if status != "archived":
                if status.startswith("uploaded:"):
                    # It went live on archive.org only now, so the site build
                    # fired at upload time could not have included it. This is
                    # the point at which a rebuild actually picks it up.
                    published += 1
                    log.info("  %s is now published on archive.org", v["id"])
                state[v["id"]] = "archived"
                dirty = True
            continue
        if status.startswith("uploaded:"):
            hours = (datetime.now(timezone.utc)
                     - datetime.fromisoformat(status.split(":", 1)[1])).total_seconds() / 3600
            if hours < 48:
                log.info("  %s uploaded %.1fh ago, archive.org still publishing it", v["id"], hours)
                continue
            log.warning("  %s uploaded %.0fh ago and never appeared - fetching again", v["id"], hours)
        missing.append(v)

    if published:
        fire_hook(ch.get("vercelDeployHook"), f"{published} newly published")

    if not missing:
        log.info("  up to date (%d eligible VODs checked)", len(eligible))
        return 0 if not dirty else -1

    if meta_failed:
        # Can't confirm what's archived -> every VOD looks missing. Never
        # download in that state; we'd upload duplicates.
        log.warning("  archive.org unreadable this pass - skipping downloads to avoid duplicates")
        return -1 if dirty else 0

    cap = int(ch.get("syncMaxPerPass", 3))
    batch = missing[:cap]
    log.info("  %d missing; taking %d this pass (oldest first)", len(missing), len(batch))

    uploaded = 0
    for v in batch:
        if recording_in_progress(cfg):
            # She went live mid-pass. A pass can run for hours, so re-check
            # between VODs rather than squatting on the disk until it ends.
            log.info("  live recording started - stopping this pass")
            break
        stamp = local_stamp(cfg, v["published"])
        name = safe_filename(f"[{stamp}] {ch['channel']} - {v['title']}") + ".mp4"
        target = work / name
        item_id = ch["defaultItemId"]
        # Estimate + error margin + a hard reserve that is never consumed, so a
        # big VOD can't fill the disk out from under the rest of the box.
        # The margin is small because the estimate tracks reality closely
        # (8.7 GB predicted vs 8.77 actual); an over-generous one made long
        # streams permanently unfetchable on a small disk.
        est = estimate_gb(v["seconds"])
        need = est * 1.10 + cfg.get("reserveGB", 2)

        log.info("  VOD %s  [%s] %s", v["id"], stamp, v["title"][:60])
        if free_gb(work) < need:
            total = shutil.disk_usage(work).total / GB
            if need > total * 0.9:
                # No amount of waiting frees enough - the disk is simply too
                # small for this VOD. Say so plainly instead of retrying
                # silently on every pass forever.
                log.error("    VOD needs ~%.1f GB but the disk is only %.0f GB - cannot fetch "
                          "this one without more space; skipping it", need, total)
                state[v["id"]] = "gaveup"
                dirty = True
                continue
            log.warning("    only %.1f GB free, need ~%.1f GB - stopping this pass",
                        free_gb(work), need)
            break

        if dry_run:
            log.info("    [dry-run] would download ~%.1f GB -> %s", estimate_gb(v["seconds"]), item_id)
            continue

        if not download_and_remux(v, target, cfg, token):
            attempts = int(state.get(v["id"], 0)) if str(state.get(v["id"], "0")).isdigit() else 0
            attempts += 1
            state[v["id"]] = "gaveup" if attempts >= MAX_ATTEMPTS else attempts
            dirty = True
            if attempts >= MAX_ATTEMPTS:
                log.warning("    giving up on %s after %d attempts", v["id"], attempts)
            continue

        if not ia_upload(item_id, target, cfg):
            log.error("    upload failed; keeping file for next pass")
            continue

        # A successful `ia upload` means archive.org has the bytes; publishing
        # them into the item is a queued task on their side that can lag for
        # hours. Confirm briefly, then free the disk either way - waiting for
        # publication before deleting lets one slow task wedge the channel.
        if ia_confirms(item_id, target.name, timeout_min=10):
            log.info("    archive.org published %s", target.name)
            state[v["id"]] = "archived"
        else:
            log.info("    accepted by archive.org, still queued for publishing")
            state[v["id"]] = "uploaded:" + datetime.now(timezone.utc).isoformat()
        if ch.get("deleteAfterUpload", True):
            target.unlink(missing_ok=True)
            log.info("    deleted local copy (%.1f GB free)", free_gb(work))

        dirty = True
        uploaded += 1

    if uploaded:
        # Fires only for VODs archive.org published within the 10-min window;
        # the rest get their rebuild from the `published` branch on a later
        # pass, once the file is actually visible to the site build.
        confirmed = sum(1 for v in batch if str(state.get(v["id"], "")) == "archived")
        if confirmed:
            fire_hook(ch.get("vercelDeployHook"), f"{confirmed} new VOD(s)")
    return uploaded if uploaded else (-1 if dirty else 0)


# --------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--once", action="store_true", help="run a single pass (systemd uses this)")
    ap.add_argument("--dry-run", action="store_true", help="show what would happen, change nothing")
    ap.add_argument("--channel", help="only this channel key")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")

    cfg = load_config()
    state = load_state()
    changed = False

    if recording_in_progress(cfg):
        # A live capture owns the disk. Downloading a 10 GB VOD alongside a
        # 20 GB recording would starve the one thing that can't be re-fetched.
        # Reported in --dry-run too: "nothing would happen" is the honest answer.
        log.info("live recording in progress - deferring this pass")
        return

    for key, ch in cfg["channels"].items():
        if args.channel and key != args.channel:
            continue
        if not ch.get("syncFromTwitch"):
            continue
        try:
            result = sync_channel(key, ch, cfg, state, args.dry_run)
            changed = changed or result != 0
        except Exception as exc:
            log.exception("  %s failed: %s", key, exc)

    if changed and not args.dry_run:
        save_state(state)
    log.info("pass complete")


if __name__ == "__main__":
    main()
