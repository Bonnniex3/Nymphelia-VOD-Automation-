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

Long-lived daemon (vodrec.service), not a timer job: it has to idle for days
and then run for seven hours straight.

    vodrec.py --channel nyaphelia
    vodrec.py --channel nyaphelia --dry-run   # resolve title/name, record nothing
    vodrec.py --channel nyaphelia --once      # one stream then exit (testing)
"""

import argparse
import fcntl
import logging
import queue
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import vodsync  # noqa: E402  - same directory; shared config and helpers

log = logging.getLogger("vodrec")

GB = vodsync.GB
CHECK_SECONDS = 30              # how often to sample the growing file
MIN_KEEP_BYTES = 8 * 1024 ** 2  # smaller than this is a false start, not a stream
HEARTBEAT_SECONDS = 1800        # prove we're alive in the journal while idle
MAX_QUIET_FAILURES = 5          # consecutive live-check failures before ERROR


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
    user = (data.get("data") or {}).get("user")
    if user is None:
        raise RuntimeError(f"twitch returned no user for {login}")
    stream = user.get("stream")
    title = ((user.get("broadcastSettings") or {}).get("title") or "").strip()
    return bool(stream), (title or "untitled stream")


# --------------------------------------------------------------------------
# naming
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


def pick_name(work, item_id, channel, title, stamp):
    """
    "[MM-DD-YY] channel - title.mp4", with "(2)", "(3)" ... on collision.

    Matches the item's existing convention ("[12-19-25](2) nymphelia - ...")
    and the site's parser. Collisions are routine, not exceptional: a
    disconnect ends one recording and the next part starts immediately, and a
    second stream the same day looks identical.

    Checks archive.org too, since a finished part is uploaded and deleted -
    the local directory alone would happily reuse a name already in the item.
    """
    taken = {p.name.lower() for p in work.glob("*.mp4")}
    remote = vodsync.ia_files(item_id)
    if remote is None:
        # A duplicate name is survivable (archive.org keeps both); missing the
        # stream is not. Carry on with local knowledge only.
        log.warning("  archive.org unreadable - naming from local files only")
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

    def __init__(self, path):
        self.path = Path(path)
        self._fd = None
        self._n = 0
        self._mu = threading.Lock()

    def acquire(self):
        with self._mu:
            if self._fd is None:
                fd = open(self.path, "w")
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    fd.close()
                    return False
                self._fd = fd
            self._n += 1
            return True

    def release(self):
        with self._mu:
            self._n = max(0, self._n - 1)
            if self._n == 0 and self._fd is not None:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
                self._fd.close()
                self._fd = None


# --------------------------------------------------------------------------
# recording
# --------------------------------------------------------------------------
class Recorder:
    def __init__(self, cfg, ch, token=None):
        self.cfg, self.ch, self.token = cfg, ch, token
        self.stop_requested = False

    def _argv(self, url, tmp, first_attempt):
        sl = [self.cfg["streamlinkExe"]]
        if self.token:
            auth = Path(self.cfg.get("streamlinkAuthFile", "/opt/vodsync/.streamlink-auth"))
            auth.write_text(f"twitch-api-header=Authorization=OAuth {self.token}\n")
            auth.chmod(0o600)
            sl += ["--config", str(auth)]
        if first_attempt and self.ch.get("liveRestart", True):
            # Twitch reports live before the playlist is reliably servable, and
            # we poll on a 60s cycle - so up to a minute of the open is already
            # gone by the time we connect. This pulls it back from the DVR
            # buffer. Only on the first attempt: on a stall restart it would
            # re-fetch content we already have.
            sl += ["--hls-live-restart"]
        sl += ["--retry-streams", "5", "--retry-max", "12",
               "--stream-timeout", "60", "--stream-segment-attempts", "5",
               "--stdout", url, self.cfg.get("quality", "best")]
        ff = [self.cfg["ffmpegExe"], "-hide_banner", "-loglevel", "error", "-y",
              "-i", "pipe:0", "-c", "copy", "-map", "0:v?", "-map", "0:a?",
              "-bsf:a", "aac_adtstoasc",
              "-movflags", "+frag_keyframe+empty_moov+default_base_moof",
              "-f", "mp4", str(tmp)]
        return sl, ff

    def _drain(self, p1, p2, hard):
        """
        Stop streamlink first. That closes ffmpeg's stdin, ffmpeg sees EOF and
        writes its trailer normally - killing ffmpeg directly is what truncates
        the tail. A stalled streamlink may be unkillable by SIGTERM, hence the
        escalation.
        """
        if p1.poll() is None:
            p1.kill() if hard else p1.terminate()
        try:
            p2.wait(timeout=120)
        except subprocess.TimeoutExpired:
            log.warning("    ffmpeg didn't exit in 120s - killing it "
                        "(fragmented mp4, so the file stays playable)")
            p2.kill()
        if p1.poll() is None:
            p1.kill()
        for p in (p1, p2):
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                pass

    def run(self, login, tmp, first_attempt=True, dry_run=False):
        """Record until the stream ends. -> (reason, bytes); reason in
        ended | stalled | disk | stopped."""
        url = f"https://www.twitch.tv/{login}"
        sl, ff = self._argv(url, tmp, first_attempt)
        if dry_run:
            log.info("    [dry-run] %s", " ".join(sl))
            log.info("    [dry-run] %s", " ".join(ff))
            return "ended", 0

        work = tmp.parent
        reserve = float(self.cfg.get("reserveGB", 2))
        stall_s = float(self.ch.get("stallMinutes", 10)) * 60

        p1 = subprocess.Popen(sl, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        p2 = subprocess.Popen(ff, stdin=p1.stdout, stderr=subprocess.DEVNULL)
        p1.stdout.close()   # so streamlink gets SIGPIPE if ffmpeg dies

        started = time.time()
        last_size, last_growth = 0, time.time()
        reason = "ended"

        while p2.poll() is None:
            time.sleep(CHECK_SECONDS)
            size = tmp.stat().st_size if tmp.exists() else 0

            if size > last_size:
                last_size, last_growth = size, time.time()
            elif time.time() - last_growth > stall_s:
                # The failure that motivated the whole port: streamlink alive
                # at 0% CPU writing nothing for hours. A healthy stream adds
                # ~54 MB/min, so no growth for 10 min can't be a slow stream.
                log.error("    STALLED - nothing written for %.0f min, restarting capture",
                          stall_s / 60)
                reason = "stalled"
                break

            if vodsync.free_gb(work) < reserve:
                log.warning("    disk down to %.1f GB - closing this part cleanly",
                            vodsync.free_gb(work))
                reason = "disk"
                break

            if self.stop_requested:
                log.info("    stop requested - closing cleanly")
                reason = "stopped"
                break

        if reason == "ended":
            p2.wait()
            p1.wait()
        else:
            self._drain(p1, p2, hard=(reason == "stalled"))

        size = tmp.stat().st_size if tmp.exists() else 0
        log.info("    capture ended (%s): %.2f GB in %.1f min",
                 reason, size / GB, (time.time() - started) / 60)
        return reason, size


# --------------------------------------------------------------------------
# publishing (background, so a reconnect isn't missed while uploading)
# --------------------------------------------------------------------------
def publish(path, ch, cfg):
    item_id = ch["defaultItemId"]
    if not vodsync.ia_upload(item_id, path, cfg):
        log.error("  upload failed - keeping %s for the next attempt", path.name)
        return False

    if vodsync.ia_confirms(item_id, path.name, timeout_min=10):
        log.info("  archive.org published %s", path.name)
        vodsync.fire_hook(ch.get("vercelDeployHook"), "live recording")
    else:
        # Publishing is a queued task on their side and can lag for hours.
        # Free the disk now - the next stream needs it more than we need the
        # confirmation - and let a later sync pass fire the rebuild.
        log.info("  accepted by archive.org, still queued for publishing")

    if ch.get("deleteAfterUpload", True):
        path.unlink(missing_ok=True)
        log.info("  deleted local copy (%.1f GB free)", vodsync.free_gb(path.parent))
    return True


def uploader(q, ch, cfg, lock):
    """
    Uploads off the main loop. A 20 GB upload takes ~30 min; doing it inline
    would leave the daemon blind to Twitch for that whole window - exactly the
    window in which she reconnects and part (2) should start.
    """
    while True:
        path = q.get()
        if path is None:
            return
        try:
            publish(path, ch, cfg)
        except Exception:
            log.exception("  publishing %s failed", path.name)
        finally:
            lock.release()      # paired with the acquire that enqueued it
            q.task_done()


# --------------------------------------------------------------------------
# main loop
# --------------------------------------------------------------------------
def recover(work, q, lock):
    """
    Hand anything a previous run left behind to the uploader.

    Deliberately unlike vodsync's reconcile_workdir, which DELETES partials:
    there a partial is re-downloadable, here it is the only copy that will
    ever exist. So a *.part.mp4 is promoted and uploaded, not discarded.
    """
    for part in sorted(work.glob("*.part.mp4")):
        if part.stat().st_size < MIN_KEEP_BYTES:
            log.info("  discarding tiny leftover %s", part.name[:60])
            part.unlink(missing_ok=True)
            continue
        final = part.parent / (part.name[:-len(".part.mp4")] + ".mp4")
        part.rename(final)
        log.info("  recovered interrupted recording: %s (%.2f GB)",
                 final.name[:60], final.stat().st_size / GB)

    for leftover in sorted(work.glob("*.mp4")):
        log.info("  queueing leftover for upload: %s", leftover.name[:60])
        if lock.acquire():
            q.put(leftover)


def watch(ch, cfg, dry_run=False, once=False):
    login = ch["channel"].lower()
    token = cfg.get("twitchAuthToken") if ch.get("needsAuth") else None
    work = Path(ch["workDir"])
    work.mkdir(parents=True, exist_ok=True)
    poll_s = int(ch.get("pollSeconds", 60))
    lock = WorkLock(cfg.get("lockFile", "/opt/vodsync/.recording.lock"))

    log.info("watching %s (poll %ds, tz %s) -> archive.org/%s", login, poll_s,
             cfg.get("timezone", "America/Mexico_City"), ch["defaultItemId"])

    rec = Recorder(cfg, ch, token)

    def on_term(_sig, _frm):
        log.info("SIGTERM - will close the current capture cleanly")
        rec.stop_requested = True
    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    q = queue.Queue()
    up = threading.Thread(target=uploader, args=(q, ch, cfg, lock), daemon=True)
    up.start()
    if not dry_run:
        recover(work, q, lock)

    failures = 0
    last_beat = 0.0

    while True:
        try:
            live, title = live_info(login, token)
            failures = 0
        except Exception as exc:
            failures += 1
            msg = "live check failed (%s) [%d in a row]"
            if failures >= MAX_QUIET_FAILURES:
                # Loud, because "quietly assumes offline forever" is precisely
                # how this system has failed before.
                log.error(msg + " - NOT recording; twitch or the network is broken",
                          exc, failures)
            else:
                log.warning(msg, exc, failures)
            time.sleep(poll_s)
            continue

        if not live:
            if rec.stop_requested:
                break
            if time.time() - last_beat > HEARTBEAT_SECONDS:
                log.info("idle - %s offline, %.1f GB free", login, vodsync.free_gb(work))
                last_beat = time.time()
            time.sleep(poll_s)
            continue

        log.info("=== %s IS LIVE: %s ===", login, title[:70])
        stamp = stamp_now(cfg)
        first = True
        reason = "ended"

        # Keep capturing while she stays live: a stall or a full disk closes
        # one part and the next begins immediately.
        while True:
            target = pick_name(work, ch["defaultItemId"], ch["channel"], title, stamp)
            tmp = part_suffix(target, ".part.mp4")
            log.info("  recording -> %s", target.name)

            if dry_run:
                rec.run(login, tmp, first, dry_run=True)
                return

            if not lock.acquire():
                log.error("  another vodrec holds the disk lock - not recording")
                break
            try:
                reason, size = rec.run(login, tmp, first)
            finally:
                lock.release()
            first = False

            if size < MIN_KEEP_BYTES:
                log.warning("  only %.1f MB captured - discarding", size / 1048576)
                tmp.unlink(missing_ok=True)
            else:
                tmp.rename(target)
                if lock.acquire():          # released by the uploader thread
                    q.put(target)

            if rec.stop_requested or reason == "stopped":
                break
            if reason == "ended":
                break                        # stream over (or a long dropout)
            try:                             # stalled / disk: still live?
                if not live_info(login, token)[0]:
                    break
            except Exception:
                break
            log.info("  still live - continuing as the next part")

        if rec.stop_requested or once:
            break
        time.sleep(poll_s)

    log.info("waiting for %d pending upload(s)", q.unfinished_tasks)
    q.join()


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

    watch(ch, cfg, args.dry_run, args.once)
    return 0


if __name__ == "__main__":
    sys.exit(main())
