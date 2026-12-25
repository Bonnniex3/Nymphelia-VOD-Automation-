#!/usr/bin/env python3
"""Stream an HTTP file to stdout with range-resume on errors.

Same approach as /home/ubuntu/vod-repair/stream_src.py (unmodified original), plus an
independent container walk (fragwalk.py) of the very same bytes. Side files:
  md5_out   md5 of every byte streamed
  prog_out  "<pos> <total> <epoch>" while running, "<pos> <total> DONE" at the end
  walk_out  JSON summary from the fragment walker

usage: stream_src.py URL TOTAL md5_out prog_out walk_out [max_bytes_for_test]
"""
import sys, os, time, json, hashlib, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fragwalk import FragWalker

url, total, md5_out, prog_out, walk_out = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
limit = int(sys.argv[6]) if len(sys.argv) > 6 else total
h = hashlib.md5()
w = FragWalker()
pos = 0
last = 0
fails = 0
out = sys.stdout.buffer
while pos < limit:
    try:
        req = urllib.request.Request(url, headers={"Range": f"bytes={pos}-", "User-Agent": "vod-repair/1"})
        with urllib.request.urlopen(req, timeout=60) as r:
            if r.status != 206 and pos:
                raise IOError(f"no range support: {r.status}")
            while pos < limit:
                b = r.read(1 << 20)
                if not b:
                    break
                if pos + len(b) > limit:
                    b = b[:limit - pos]
                h.update(b)
                w.feed(b)
                out.write(b)
                pos += len(b)
                fails = 0
                if time.time() - last > 15:
                    open(prog_out, "w").write(f"{pos} {total} {time.time():.0f}\n")
                    last = time.time()
        if pos < limit:
            raise IOError("short read")
    except BrokenPipeError:
        sys.stderr.write("consumer closed pipe\n")
        sys.exit(2)
    except Exception as e:
        fails += 1
        sys.stderr.write(f"retry at {pos}: {e}\n")
        sys.stderr.flush()
        if fails > 200:
            sys.exit(3)
        time.sleep(min(60, 3 * fails))
try:
    out.flush()
except BrokenPipeError:
    sys.exit(2)
json.dump(w.summary(total if limit == total else pos), open(walk_out, "w"), indent=1)
open(md5_out, "w").write(h.hexdigest() + "\n")
open(prog_out, "w").write(f"{pos} {total} DONE\n")
