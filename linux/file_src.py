#!/usr/bin/env python3
"""Stream a local file to stdout; md5, progress and a container walk go to side files.

Companion of stream_src.py for a source that is already on this machine (the PC-downloaded
2026-11-27 file, staged onto the server). Same side files, same walker, so both paths feed
ffmpeg with identical integrity evidence:
  md5_out   md5 of every byte streamed
  prog_out  "<pos> <total> <epoch>" while running, "<pos> <total> DONE" at the end
  walk_out  JSON summary from the fragment walker

usage: file_src.py PATH TOTAL md5_out prog_out walk_out
Exit codes: 0 ok, 2 consumer closed the pipe, 4 size mismatch, 5 short read.
"""
import sys, os, time, json, hashlib

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fragwalk import FragWalker

path, total, md5_out, prog_out, walk_out = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5]
if os.path.getsize(path) != total:
    sys.stderr.write(f"size mismatch: {os.path.getsize(path)} != {total}\n")
    sys.exit(4)
h = hashlib.md5()
w = FragWalker()
pos = 0
last = 0
out = sys.stdout.buffer
with open(path, "rb") as f:
    while pos < total:
        b = f.read(min(1 << 20, total - pos))
        if not b:
            break
        h.update(b)
        w.feed(b)
        try:
            out.write(b)
        except BrokenPipeError:
            sys.stderr.write("consumer closed pipe\n")
            sys.exit(2)
        pos += len(b)
        if time.time() - last > 15:
            open(prog_out, "w").write(f"{pos} {total} {time.time():.0f}\n")
            last = time.time()
if pos < total:
    sys.stderr.write(f"short read at {pos}\n")
    sys.exit(5)
try:
    out.flush()
except BrokenPipeError:
    sys.exit(2)
json.dump(w.summary(total), open(walk_out, "w"), indent=1)
open(md5_out, "w").write(h.hexdigest() + "\n")
open(prog_out, "w").write(f"{pos} {total} DONE\n")
