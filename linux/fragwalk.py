#!/usr/bin/env python3
"""Streaming walker for a fragmented MP4 (ftyp, moov, then moof/mdat pairs).

Feeds on raw bytes in order. Independent of ffmpeg: it reads the container's own
tfdt (base decode time) and trun sample durations to learn where every track ends,
and checks that top-level boxes tile the file exactly. Used by the Nov 30 repair.
"""
import struct


class FragWalker:
    MAX_BUFFERED = 64 << 20  # moov/moof are tiny; refuse anything absurd

    def __init__(self):
        self.pos = 0              # absolute offset of next unread byte
        self.hdr = b""            # partial box header
        self.box = None           # (type, start, size, bytearray, need) while buffering a moov/moof
        self.skip = 0             # bytes of an mdat/other box still to skip
        self.skip_info = None
        self.top = {}             # type -> count
        self.tracks = {}          # track_id -> dict
        self.trex_dur = {}        # track_id -> default sample duration
        self.frags = 0
        self.errors = []
        self.last_box = None      # (type, start, size)

    # ---- helpers
    @staticmethod
    def _children(buf, start, end):
        p = start
        while p + 8 <= end:
            size, typ = struct.unpack(">I4s", buf[p:p + 8])
            hdr = 8
            if size == 1:
                size = struct.unpack(">Q", buf[p + 8:p + 16])[0]
                hdr = 16
            elif size == 0:
                size = end - p
            if size < hdr or p + size > end:
                raise ValueError(f"bad child box {typ!r} size {size} at {p}")
            yield typ.decode("latin1"), p + hdr, p + size
            p += size

    def _track(self, tid):
        return self.tracks.setdefault(tid, {
            "id": tid, "handler": None, "timescale": None, "first_tfdt": None,
            "next_expected": None, "last_end": 0, "samples": 0, "frags": 0,
            "discontinuities": 0, "gap_ticks": 0, "overlap_ticks": 0,
        })

    # ---- box parsers
    def _parse_moov(self, buf, s, e):
        for t, cs, ce in self._children(buf, s, e):
            if t == "trak":
                tid = None
                ts = None
                handler = None
                for t2, s2, e2 in self._children(buf, cs, ce):
                    if t2 == "tkhd":
                        ver = buf[s2]
                        off = s2 + 4 + (16 if ver == 1 else 8)
                        tid = struct.unpack(">I", buf[off:off + 4])[0]
                    elif t2 == "mdia":
                        for t3, s3, e3 in self._children(buf, s2, e2):
                            if t3 == "mdhd":
                                ver = buf[s3]
                                off = s3 + 4 + (16 if ver == 1 else 8)
                                ts = struct.unpack(">I", buf[off:off + 4])[0]
                            elif t3 == "hdlr":
                                handler = buf[s3 + 8:s3 + 12].decode("latin1")
                if tid is not None:
                    tr = self._track(tid)
                    tr["timescale"], tr["handler"] = ts, handler
            elif t == "mvex":
                for t2, s2, e2 in self._children(buf, cs, ce):
                    if t2 == "trex":
                        tid, _, dur = struct.unpack(">III", buf[s2 + 4:s2 + 16])
                        self.trex_dur[tid] = dur

    def _parse_moof(self, buf, s, e):
        self.frags += 1
        for t, cs, ce in self._children(buf, s, e):
            if t != "traf":
                continue
            tid = None
            dflt = None
            tfdt = None
            durs = None
            for t2, s2, e2 in self._children(buf, cs, ce):
                if t2 == "tfhd":
                    flags = struct.unpack(">I", buf[s2:s2 + 4])[0] & 0xFFFFFF
                    tid = struct.unpack(">I", buf[s2 + 4:s2 + 8])[0]
                    p = s2 + 8
                    if flags & 0x1:
                        p += 8
                    if flags & 0x2:
                        p += 4
                    if flags & 0x8:
                        dflt = struct.unpack(">I", buf[p:p + 4])[0]
                elif t2 == "tfdt":
                    ver = buf[s2]
                    tfdt = struct.unpack(">Q", buf[s2 + 4:s2 + 12])[0] if ver == 1 else struct.unpack(">I", buf[s2 + 4:s2 + 8])[0]
                elif t2 == "trun":
                    flags = struct.unpack(">I", buf[s2:s2 + 4])[0] & 0xFFFFFF
                    cnt = struct.unpack(">I", buf[s2 + 4:s2 + 8])[0]
                    p = s2 + 8
                    if flags & 0x1:
                        p += 4
                    if flags & 0x4:
                        p += 4
                    per = sum(4 for b in (0x100, 0x200, 0x400, 0x800) if flags & b)
                    total = 0
                    for i in range(cnt):
                        q = p + i * per
                        if flags & 0x100:
                            total += struct.unpack(">I", buf[q:q + 4])[0]
                        else:
                            total += dflt if dflt is not None else self.trex_dur.get(tid, 0)
                    durs = (durs or 0) + total
                    self._track(tid)["samples"] += cnt
            if tid is None or tfdt is None or durs is None:
                self.errors.append(f"traf missing tfhd/tfdt/trun in fragment {self.frags}")
                continue
            tr = self._track(tid)
            tr["frags"] += 1
            if tr["first_tfdt"] is None:
                tr["first_tfdt"] = tfdt
            exp = tr["next_expected"]
            if exp is not None and tfdt != exp:
                tr["discontinuities"] += 1
                if tfdt > exp:
                    tr["gap_ticks"] += tfdt - exp
                else:
                    tr["overlap_ticks"] += exp - tfdt
            tr["next_expected"] = tfdt + durs
            tr["last_end"] = tfdt + durs

    # ---- streaming interface
    def feed(self, data):
        i, n = 0, len(data)
        while i < n:
            if self.skip:
                take = min(self.skip, n - i)
                self.skip -= take
                self.pos += take
                i += take
                continue
            if self.box:
                typ, start, size, buf, need = self.box
                take = min(need, n - i)
                buf += data[i:i + take]
                need -= take
                self.pos += take
                i += take
                if need:
                    self.box = (typ, start, size, buf, need)
                    continue
                self.box = None
                try:
                    hdrlen = 16 if size > 0xFFFFFFFF else 8
                    if typ == "moov":
                        self._parse_moov(bytes(buf), hdrlen, len(buf))
                    else:
                        self._parse_moof(bytes(buf), hdrlen, len(buf))
                except Exception as ex:  # keep streaming; report at the end
                    self.errors.append(f"{typ} at {start}: {ex}")
                continue
            # need a header
            # a 64-bit size (size field == 1) makes the header 16 bytes; keep reading
            # towards 16 even when the 8-byte part and the rest arrive in different chunks
            long_hdr = len(self.hdr) >= 8 and struct.unpack(">I", self.hdr[:4])[0] == 1
            want = (16 if long_hdr else 8) - len(self.hdr)
            take = min(want, n - i)
            self.hdr += data[i:i + take]
            i += take
            self.pos += take
            if len(self.hdr) < 8:
                continue
            size, typ = struct.unpack(">I4s", self.hdr[:8])
            typ = typ.decode("latin1")
            start = self.pos - len(self.hdr)
            if size == 1:
                # 64-bit size: read 8 more header bytes
                need16 = 16 - len(self.hdr)
                take = min(need16, n - i)
                self.hdr += data[i:i + take]
                i += take
                self.pos += take
                if len(self.hdr) < 16:
                    continue
                size = struct.unpack(">Q", self.hdr[8:16])[0]
                hdrlen = 16
            else:
                hdrlen = 8
            hdr = self.hdr
            self.hdr = b""
            if size < hdrlen:
                self.errors.append(f"bad top-level box {typ} size {size} at {start}")
                self.skip = 0
                continue
            self.top[typ] = self.top.get(typ, 0) + 1
            self.last_box = (typ, start, size)
            if typ in ("moov", "moof"):
                if size > self.MAX_BUFFERED:
                    self.errors.append(f"{typ} too large {size} at {start}")
                    self.skip = size - hdrlen
                else:
                    self.box = (typ, start, size, bytearray(hdr[:hdrlen]), size - hdrlen)
            else:
                self.skip = size - hdrlen

    def summary(self, total):
        tracks = {}
        for tid, t in self.tracks.items():
            ts = t["timescale"] or 1
            first = (t["first_tfdt"] or 0) / ts
            last = t["last_end"] / ts
            tracks[str(tid)] = {
                "handler": t["handler"], "timescale": t["timescale"], "fragments": t["frags"],
                "samples": t["samples"], "first_start_s": round(first, 3), "last_end_s": round(last, 3),
                "duration_s": round(last - first, 3), "discontinuities": t["discontinuities"],
                "gap_s": round(t["gap_ticks"] / ts, 3), "overlap_s": round(t["overlap_ticks"] / ts, 3),
            }
        complete = (self.pos == total and not self.skip and not self.box and not self.hdr)
        return {
            "bytes_walked": self.pos, "expected_total": total, "tiles_exactly": complete,
            "pending": {"skip": self.skip, "boxbuf": bool(self.box), "hdr": len(self.hdr)},
            "top_level_boxes": self.top, "fragments": self.frags, "last_box": self.last_box,
            "tracks": tracks, "errors": self.errors[:20],
        }
