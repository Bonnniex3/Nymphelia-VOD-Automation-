#!/usr/bin/env python3
"""Offline tests for claim_vod archive matching (one-to-one, title, date, duration, state)."""
import importlib.util
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("vodsync_archive_matching", ROOT / "vodsync.py")
vs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(vs)

TZ = ZoneInfo("America/Mexico_City")
CH = "smizzles"


def vod(vid, title, day, seconds):
    # noon UTC -> same local calendar date in America/Mexico_City
    return {"id": str(vid), "title": title,
            "published": datetime(2026, 10, day, 18, 0, tzinfo=timezone.utc),
            "seconds": float(seconds)}


def claim(vods, title, day, seconds, **kw):
    return vs.claim_vod(vods, f"{CH} - {title}", date(2026, 10, day), seconds, CH, tz=TZ, **kw)


class ArchiveMatchingTests(unittest.TestCase):
    def test_day1_archived_not_stolen_by_unarchived_day2(self):
        d1 = vod(1, "Marathon Day 1", 1, 36290)
        d2 = vod(2, "Marathon Day 2", 3, 28140)
        state = {"1": "archived"}
        # Day 1 file keeps matching Day 1 even though it is already archived
        self.assertEqual(claim([d1, d2], "Marathon Day 1", 1, 36290, state=state), "1")
        self.assertEqual(claim([d2, d1], "Marathon Day 1", 1, 36290, state=state), "1")
        # Day 2 file matches Day 2 (date/duration), not archived Day 1
        self.assertEqual(claim([d1, d2], "Marathon Day 2", 3, 28140, state=state), "2")
        # Duration alone decides when both VODs are the same date
        d1b = vod(1, "Marathon Day 1", 1, 36290)
        d2b = vod(2, "Marathon Day 2", 1, 28140)
        self.assertEqual(claim([d1b, d2b], "Marathon Day 1", 1, 36290, state=state), "1")

    def test_same_day_duplicate_title_prefers_duration_fit(self):
        short = vod(1, "cozy whispers", 5, 3600)
        long_ = vod(2, "cozy whispers", 5, 7200)
        self.assertEqual(claim([short, long_], "cozy whispers", 5, 7190), "2")
        self.assertEqual(claim([short, long_], "cozy whispers", 5, 3590), "1")
        # fit beats archived-state tie-breaker
        self.assertEqual(claim([short, long_], "cozy whispers", 5, 7190, state={"2": "archived"}), "2")

    def test_same_title_different_day_prefers_closest_date(self):
        a = vod(1, "cozy whispers", 4, 3600)
        b = vod(2, "cozy whispers", 5, 3600)
        self.assertEqual(claim([a, b], "cozy whispers", 4, 3600, state={"1": "archived"}), "1")
        self.assertEqual(claim([a, b], "cozy whispers", 5, 3600, state={"2": "archived"}), "2")

    def test_exact_title_beats_similar_title_and_date(self):
        exact = vod(1, "Cozy Whispers", 3, 3600)
        similar = vod(2, "Cozy Whispers!!", 4, 3600)
        self.assertEqual(claim([similar, exact], "cozy  whispers", 4, 3600), "1")
        # similarity beats date when no exact match exists
        full = vod(3, "cozy whispers night", 3, 3600)
        partial = vod(4, "cozy whispers night extra bits", 4, 3600)
        self.assertEqual(claim([partial, full], "cozy whispers night", 4, 3600), "3")

    def test_claimed_ids_stay_one_to_one(self):
        a = vod(1, "cozy whispers", 4, 3600)
        b = vod(2, "cozy whispers", 5, 3600)
        # best fit (a) already claimed this scan -> next candidate, never a second time
        self.assertEqual(claim([a, b], "cozy whispers", 4, 3600, claimed_ids={"1": ("item", "x")}), "2")
        # all candidates claimed: still returns the best fit; the scan loop skips ids already in `claimed`
        self.assertEqual(claim([a, b], "cozy whispers", 4, 3600, claimed_ids={"1": 1, "2": 2}), "1")
        # archived-but-unclaimed wins over a claimed id
        self.assertEqual(claim([a, b], "cozy whispers", 4, 3600,
                               claimed_ids={"1": 1}, state={"2": "archived"}), "2")

    def test_ties_prefer_unarchived(self):
        a = vod(1, "cozy whispers", 5, 3600)
        b = vod(2, "cozy whispers", 5, 3600)
        self.assertEqual(claim([a, b], "cozy whispers", 5, 3600, state={"1": "archived"}), "2")
        self.assertEqual(claim([a, b], "cozy whispers", 5, 3600, state={"2": "archived"}), "1")
        # both archived: stable first
        self.assertEqual(claim([a, b], "cozy whispers", 5, 3600, state={"1": "archived", "2": "archived"}), "1")


if __name__ == "__main__":
    unittest.main()
