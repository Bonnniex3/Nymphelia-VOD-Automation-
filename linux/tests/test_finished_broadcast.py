#!/usr/bin/env python3
"""Offline tests: a finished newest VOD must not be skipped just because a NEW broadcast is live."""
import sys
import unittest
from datetime import timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import vodsync  # noqa: E402

VID = "111"
STREAM_AT = "2026-01-02T12:00:00Z"


def reply(stream=None, video=None, user=True):
    return {"data": {"user": {"stream": stream} if user else None, "video": video}}


def video(**kw):
    v = {"id": VID, "status": "RECORDED", "createdAt": "2026-01-02T08:00:00Z", "lengthSeconds": 3600}
    v.update(kw)
    return v


STREAM = {"id": "s1", "createdAt": STREAM_AT}


def live(resp, latest=VID):
    with mock.patch.object(vodsync, "gql", return_value=resp) as g:
        out = vodsync.is_live("chan", None, latest)
    return out, g


class IsLiveLatestId(unittest.TestCase):
    def test_two_arg_unchanged(self):
        out, g = live(reply(stream={"id": "s1"}), latest=None)
        self.assertTrue(out)
        self.assertNotIn("video(", g.call_args[0][0])
        self.assertFalse(live(reply(stream=None), latest=None)[0])

    def test_combined_query_and_variables(self):
        _, g = live(reply(stream=STREAM, video=video()))
        q, variables = g.call_args[0][0], g.call_args[0][1]
        self.assertEqual(q, "query($l:String!,$id:ID!){user(login:$l){stream{id createdAt}} "
                            "video(id:$id){id status createdAt lengthSeconds}}")
        self.assertEqual(variables, {"l": "chan", "id": VID})

    def test_offline_not_protected(self):
        self.assertFalse(live(reply(stream=None, video=video(status="RECORDING")))[0])

    def test_live_finished_earlier_broadcast_exempt(self):
        # 08:00 + 1h + 30min = 09:30 <= 12:00
        self.assertFalse(live(reply(STREAM, video()))[0])

    def test_boundary_exactly_min_age_exempt_and_just_inside_protected(self):
        # video ends 09:00; boundary is end + MIN_AGE_MINUTES
        edge = (vodsync.datetime(2026, 1, 2, 9, 0, tzinfo=vodsync.timezone.utc)
                + timedelta(minutes=vodsync.MIN_AGE_MINUTES))
        at = lambda t: {"id": "s", "createdAt": t.isoformat()}  # noqa: E731
        self.assertFalse(live(reply(at(edge), video()))[0])
        self.assertTrue(live(reply(at(edge - timedelta(seconds=1)), video()))[0])

    def test_live_protects_latest_when_unverified(self):
        cases = {
            "recording": video(status="RECORDING"),
            "upload": video(status="UPLOADING"),
            "wrong id": video(id="999"),
            "missing video": None,
            "zero length": video(lengthSeconds=0),
            "negative length": video(lengthSeconds=-5),
            "no length": video(lengthSeconds=None),
            "string length": video(lengthSeconds="3600"),
            "bool length": video(lengthSeconds=True),
            "naive video ts": video(createdAt="2026-01-02T08:00:00"),
            "bad video ts": video(createdAt="garbage"),
            "overlaps stream": video(createdAt="2026-01-02T11:30:00Z"),
            "after stream": video(createdAt="2026-01-02T13:00:00Z"),
        }
        for name, v in cases.items():
            with self.subTest(name):
                self.assertTrue(live(reply(STREAM, v))[0])

    def test_live_protects_when_stream_ts_naive_or_missing(self):
        self.assertTrue(live(reply({"id": "s", "createdAt": "2026-01-02T12:00:00"}, video()))[0])
        self.assertTrue(live(reply({"id": "s"}, video()))[0])

    def test_fail_closed_on_errors(self):
        for resp in ({"errors": [{"message": "x"}]}, reply(user=False), "nope", None):
            with self.subTest(resp=resp):
                self.assertTrue(live(resp)[0])
        with mock.patch.object(vodsync, "gql", side_effect=RuntimeError("boom")):
            self.assertTrue(vodsync.is_live("chan", None, VID))


if __name__ == "__main__":
    unittest.main()
