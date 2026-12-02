"""AI 0원 경량 heartbeat(research/health/heartbeat.py) 격리 테스트.

표준 라이브러리 unittest 로만 쓴다(환경에 pytest 가 없다).
실행: python3 -m unittest research.tests.test_health_heartbeat -v
  · 네트워크 0, AI 0. 실제 워크스페이스는 읽기만 하고, 쓰기는 임시 폴더에서만.
"""

from __future__ import annotations

import json
import re
import shutil
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("/workspace")
sys.path.insert(0, str(WS / "research" / "health"))
import heartbeat as H  # noqa: E402

KST = timezone(timedelta(hours=9))


class _TmpCase(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="hb_test_"))
        self._saved = {}

    def tearDown(self):
        for name, val in self._saved.items():
            setattr(H, name, val)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def patch(self, name, value):
        if name not in self._saved:
            self._saved[name] = getattr(H, name)
        setattr(H, name, value)


class TestSchema(_TmpCase):
    def test_required_fields_present(self):
        rec = H.collect(mode="manual")
        for key in ("schema", "at", "at_epoch", "run_id", "mode", "ai_calls",
                    "collections", "actions", "research", "telegram", "check_logs", "errors"):
            self.assertIn(key, rec)
        self.assertEqual(rec["mode"], "MANUAL")
        self.assertEqual(rec["ai_calls"], 0)
        self.assertRegex(rec["run_id"], r"^hb-\d{8}T\d{6}-[0-9a-f]{6}$")
        self.assertEqual(set(rec["collections"]),
                         {"UP_1m", "KR_1m", "US_1m", "UP_micro_5m", "UP_HF_orderbook"})
        for st in rec["collections"].values():
            self.assertIn("status", st)

    def test_mode_auto(self):
        self.assertEqual(H.collect(mode="auto")["mode"], "AUTO")


class TestWrite(_TmpCase):
    def test_run_id_unique_and_append(self):
        rec1 = H.collect(mode="auto")
        rec2 = H.collect(mode="auto")
        self.assertNotEqual(rec1["run_id"], rec2["run_id"])
        H.write(rec1, self.tmp)
        H.write(rec2, self.tmp)
        lines = (self.tmp / "heartbeat.jsonl").read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 2)
        self.assertEqual(json.loads(lines[-1])["run_id"], rec2["run_id"])
        latest = json.loads((self.tmp / "latest.json").read_text(encoding="utf-8"))
        self.assertEqual(latest["run_id"], rec2["run_id"])

    def test_state_dir_contains_only_expected_files(self):
        H.write(H.collect(mode="auto"), self.tmp)
        self.assertEqual(sorted(p.name for p in self.tmp.iterdir()),
                         ["heartbeat.jsonl", "latest.json"])

    def test_prune_function_keeps_tail(self):
        p = self.tmp / "heartbeat.jsonl"
        p.write_text("\n".join('{"n": %d}' % i for i in range(50)) + "\n", encoding="utf-8")
        H._prune(p, 10)  # 4MB 미만이면 아무것도 하지 않는다
        self.assertEqual(len(p.read_text(encoding="utf-8").splitlines()), 50)


class TestIsolation(_TmpCase):
    def test_missing_workspace_is_tolerated(self):
        empty = self.tmp / "fakews"
        empty.mkdir()
        self.patch("ACTIONS", empty / "scheduled-actions")
        self.patch("UP_STATE", empty / "up")
        self.patch("KR_STATE", empty / "kr")
        self.patch("US_STATE", empty / "us")
        self.patch("HF_STATE", empty / "hf")
        self.patch("P108_STATE", empty / "p108")
        self.patch("REC_STATE", empty / "rec")
        self.patch("MARKET_DBS", ())
        self.patch("HEARTBEAT_LOGS", ())
        self.patch("DELIVERY_FILES", ())
        self.patch("SHADOW_FILES", ())
        rec = H.collect(mode="auto")
        self.assertEqual(rec["collections"], {})
        self.assertEqual(rec["actions"]["total"], 0)
        self.assertIsNone(rec["telegram"]["last_message_id"])
        self.assertIsInstance(rec["errors"], list)

    def test_main_always_exits_zero(self):
        orig = H.collect

        def boom(*a, **k):
            raise RuntimeError("forced")

        H.collect = boom
        try:
            rc = H.main(["--state-dir", str(self.tmp), "--mode", "manual"])
        finally:
            H.collect = orig
        self.assertEqual(rc, 0)
        latest = json.loads((self.tmp / "latest.json").read_text(encoding="utf-8"))
        self.assertTrue(any(e.startswith("collect:RuntimeError") for e in latest["errors"]))

    def test_writes_nothing_outside_state_dir(self):
        samples = [
            H.UP_STATE / "upbit_1m.db",
            H.KR_STATE / "kr_1m.db",
            H.US_STATE / "us_1m.db",
            H.HF_STATE / "upbit_ob_hf.db",
            H.P108_STATE / "p108_status.json",
            H.REC_STATE / "rec_daily_status.json",
        ]
        before = {p: (p.stat().st_size, p.stat().st_mtime_ns) for p in samples if p.exists()}
        H.write(H.collect(mode="manual"), self.tmp)
        after = {p: (p.stat().st_size, p.stat().st_mtime_ns) for p in samples if p.exists()}
        self.assertEqual(before, after)

    def test_no_network_or_ai_imports(self):
        src = (WS / "research" / "health" / "heartbeat.py").read_text(encoding="utf-8")
        for bad in ("import socket", "import urllib", "import requests",
                    "import http.client", "import openai", "import anthropic"):
            self.assertNotIn(bad, src)

    def test_runtime_budget(self):
        t0 = time.monotonic()
        H.collect(mode="auto")
        elapsed = time.monotonic() - t0
        self.assertLess(elapsed, 3.0, "heartbeat collect 이 3초를 넘었다: %.2fs" % elapsed)


class TestLogClassification(_TmpCase):
    def setUp(self):
        super().setUp()
        self.acts = self.tmp / "scheduled-actions"
        (self.acts / "X" / "state").mkdir(parents=True)
        self.patch("ACTIONS", self.acts)
        self.now = datetime(2026, 12, 2, 23, 0, 0, tzinfo=KST)

    def _write(self, text):
        (self.acts / "X" / "state" / "check_heartbeat.log").write_text(text, encoding="utf-8")

    def test_fail_line_is_flagged(self):
        self._write("2026-12-02 22:57:00 KST\tquiet\t51s\tfail \n")
        got = H.heartbeat_log_state("X", self.now)
        self.assertEqual(got["status"], "flagged")
        self.assertEqual(got["age_s"], 180)

    def test_rc2_is_flagged(self):
        self._write("2026-12-02 22:57:00 KST\trc=2\t37s\tstate\n")
        self.assertEqual(H.heartbeat_log_state("X", self.now)["status"], "flagged")

    def test_json_fail_streak_is_not_flagged(self):
        self._write('2026-12-02 22:57:00 KST\tquiet\t51s\tok {"fail_streak": 0}\n')
        self.assertEqual(H.heartbeat_log_state("X", self.now)["status"], "quiet")

    def test_old_line_is_silent(self):
        self._write("2026-12-02 18:00:00 KST\tquiet\t51s\tok\n")
        self.assertEqual(H.heartbeat_log_state("X", self.now)["status"], "silent")

    def test_json_line_parsed(self):
        self._write('{"at": "2026-12-02 22:58:00", "outcome": "quiet", "runner_rc": 0}\n')
        got = H.heartbeat_log_state("X", self.now)
        self.assertEqual(got["status"], "quiet")
        self.assertEqual(got["age_s"], 120)

    def test_json_line_with_bad_rc_flagged(self):
        self._write('{"at": "2026-12-02 22:58:00", "outcome": "quiet", "runner_rc": 2}\n')
        self.assertEqual(H.heartbeat_log_state("X", self.now)["status"], "flagged")

    def test_missing_log(self):
        self.assertEqual(H.heartbeat_log_state("NOPE", self.now)["status"], "no_log")


class TestSession(unittest.TestCase):
    def test_windows(self):
        wed_noon = datetime(2026, 12, 2, 12, 0, tzinfo=KST)
        wed_night = datetime(2026, 12, 2, 23, 50, tzinfo=KST)
        sun = datetime(2026, 12, 6, 12, 0, tzinfo=KST)
        self.assertTrue(H.session_open("UP_1m", sun))
        self.assertTrue(H.session_open("KR_1m", wed_noon))
        self.assertFalse(H.session_open("KR_1m", sun))
        self.assertTrue(H.session_open("US_1m", wed_night))
        self.assertFalse(H.session_open("US_1m", wed_noon))


class TestParse(_TmpCase):
    def test_epoch_and_iso(self):
        ep, txt = H._parse_ts(1796221800, "epoch")
        self.assertEqual(ep, 1796221800)
        self.assertTrue(txt.startswith("2026-12-02T23:30:00"))
        ep2, _ = H._parse_ts("2026-12-02T14:30:00", "utc_iso")
        self.assertEqual(ep2, 1796221800)  # 같은 순간(UTC 14:30 = KST 23:30)
        self.assertEqual(H._parse_ts(None, "epoch"), (None, None))


if __name__ == "__main__":
    unittest.main(verbosity=2)
