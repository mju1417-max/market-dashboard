"""research/fullauto/ 격리 테스트 — 표준 라이브러리 unittest (pytest 없음).

실행
  python3 -m unittest research.tests.test_fullauto -v
  python3 -m unittest research.tests.test_fullauto.TestRealAssets -v   # 실제 자산 1~2초

경계
  · 네트워크·AI 호출 0. gog·텔레그램·Drive 는 모두 가짜 runner 로 대체한다.
  · 쓰기는 임시 폴더에서만. 실 원장(GPT/PICKLE_OUTBOX)·운영 DB 는 읽지도 쓰지도 않는다.
    (예외: TestRealAssets 는 research/presurge_link.py selftest 와 이미 생성된 평가 JSON 만 읽는다.)
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

WS = Path("/workspace")
sys.path.insert(0, str(WS))
sys.path.insert(0, str(WS / "research"))

from research.fullauto import orchestrator as ORC  # noqa: E402
from research.fullauto import research_job as RJ  # noqa: E402
from research.fullauto.dag import STEPS, TaskStore  # noqa: E402
from research.fullauto.drive_store import DriveError, upload_verified  # noqa: E402
from research.fullauto.lease import Lease  # noqa: E402
from research.fullauto.ledger import (FileLedger, LedgerError, LedgerState, OutboxPoster,  # noqa: E402
                                      OutboxQueue, ingest, row_to_fact, select_new)
from research.fullauto.util import (age_s, append_jsonl, read_json, read_jsonl,  # noqa: E402
                                    sha256_bytes, sha256_file, short_id, write_json)

ROWS = [
    ["GPT-1", "2026-12-02 22:00:00 KST", "", "PROTOCOL", "NORMAL", "기준선", "", ""],
    ["GPT-2", "2026-12-02 23:00:00 KST", "GPT-1", "REQUEST", "HIGH", "요청 2", "", ""],
    ["GPT-3", "2026-12-02 23:10:00 KST", "GPT-2", "POLICY", "HIGH", "정책 3", "", ""],
]


class _Tmp(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="fa_test_"))
        self.sdir = self.tmp / "state"
        self.sdir.mkdir(parents=True)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def fixture(self, rows, name="fx.json"):
        p = self.tmp / name
        write_json(p, {"rows": [list(r) for r in rows]})
        return p


# ---------------------------------------------------------------- util
class TestUtil(_Tmp):
    def test_atomic_write_and_no_tmp_left(self):
        p = self.tmp / "a" / "b.json"
        write_json(p, {"x": 1})
        self.assertEqual(read_json(p), {"x": 1})
        self.assertFalse(list(p.parent.glob("*.tmp")))

    def test_corrupt_preserved(self):
        p = self.tmp / "bad.json"
        p.write_text("{not json", encoding="utf-8")
        self.assertIsNone(read_json(p, None))
        kept = list(self.tmp.glob("bad.json.corrupt-*"))
        self.assertEqual(len(kept), 1, "손상 파일은 덮어쓰지 않고 보존해야 한다")
        self.assertEqual(read_json(p, "default"), "default")

    def test_age_and_hash(self):
        self.assertIsNone(age_s(None))
        self.assertIsNone(age_s("nonsense"))
        self.assertGreaterEqual(age_s("2026-12-02T00:00:00+09:00"), 0)
        self.assertEqual(len(sha256_bytes(b"abc")), 64)
        p = self.tmp / "f.bin"
        p.write_bytes(b"abc")
        self.assertEqual(sha256_file(p), sha256_bytes(b"abc"))
        self.assertEqual(short_id("a", "b"), short_id("a", "b"))

    def test_jsonl_roundtrip(self):
        p = self.tmp / "log.jsonl"
        append_jsonl(p, {"i": 1})
        append_jsonl(p, {"i": 2})
        self.assertEqual([r["i"] for r in read_jsonl(p)], [1, 2])
        self.assertEqual([r["i"] for r in read_jsonl(p, tail=1)], [2])


# ---------------------------------------------------------------- lease
class TestLease(_Tmp):
    def _child(self):
        return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])

    def test_acquire_release(self):
        lk = Lease(self.sdir, owner="t", ttl_s=60)
        self.assertTrue(lk.acquire())
        self.assertTrue((self.sdir / "lock.json").exists())
        self.assertTrue(lk.status()["held"])
        lk.release()
        self.assertFalse((self.sdir / "lock.json").exists())
        events = [e["event"] for e in read_jsonl(self.sdir / "lock_history.jsonl")]
        self.assertIn("acquired", events)
        self.assertIn("released", events)

    def test_live_holder_blocks(self):
        ch = self._child()
        try:
            write_json(self.sdir / "lock.json", {
                "owner": "other", "pid": ch.pid, "host": os.uname().nodename,
                "started_at": "2026-12-03T00:00:00+09:00",
                "heartbeat_at": "2026-12-03T00:00:00+09:00",
                "heartbeat_epoch": int(time.time()), "ttl_s": 600})
            lk = Lease(self.sdir, owner="t", ttl_s=600)
            self.assertFalse(lk.acquire(), "살아 있는 임차인이 TTL 안이면 물러나야 한다")
            self.assertIn("held", [e["event"] for e in read_jsonl(self.sdir / "lock_history.jsonl")])
        finally:
            ch.kill()
            ch.wait(timeout=10)

    def test_dead_pid_reclaimed(self):
        ch = self._child()
        ch.kill()
        ch.wait(timeout=10)
        write_json(self.sdir / "lock.json", {
            "owner": "dead", "pid": ch.pid, "host": os.uname().nodename,
            "heartbeat_epoch": int(time.time()), "ttl_s": 600})
        lk = Lease(self.sdir, owner="t", ttl_s=600)
        self.assertTrue(lk.acquire(), "죽은 PID 의 lock 은 회수해야 한다")
        self.assertEqual(lk.reclaimed["reason"], "pid_dead")
        rec = [e for e in read_jsonl(self.sdir / "lock_history.jsonl") if e["event"] == "reclaimed"]
        self.assertEqual(len(rec), 1, "회수는 조용히 하지 않고 기록을 남긴다")

    def test_ttl_expired_reclaimed(self):
        ch = self._child()
        try:
            write_json(self.sdir / "lock.json", {
                "owner": "old", "pid": ch.pid, "host": os.uname().nodename,
                "heartbeat_epoch": int(time.time()) - 10_000, "ttl_s": 60})
            lk = Lease(self.sdir, owner="t", ttl_s=60)
            self.assertTrue(lk.acquire())
            self.assertEqual(lk.reclaimed["reason"], "ttl_expired")
        finally:
            ch.kill()
            ch.wait(timeout=10)


# ---------------------------------------------------------------- ledger
class TestLedger(_Tmp):
    def test_select_new_cursor_and_dupes(self):
        rows = ROWS + [["GPT-2", "2026-12-02 23:00:00 KST", "", "REQUEST", "HIGH", "중복", "", ""]]
        new, meta = select_new(rows, "GPT-1", set())
        self.assertEqual([r[0] for r in new], ["GPT-2", "GPT-3"])
        self.assertEqual(meta["new_n"], 2)
        new2, meta2 = select_new(rows, "GPT-1", {"GPT-3"})
        self.assertEqual([r[0] for r in new2], ["GPT-2"])
        # 커서 행이 사라져도 handled 로 복구
        new3, meta3 = select_new(rows, "GONE", {"GPT-1"})
        self.assertTrue(meta3.get("cursor_lost"))
        self.assertEqual([r[0] for r in new3], ["GPT-2", "GPT-3"])
        # 커서도 handled 도 없으면 아무 것도 처리하지 않는다(소급 금지)
        self.assertEqual(select_new(rows, None, set())[0], [])

    def test_row_to_fact(self):
        f = row_to_fact(ROWS[1])
        self.assertTrue(f["needs_turn"])
        self.assertTrue(f["ack"], "REQUEST 는 ACK 도 남기고 실행 회차도 연다")
        self.assertFalse(row_to_fact(["X", "", "", "ERROR_REPORT", "", "", "", ""])["ack"])
        self.assertFalse(row_to_fact(ROWS[2])["needs_turn"])

    def test_ingest_orders_pending_before_cursor(self):
        fx = self.fixture(ROWS[:2])
        st = LedgerState(self.sdir)
        st.save_cursor("GPT-1", 2)
        res = ingest(st, FileLedger(fx))
        self.assertEqual([f["message_id"] for f in res["new"]], ["GPT-2"])
        saved = st.load()
        self.assertEqual(saved["cursor_id"], "GPT-2")
        self.assertEqual([f["message_id"] for f in saved["pending"]], ["GPT-2"],
                         "커서 전진 전에 pending 이 남아 있어야 중간 사망 시 누락이 없다")

    def test_bootstrap_does_not_backfill(self):
        fx = self.fixture(ROWS)
        st = LedgerState(self.sdir)
        res = ingest(st, FileLedger(fx), bootstrap=True)
        self.assertTrue(res.get("bootstrapped"))
        self.assertEqual(res["new"], [])
        self.assertEqual(st.load()["cursor_id"], "GPT-3")
        # 다음 신규 행만 처리
        fx2 = self.fixture(ROWS + [["GPT-4", "2026-12-02 23:20:00 KST", "", "REQUEST", "HIGH",
                                    "신규", "", ""]], name="fx2.json")
        res2 = ingest(LedgerState(self.sdir), FileLedger(fx2))
        self.assertEqual([f["message_id"] for f in res2["new"]], ["GPT-4"])

    def test_pending_recovery_after_crash(self):
        """커서는 전진했는데 작업 생성 전에 죽은 상태를 다음 회차가 복구한다."""
        fx = self.fixture(ROWS[:2])
        st = LedgerState(self.sdir)
        st.save_cursor("GPT-1", 2)
        ingest(st, FileLedger(fx))          # pending=GPT-2, cursor=GPT-2
        self.assertFalse((self.sdir / "pending_ingest.json").exists() is False)
        res, facts = ORC._ingest_with_recovery(LedgerState(self.sdir), FileLedger(fx))
        self.assertEqual([f["message_id"] for f in facts], ["GPT-2"])
        self.assertEqual(res["pending_recovered"], 1)
        self.assertEqual(res["new"], [])

    def test_outbox_queue_dedupe(self):
        q = OutboxQueue(self.sdir)
        rec = {"reply_to": "GPT-2", "kind": "ACK", "row": {"message_id": "PICKLE-ACK-AUTO-x"}}
        a = q.enqueue(rec)
        b = q.enqueue(rec)
        self.assertFalse(a.get("duplicate"))
        self.assertTrue(b.get("duplicate"))
        self.assertEqual(len(q.pending()), 1)
        q.mark(a["qid"], "posted", {"updatedRange": "'PICKLE_OUTBOX'!A9:H9"})
        self.assertEqual(q.pending(), [])
        self.assertEqual(q.status()["posted"], 1)
        self.assertEqual(len(read_jsonl(self.sdir / "outbox_done.jsonl")), 1)

    def test_poster_uses_append_raw(self):
        calls = []

        def runner(args, timeout=45):
            calls.append(args)
            return 0, json.dumps({"ok": True, "data": {"updatedRange": "'PICKLE_OUTBOX'!A20:H20",
                                                       "updatedRows": 1}}), ""

        p = OutboxPoster(runner=runner)
        row = {"message_id": "PICKLE-ACK-AUTO-1", "created_at_kst": "2026-12-03 01:00:00 KST",
               "reply_to": "GPT-2", "kind": "ACK", "priority": "HIGH", "subject": "s",
               "body": "b", "evidence_url": ""}
        res = p.append(row)
        self.assertTrue(res["ok"])
        args = calls[0]
        self.assertEqual(args[:5], ["gog", "sheets", "append",
                                    "14UxDLomFVz6tBq_NNXXHJnJCJ6sINmoX7rcfibiRrbI",
                                    "PICKLE_OUTBOX!A1"])
        self.assertIn("--input", args)
        self.assertEqual(args[args.index("--input") + 1], "RAW")
        self.assertIn("--account", args)
        # 이미 있는 message_id 는 전송하지 않는다
        res2 = p.append(row, existing_ids={"PICKLE-ACK-AUTO-1"})
        self.assertTrue(res2.get("duplicate"))
        self.assertEqual(len(calls), 1)


# ---------------------------------------------------------------- dag
class TestDag(_Tmp):
    def test_create_idempotent_and_steps(self):
        st = TaskStore(self.sdir)
        t1, new1 = st.create("gpt_outbox", "GPT-2", kind="REQUEST", priority="HIGH",
                             meta={"message_id": "GPT-2"})
        t2, new2 = st.create("gpt_outbox", "GPT-2", kind="REQUEST")
        self.assertTrue(new1)
        self.assertFalse(new2)
        self.assertEqual(t1["task_id"], t2["task_id"])
        self.assertEqual(t1["message_id"], "GPT-2")
        st.start_step(t1["task_id"], "research")
        self.assertEqual(st.get(t1["task_id"])["state"], "RUNNING")
        self.assertEqual(st.next_step(t1["task_id"]), "research")
        st.finish_step(t1["task_id"], "research", {"summary": {"ok": 8}})
        self.assertEqual(st.next_step(t1["task_id"]), "test")
        self.assertEqual(st.get(t1["task_id"])["checkpoint"]["next"], "test")

    def test_illegal_transition(self):
        st = TaskStore(self.sdir)
        t, _ = st.create("gpt_outbox", "X")
        with self.assertRaises(ValueError):
            st.transition(t["task_id"], "REPORTED")

    def test_fail_retry_then_terminal(self):
        st = TaskStore(self.sdir)
        t, _ = st.create("gpt_outbox", "X", max_attempts=2)
        st.start_step(t["task_id"], "research")
        a = st.fail(t["task_id"], "research", "boom", retry=True)
        self.assertEqual((a["state"], a["attempts"]), ("QUEUED", 1))
        st.start_step(t["task_id"], "research")
        b = st.fail(t["task_id"], "research", "boom2", retry=True)
        self.assertEqual((b["state"], b["attempts"]), ("FAILED", 2))
        self.assertIn("boom2", b["error"]["message"])
        self.assertEqual(st.get(t["task_id"])["steps"]["research"]["status"], "failed")
        reopened = st.reopen(t["task_id"])
        self.assertEqual((reopened["state"], reopened["attempts"]), ("QUEUED", 0))

    def test_mark_reported_path(self):
        st = TaskStore(self.sdir)
        t, _ = st.create("gpt_outbox", "X")
        for s in STEPS[:3]:
            st.start_step(t["task_id"], s)
            st.finish_step(t["task_id"], s, {"summary": {}})
        st.complete_tested(t["task_id"])
        d = st.mark_reported(t["task_id"], {"ack_row": "A1"})
        self.assertEqual(d["state"], "REPORTED")
        self.assertEqual(st.counts()["REPORTED"], 1)


# ---------------------------------------------------------------- research job
class TestResearchJob(_Tmp):
    def _stub(self, ok=8, fail=None, raise_exc=False):
        def fake(python=None, timeout=40, cwd=WS):
            if raise_exc:
                raise RJ.JobError("research", "stub failure", {"stub": True})
            return {"ok": ok, "fail": fail or [], "rc": 0, "elapsed_s": 0.01,
                    "stdout_sha256": "a" * 64, "stdout_tail": "", "cmd": "stub"}
        return fake

    def test_steps_with_stub(self):
        orig = RJ.run_selftest
        RJ.run_selftest = self._stub()
        try:
            r = RJ.step_research("T1", self.sdir)
            self.assertEqual(r["ok"], 8)
            self.assertTrue((self.sdir / "artifacts" / "T1" / "research.json").exists())
            t = RJ.step_test("T1", self.sdir)
            self.assertTrue(t["passed"])
            self.assertEqual(len(t["checks"]), 4)
        finally:
            RJ.run_selftest = orig

    def test_test_step_rejects_bad_artifact(self):
        orig = RJ.run_selftest
        RJ.run_selftest = self._stub(ok=3, fail=["x"])
        try:
            RJ.step_research("T2", self.sdir)
            with self.assertRaises(RJ.JobError):
                RJ.step_test("T2", self.sdir)
        finally:
            RJ.run_selftest = orig

    def test_evaluate_synthetic_and_dedupe(self):
        res = {"generated_at": "2026-12-03T00:00:00+09:00", "markets": {
            "KR": {"info": {"episodes": 76}, "leads": {
                "5": {"n_oos": 100, "n_fwd": 40, "precision": 0.30, "recall": 0.70, "lift": 3.5,
                      "net_tp_mean": 2.0, "ci95": {"net_tp": [1.0, 3.0]}, "fwd_net_tp": 1.5,
                      "tp_hit_rate": 0.5, "brier_oos": 0.02},
                "15": {"n_oos": 90, "n_fwd": 5, "precision": 0.5, "recall": 0.6, "lift": 2.0,
                       "net_tp_mean": -1.0, "ci95": {"net_tp": [-2.0, -0.5]}, "fwd_net_tp": -0.2,
                       "tp_hit_rate": 0.45, "brier_oos": 0.03}}},
            "US": {"info": {"episodes": 70}, "leads": {
                "5": {"n_oos": 80, "n_fwd": 12, "precision": 0.4, "recall": 0.5, "lift": 5.0,
                      "net_tp_mean": 1.2, "ci95": {"net_tp": [0.2, 2.0]}, "fwd_net_tp": 1.0,
                      "tp_hit_rate": 0.5, "brier_oos": 0.04}}}}}
        p = self.tmp / "res.json"
        write_json(p, res)
        m = RJ.evaluate_result_file(p)
        self.assertEqual(m["n_cells"], 3)
        self.assertEqual(m["n_pass"], 2)          # KR/5 와 US/5
        self.assertEqual(m["best"]["market"], "KR")
        cands = RJ.candidate_hypotheses(m)
        self.assertTrue(cands)
        ids = {c["id"] for c in cands}
        self.assertIn("H-FWD-SAMPLE", ids)        # KR/15 n_fwd=5 < 30
        self.assertIn("H-COST-EDGE", ids)         # TP 적중 45%인데 net 음수
        e1 = RJ.step_evaluate("T3", self.sdir, result_glob=str(p))
        self.assertIn("artifact_sha256", e1)
        # 두 번째 평가: 같은 지문은 다시 고르지 않는다 → 다른 후보 또는 IDLE
        e2 = RJ.step_evaluate("T3", self.sdir, result_glob=str(p))
        self.assertNotEqual(e1["next_hypothesis"]["fingerprint"], e2["next_hypothesis"]["fingerprint"])
        hist = read_jsonl(self.sdir / "hypotheses.jsonl")
        self.assertTrue(all("fingerprint" in h for h in hist))


class TestRealAssets(unittest.TestCase):
    """실제 자산 1~2초(네트워크 0): 러너 selftest 와 이미 만들어진 평가 JSON."""

    def test_real_runner_selftest(self):
        st = RJ.run_selftest(timeout=90)
        self.assertGreaterEqual(st["ok"], 8)
        self.assertEqual(st["fail"], [])

    def test_real_latest_result(self):
        p = RJ.latest_result_file()
        self.assertTrue(p and Path(p).exists())
        m = RJ.evaluate_result_file(p)
        self.assertGreaterEqual(m["n_cells"], 3)
        self.assertEqual(set(m["markets"]), {"UP", "KR", "US"})


# ---------------------------------------------------------------- orchestrator
class TestOrchestrator(_Tmp):
    def _cfg(self, rows, **kw):
        fx = self.fixture(rows)
        if not (self.sdir / "ledger_cursor.json").exists():
            # 첫 행은 이미 처리한 기준선(운영 원장의 현재 커서와 같은 상태)
            write_json(self.sdir / "ledger_cursor.json",
                       {"message_id": rows[0][0], "at": "2026-12-02T22:00:00+09:00", "rows": 1})
        base = dict(state_dir=self.sdir, mode="manual", reader=FileLedger(fx), auto_ack=True,
                    notify=False, self_research=True, self_slot="t1", bootstrap=True,
                    max_tasks=2, inject={})
        base.update(kw)
        return ORC.Config(**base)

    def test_cycle_once_then_idempotent(self):
        rows = ROWS[:1] + [["GPT-4", "2026-12-03 00:10:00 KST", "", "REQUEST", "HIGH",
                            "신규", "", ""]]
        r1 = ORC.run_cycle(self._cfg(rows))
        self.assertEqual(r1["status"], "ok")
        self.assertEqual(r1["exit_code"], ORC.EXIT_OK)
        self.assertEqual(r1["new_messages"], ["GPT-4"])
        store = TaskStore(self.sdir)
        gpt = [t for t in store.all() if t["source"] == "gpt_outbox"]
        self.assertEqual(len(gpt), 1)
        self.assertEqual(gpt[0]["state"], "REPORTED")
        self.assertEqual(set(gpt[0]["steps"]), set(STEPS))
        q = OutboxQueue(self.sdir)
        kinds = {i["row"]["kind"] for i in q.pending()}
        self.assertEqual(kinds, {"ACK", "RESULT"})
        self.assertTrue((self.sdir / "artifacts" / gpt[0]["task_id"] / "job.json").exists())
        self.assertTrue((self.sdir / "heartbeat" / "latest.json").exists())

        r2 = ORC.run_cycle(self._cfg(rows))
        self.assertEqual(r2["status"], "idle")
        self.assertEqual(r2["exit_code"], ORC.EXIT_IDLE)
        self.assertEqual(r2["new_messages"], [])
        self.assertEqual(r2["tasks_run"], 0)
        self.assertEqual(len(TaskStore(self.sdir).all()), len(store.all()))

    def test_crash_after_research_then_resume(self):
        rows = ROWS[:2]
        cfg = self._cfg(rows, inject={"crash_after": "research"})
        r1 = ORC.run_cycle(cfg)
        self.assertEqual(r1["exit_code"], ORC.EXIT_CRASH)
        self.assertEqual(r1["crash"]["resume_step"], "test")
        store = TaskStore(self.sdir)
        tid = r1["crash"]["task_id"]
        self.assertEqual(store.next_step(tid), "test")
        art1 = read_json(self.sdir / "artifacts" / tid / "research.json")
        time.sleep(0.01)
        r2 = ORC.run_cycle(self._cfg(rows, inject={}))
        self.assertEqual(r2["status"], "ok")
        art2 = read_json(self.sdir / "artifacts" / tid / "research.json")
        self.assertEqual(art1["at"], art2["at"], "끝난 research 단계는 다시 실행하지 않는다")
        store = TaskStore(self.sdir)          # r2 가 저장한 최신 상태를 다시 읽는다
        t = store.get(tid)
        self.assertEqual(t["state"], "REPORTED")
        self.assertEqual(t["attempts"], 0)
        self.assertEqual(len([x for x in t["history"] if x.get("to") == "RUNNING"]), 1)

    def test_fail_injection_limited_retry(self):
        rows = ROWS[:2]
        cfg = self._cfg(rows, inject={"fail_step": "research"})
        r1 = ORC.run_cycle(cfg)
        self.assertEqual(r1["status"], "degraded")
        tid = [r["task_id"] for r in r1["results"] if r["state"] == "QUEUED"][0]
        t = TaskStore(self.sdir).get(tid)
        self.assertEqual((t["state"], t["attempts"]), ("QUEUED", 1))
        r2 = ORC.run_cycle(cfg)
        t = TaskStore(self.sdir).get(tid)
        self.assertEqual((t["state"], t["attempts"]), ("FAILED", 2))
        self.assertIn("injected failure", t["error"]["message"])
        self.assertEqual(task_error_step(t), "research")
        # alerts 는 notify=False 라 없음 → notify=True 는 아래 별도 시험
        self.assertEqual(r2["status"], "degraded")

    def test_lease_blocks_second_cycle(self):
        rows = ROWS[:2]
        ch = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        try:
            write_json(self.sdir / "lock.json", {
                "owner": "other", "pid": ch.pid, "host": os.uname().nodename,
                "heartbeat_epoch": int(time.time()), "ttl_s": 600})
            r = ORC.run_cycle(self._cfg(rows))
            self.assertEqual(r["status"], "held")
            self.assertEqual(r["exit_code"], ORC.EXIT_HELD)
            self.assertFalse((self.sdir / "tasks.json").exists(), "held 회차는 아무 것도 만들지 않는다")
        finally:
            ch.kill()
            ch.wait(timeout=10)

    def test_drive_planned_in_auto_and_posted_in_drain(self):
        rows = ROWS[:2]
        cfg = self._cfg(rows, drive_paths=[str(self.tmp / "a.json")],
                        self_research=False)
        write_json(self.tmp / "a.json", {"x": 1})
        r = ORC.run_cycle(cfg)
        self.assertEqual(r["drive"]["status"], "planned")

        posted = []

        class FakePoster:
            def append(self, row, existing_ids=None):
                posted.append(row)
                return {"ok": True, "message_id": row["message_id"],
                        "updatedRange": "'PICKLE_OUTBOX'!A%d:H%d" % (len(posted) + 1, len(posted) + 1)}

        st = Path(tempfile.mkdtemp(prefix="fa_drain_", dir=str(self.tmp)))
        write_json(st / "ledger_cursor.json", {"message_id": "GPT-1", "at": "", "rows": 1})
        cfg2 = ORC.Config(state_dir=st, mode="drain", reader=FileLedger(self.fixture(ROWS[:2], "f2.json")),
                          notify=False, self_research=False, poster=FakePoster())
        r2 = ORC.run_cycle(cfg2)
        self.assertEqual(len(posted), 2)
        self.assertEqual(OutboxQueue(st).status()["posted"], 2)
        self.assertTrue(all("posted" in (x.get("steps", {}).get("report") or {})
                            for x in r2["results"]))

    def test_ack_only_row_skips_execution(self):
        rows = ROWS[:1] + [["GPT-P", "2026-12-02 23:30:00 KST", "", "POLICY", "HIGH",
                            "정책", "", ""]]
        r = ORC.run_cycle(self._cfg(rows, self_research=False))
        self.assertEqual(r["status"], "ok")
        t = [x for x in TaskStore(self.sdir).all() if x["source"] == "gpt_outbox"][0]
        self.assertEqual(t["state"], "REPORTED")
        self.assertTrue(all((t["steps"][s] or {}).get("skipped") for s in STEPS[:3]))
        kinds = [i["row"]["kind"] for i in OutboxQueue(self.sdir).pending()]
        self.assertEqual(kinds, ["ACK"], "정책 행은 ACK 만, 실행 산출물 RESULT 는 없다")

    def test_status_shape(self):
        ORC.run_cycle(self._cfg(ROWS[:2]))
        s = ORC.status(self.sdir)
        for k in ("lease", "counts", "queued", "ledger_cursor", "outbox", "stop_state", "last_run"):
            self.assertIn(k, s)
        self.assertEqual(s["counts"]["REPORTED"], 2)


def task_error_step(t: dict) -> str:
    return (t.get("error") or {}).get("step")


# ---------------------------------------------------------------- notify
class TestNotify(_Tmp):
    def test_alert_dedupe_and_stop_state(self):
        os.environ["TG_MOCK_DIR"] = str(self.tmp / "mock")
        try:
            from research.fullauto.notify import Notifier, stop_state
            n = Notifier(self.sdir)
            a = n.alert("k1", "장애 1", state="failed")
            b = n.alert("k1", "장애 1", state="failed")
            c = n.alert("k1", "복구", state="recovered")
            self.assertFalse(a.get("suppressed"))
            self.assertTrue(b.get("suppressed"))
            self.assertFalse(c.get("suppressed"), "상태가 바뀌면 즉시 보낸다")
            self.assertEqual(stop_state(self.sdir)["status"], "no_heartbeat")
            write_json(self.sdir / "heartbeat" / "latest.json", {"at": "2026-12-01T00:00:00+09:00"})
            self.assertEqual(stop_state(self.sdir)["status"], "stale")
        finally:
            os.environ.pop("TG_MOCK_DIR", None)


# ---------------------------------------------------------------- drive
class TestDrive(_Tmp):
    def test_upload_verified_with_fake_drive(self):
        import research.fullauto.drive_store as DS

        class FakeDrive:
            def __init__(self, runner=None):
                self.n = 0

            def upload(self, path, folder_id, name=None):
                self.n += 1
                return {"drive_id": "id%d" % self.n, "webViewLink": "https://x/%d" % self.n}

            def download(self, drive_id, out_path):
                if self.mismatch:
                    Path(out_path).write_bytes(b"corrupt")
                else:
                    src = self.last_src
                    Path(out_path).write_bytes(Path(src).read_bytes())
                return {"path": out_path}

        orig = (DS.GogDrive, DS.scan_secrets)
        fake = FakeDrive()
        fake.mismatch = False
        DS.GogDrive = lambda runner=None: fake
        DS.scan_secrets = lambda p: []
        try:
            p = self.tmp / "a.json"
            write_json(p, {"x": 1})
            fake.last_src = p
            res = upload_verified([str(p)], self.sdir, runner=lambda *a, **k: None)
            self.assertTrue(res["ok"])
            rec = res["files"][0]
            self.assertEqual(rec["status"], "uploaded_verified")
            self.assertEqual(rec["download_sha256"], rec["sha256"])
            fake.mismatch = True
            with self.assertRaises(DriveError):
                upload_verified([str(p)], self.sdir, runner=lambda *a, **k: None)
        finally:
            DS.GogDrive, DS.scan_secrets = orig

    def test_secret_skip_and_missing(self):
        import research.fullauto.drive_store as DS
        orig = (DS.GogDrive, DS.scan_secrets)
        DS.GogDrive = lambda runner=None: type("D", (), {"upload": lambda *a, **k: {"drive_id": "x"},
                                                         "download": lambda *a, **k: None})()
        DS.scan_secrets = lambda p: ["slack_token"]
        try:
            p = self.tmp / "s.txt"
            p.write_text("xoxb-secret", encoding="utf-8")
            res = upload_verified([str(p)], self.sdir)
            self.assertEqual(res["files"][0]["status"], "secret_skip")
            with self.assertRaises(DriveError):
                upload_verified([str(self.tmp / "none.txt")], self.sdir)
        finally:
            DS.GogDrive, DS.scan_secrets = orig


# ---------------------------------------------------------------- probe (check.sh)
class TestProbe(_Tmp):
    def test_quiet_then_fired_then_failed(self):
        rows = ROWS
        fx = self.fixture(rows)
        state = self.tmp / "probe"
        # 1) 최초: 기준선만 잡고 quiet
        r0 = ORC.probe(state, reader=FileLedger(fx))
        self.assertEqual((r0["outcome"], r0["exit_code"]), ("quiet", 1))
        self.assertEqual(read_json(state / "probe_cursor.json")["message_id"], "GPT-3")
        # 2) 커서를 과거로 되돌리면 신규가 보인다 → fired + pending 저장
        write_json(state / "probe_cursor.json", {"message_id": "GPT-1"})
        r1 = ORC.probe(state, reader=FileLedger(fx))
        self.assertEqual((r1["outcome"], r1["exit_code"]), ("fired", 0))
        self.assertIn("GPT-2", r1["stdout"])
        pend = read_json(state / "probe_pending.json")
        self.assertEqual([f["message_id"] for f in pend], ["GPT-2", "GPT-3"])
        self.assertEqual(read_json(state / "probe_cursor.json")["message_id"], "GPT-3")
        # 3) 같은 커서에서 다시 보면 quiet(pending 은 handled 로 중복 방지)
        r2 = ORC.probe(state, reader=FileLedger(fx))
        self.assertEqual(r2["outcome"], "quiet")
        # 4) 관측 실패
        class Bad:
            def get_rows(self):
                raise LedgerError("boom")
        r3 = ORC.probe(state, reader=Bad())
        self.assertEqual((r3["outcome"], r3["exit_code"]), ("failed", 2))
        self.assertIn("boom", r3["stderr"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
