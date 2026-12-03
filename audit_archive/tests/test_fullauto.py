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
        # task-specific 산출물이 없으므로 완료(REPORTED)도 RESULT 도 아니다.
        self.assertEqual(gpt[0]["state"], "BLOCKED")
        self.assertEqual(set(gpt[0]["steps"]), set(STEPS))
        q = OutboxQueue(self.sdir)
        kinds = {i["row"]["kind"] for i in q.pending()}
        self.assertEqual(kinds, {"ACK"})
        self.assertFalse((self.sdir / "artifacts" / gpt[0]["task_id"] / "job.json").exists(),
                         "결정론 러너 산출물을 이 메시지의 산출물로 만들지 않는다")
        self.assertTrue((self.sdir / "heartbeat" / "latest.json").exists())

        r2 = ORC.run_cycle(self._cfg(rows))
        self.assertEqual(r2["status"], "idle")
        self.assertEqual(r2["exit_code"], ORC.EXIT_IDLE)
        self.assertEqual(r2["new_messages"], [])
        self.assertEqual(r2["tasks_run"], 0)
        self.assertEqual(len(TaskStore(self.sdir).all()), len(store.all()))

    def test_probe_pending_consumed_and_cleared(self):
        """check 가 보관한 신규 행을 drain 이 작업으로 만들고, 성공 뒤에만 보관분을 비운다."""
        rows = ROWS[:1]
        ps = self.tmp / "probe"
        ps.mkdir(parents=True)
        write_json(ps / "probe_pending.json", [
            {"message_id": "GPT-P1", "kind": "REQUEST", "priority": "HIGH",
             "subject": "check 가 본 신규", "created_at_kst": "2026-12-03 06:00:00 KST",
             "needs_turn": True, "first_seen_at": "2026-12-03T06:05:00+09:00"}])
        cfg = self._cfg(rows, probe_state=ps)
        r = ORC.run_cycle(cfg)
        self.assertEqual(r["probe_facts"], 1)
        self.assertEqual(r["new_messages"], ["GPT-P1"])
        store = TaskStore(self.sdir)
        self.assertEqual([t["key"] for t in store.all() if t["source"] == "gpt_outbox"], ["GPT-P1"])
        self.assertEqual(read_json(ps / "probe_pending.json"), [])
        # 다시 돌려도 같은 message_id 는 새 작업을 만들지 않는다
        write_json(ps / "probe_pending.json", [
            {"message_id": "GPT-P1", "kind": "REQUEST", "priority": "HIGH", "subject": "재수신"}])
        r2 = ORC.run_cycle(cfg)
        self.assertEqual(r2["tasks_created"], [])
        self.assertEqual(len([t for t in TaskStore(self.sdir).all()
                              if t["source"] == "gpt_outbox"]), 1)

    def test_self_maturity_task_per_fingerprint(self):
        """새 평가·새 전진 신호가 있으면 데이터 지문별 자체 연구 작업을 한 번만 만든다."""
        evalp = self.tmp / "eval" / "presurge_link_x.json"
        write_json(evalp, {"generated_at": "2026-12-03T06:00:00+09:00", "markets": {}})
        fwd = self.tmp / "fwd"
        write_json(fwd / "forward_trades_gen3.json", {"trade_seq": 10, "closed": [], "open": []})
        kw = dict(self_maturity=True, result_glob=str(self.tmp / "eval" / "*.json"),
                  self_slot="m1", forward_state=fwd)
        r1 = ORC.run_cycle(self._cfg(ROWS[:1], **kw))
        self.assertTrue(r1.get("self_data_task"))
        r2 = ORC.run_cycle(self._cfg(ROWS[:1], **kw))
        self.assertEqual(len([t for t in TaskStore(self.sdir).all()
                              if str(t.get("key", "")).startswith("data:")]), 1, r2)
        # 새 전진 신호가 쌓이면 지문이 바뀌어 새 연구 작업이 생긴다
        write_json(fwd / "forward_trades_gen3.json", {"trade_seq": 40, "closed": [], "open": []})
        r3 = ORC.run_cycle(self._cfg(ROWS[:1], **kw))
        self.assertTrue(r3.get("self_data_task_new"))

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
        self.assertEqual(len(posted), 1, "REQUEST 는 ACK 1행만 — RESULT 는 산출물 없이 게시하지 않는다")
        self.assertEqual(posted[0]["kind"], "ACK")
        self.assertEqual(OutboxQueue(st).status()["posted"], 1)
        self.assertTrue(all("posted" in (x.get("steps", {}).get("report") or {})
                            for x in r2["results"]))
        self.assertEqual([x["state"] for x in r2["results"]], ["BLOCKED"])

    def test_ack_only_row_skips_execution(self):
        rows = ROWS[:1] + [["GPT-P", "2026-12-02 23:30:00 KST", "", "POLICY", "HIGH",
                            "정책", "", ""]]
        posted = []

        class FakePoster:
            def list_ids(self):
                return set()

            def append(self, row, existing_ids=None):
                posted.append(row)
                return {"ok": True, "message_id": row["message_id"],
                        "updatedRange": "'PICKLE_OUTBOX'!A%d:H%d" % (len(posted) + 1, len(posted) + 1)}

        r = ORC.run_cycle(self._cfg(rows, self_research=False, mode="drain", poster=FakePoster()))
        self.assertEqual(r["status"], "ok")
        t = [x for x in TaskStore(self.sdir).all() if x["source"] == "gpt_outbox"][0]
        self.assertEqual(t["state"], "ACKED", "정책 행은 수신 확인만으로 닫는다")
        self.assertTrue(all((t["steps"][s] or {}).get("skipped") for s in STEPS[:3]))
        self.assertEqual([x["kind"] for x in posted], ["ACK"], "정책 행은 ACK 만, RESULT 는 없다")
        self.assertEqual(OutboxQueue(self.sdir).pending(), [])

    def test_status_shape(self):
        ORC.run_cycle(self._cfg(ROWS[:2]))
        s = ORC.status(self.sdir)
        for k in ("lease", "counts", "queued", "ledger_cursor", "outbox", "stop_state", "last_run"):
            self.assertIn(k, s)
        self.assertEqual(s["counts"]["REPORTED"], 1)   # 자율연구만 실제 산출물로 완료
        self.assertEqual(s["counts"]["BLOCKED"], 1)    # REQUEST 는 산출물 대기
        self.assertIn("blocked", s)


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
    """check.sh 관측 4조건 — 원장 / 미완료 / 재시도 / 자체연구 + 통합창·cooldown·관측실패."""

    def _probe(self, **kw):
        kw.setdefault("reader", FileLedger(self.fixture(ROWS)))
        kw.setdefault("self_research", False)
        kw.setdefault("windows", None)
        kw.setdefault("drain_state", self.tmp / "drain")
        kw.setdefault("result_glob", "no_such_dir/*.json")
        return ORC.probe(self.sdir, **kw)

    def test_quiet_then_fired_then_failed(self):
        r0 = self._probe()
        self.assertEqual((r0["outcome"], r0["exit_code"]), ("quiet", 1))
        self.assertEqual(read_json(self.sdir / "probe_cursor.json")["message_id"], "GPT-3")
        write_json(self.sdir / "probe_cursor.json", {"message_id": "GPT-1"})
        r1 = self._probe()
        self.assertEqual((r1["outcome"], r1["exit_code"]), ("fired", 0))
        self.assertIn("GPT-2", r1["stdout"])
        pend = read_json(self.sdir / "probe_pending.json")
        self.assertEqual([f["message_id"] for f in pend], ["GPT-2", "GPT-3"])
        self.assertEqual(read_json(self.sdir / "probe_cursor.json")["message_id"], "GPT-3")
        r2 = self._probe()
        self.assertEqual(r2["outcome"], "quiet")
        self.assertTrue(r2.get("dropped"), "같은 원장 사유는 cooldown 으로 재점화하지 않는다")

        class Bad:
            def get_rows(self):
                raise LedgerError("boom")

        write_json(self.sdir / "probe_pending.json", [])
        r3 = self._probe(reader=Bad(), cooldown_s=0)
        self.assertEqual((r3["outcome"], r3["exit_code"]), ("failed", 2))
        self.assertIn("boom", r3["stderr"])

    def test_integration_window_holds_ai_rows(self):
        """REQUEST 는 창 밖에서 quiet(보관), 창 안에서 fired — 04/16 통합 정책."""
        from datetime import datetime
        from research.fullauto.util import KST
        write_json(self.sdir / "probe_cursor.json", {"message_id": "GPT-1"})
        fx = self.fixture(ROWS)
        outside = datetime(2026, 12, 3, 9, 0, tzinfo=KST)
        inside = datetime(2026, 12, 3, 4, 30, tzinfo=KST)
        wk = ((4, 180), (16, 180))
        ro = self._probe(reader=FileLedger(fx), now=outside, windows=wk)
        self.assertEqual(ro["outcome"], "quiet")
        self.assertTrue(any("ledger_held" in n for n in ro["notes"]))
        self.assertEqual(len(read_json(self.sdir / "probe_pending.json")), 2, "창 밖에서도 사실은 보관")
        ri = self._probe(reader=FileLedger(fx), now=inside, windows=wk)
        self.assertEqual(ri["outcome"], "fired")
        self.assertIn("ledger_new", [r["reason"] for r in ri["reasons"]])

    def test_unfinished_and_retry_triggers(self):
        from research.fullauto.dag import TaskStore
        store = TaskStore(self.tmp / "drain")
        t, _ = store.create(source="gpt_outbox", key="X-1", kind="REQUEST", max_attempts=1)
        r = self._probe()
        self.assertEqual(r["outcome"], "fired")
        self.assertIn("tasks_unfinished", [x["reason"] for x in r["reasons"]])
        # 실패 → FAILED + backoff 미도래 → quiet, 도래 → tasks_retry_due
        store.start_step(t["task_id"], "research")
        store.fail(t["task_id"], "research", "boom", retry=True)
        self.assertEqual(store.get(t["task_id"])["state"], "FAILED")
        write_json(self.sdir / "probe_fire_state.json", {})
        r2 = self._probe()
        self.assertEqual(r2["outcome"], "quiet", r2)
        self.assertFalse(store.due_failed())
        from datetime import timedelta
        from research.fullauto.util import now_kst
        t2 = store.get(t["task_id"])
        t2["next_retry_at"] = (now_kst() - timedelta(seconds=5)).isoformat()
        store.save()
        r3 = self._probe()
        self.assertEqual(r3["outcome"], "fired")
        self.assertIn("tasks_retry_due", [x["reason"] for x in r3["reasons"]])
        reopened = store.reopen_due()
        self.assertEqual([x["task_id"] for x in reopened], [t["task_id"]])
        self.assertEqual(store.get(t["task_id"])["state"], "QUEUED")
        # 예산 소진 뒤에는 다시 깨우지 않는다
        store.fail(t["task_id"], "research", "again", retry=True)
        t3 = store.get(t["task_id"]); t3["reopens"] = 2; store.save()
        write_json(self.sdir / "probe_fire_state.json", {})
        r4 = self._probe()
        self.assertEqual(r4["outcome"], "quiet")

    def test_self_research_triggers(self):
        # ① 오늘 슬롯 미실행 → fired
        r = self._probe(self_research=True)
        self.assertEqual(r["outcome"], "fired")
        self.assertIn("self_daily_slot", [x["reason"] for x in r["reasons"]])
        # 슬롯 작업이 있으면 quiet
        from research.fullauto.dag import TaskStore
        from research.fullauto.util import now_kst
        store = TaskStore(self.tmp / "drain")
        st, _ = store.create(source="self_research", key="slot:%s" % now_kst().strftime("%Y%m%d"),
                             kind="SELF")
        st["state"] = "REPORTED"      # 오늘 슬롯은 이미 끝났다
        store.save()
        write_json(self.sdir / "probe_fire_state.json", {})
        r2 = self._probe(self_research=True)
        self.assertEqual(r2["outcome"], "quiet", r2)
        # ② 새 평가 지문 → fired
        evalp = self.tmp / "eval" / "presurge_link_x.json"
        write_json(evalp, {"generated_at": "2026-12-03T06:00:00+09:00", "markets": {}})
        fwd = self.tmp / "fwd"
        write_json(fwd / "forward_trades_gen3.json", {"trade_seq": 100, "closed": [], "open": []})
        r3 = self._probe(self_research=True, result_glob=str(self.tmp / "eval" / "*.json"),
                         forward_state_dir=fwd, min_self_interval_h=0)
        self.assertEqual(r3["outcome"], "fired")
        self.assertIn("self_data_matured", [x["reason"] for x in r3["reasons"]])
        # 진행 기록이 있으면 같은 지문은 다시 깨우지 않는다
        from research.fullauto import autonomy as AUTO
        AUTO.save_progress(self.tmp / "drain", {"fingerprint": AUTO.data_fingerprint(
            str(self.tmp / "eval" / "*.json"), fwd)["fingerprint"], "forward": {"seq": {"gen3": 100}}})
        write_json(self.sdir / "probe_fire_state.json", {})
        r4 = self._probe(self_research=True, result_glob=str(self.tmp / "eval" / "*.json"),
                         forward_state_dir=fwd, min_self_interval_h=0)
        self.assertEqual(r4["outcome"], "quiet", r4)
        # ③ 전진 정산만 성숙(평가 불변) + 최소 간격 경과 → fired
        write_json(fwd / "forward_trades_gen3.json", {"trade_seq": 130, "closed": [], "open": []})
        AUTO.save_progress(self.tmp / "drain", {"fingerprint": "old|0", "forward": {"seq": {"gen3": 100}},
                                                "at": "2026-12-03T00:00:00+09:00"})
        write_json(self.sdir / "probe_fire_state.json", {})
        r5 = self._probe(self_research=True, result_glob=str(self.tmp / "eval" / "*.json"),
                         forward_state_dir=fwd, min_self_interval_h=0, min_new_forward=20)
        self.assertEqual(r5["outcome"], "fired")
        self.assertIn("self_data_matured", [x["reason"] for x in r5["reasons"]])

    def test_lease_held_and_cooldown(self):
        ch = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        try:
            write_json(self.tmp / "drain" / "lock.json", {
                "owner": "other", "pid": ch.pid, "host": os.uname().nodename,
                "started_at": "2026-12-03T00:00:00+09:00",
                "heartbeat_at": "2026-12-03T00:00:00+09:00",
                "heartbeat_epoch": int(time.time()), "ttl_s": 600})
            r = self._probe(self_research=True)
            self.assertEqual(r["outcome"], "quiet")
            self.assertTrue(any("lease_held" in n for n in r["notes"]))
        finally:
            ch.terminate()
            ch.wait(timeout=10)


if __name__ == "__main__":
    unittest.main(verbosity=2)


# ---------------------------------------------------------------- 2026-12-03 P0 사고 가드
import re  # noqa: E402
from datetime import datetime, timedelta, timezone  # noqa: E402

from research.fullauto.ledger import (COLUMNS, GogSheets, LedgerShapeError,  # noqa: E402
                                      LedgerError)
from research.fullauto.notify import health  # noqa: E402


def _sheet_runner(rows, fail=None):
    """헤더/ID열/행 창 요청을 실제 시트처럼 응답하는 가짜 러너(잘림 방지 계약 검증)."""
    calls = []

    def run(args, timeout=45):
        calls.append(args)
        ref = args[-1].partition("!")[2]
        if fail:
            out = fail(ref)
            if out is not None:
                return out
        if ref == "A1:H1":
            vals = [list(rows[0])]
        elif ref == "A2:A":
            vals = [[r[0]] if r else [""] for r in rows[1:]]
        else:
            m = re.match(r"A(\d+):H(\d+)$", ref)
            a, b = int(m.group(1)), int(m.group(2))
            vals = [list(rows[i - 1]) for i in range(a, min(b, len(rows)) + 1)]
        return 0, json.dumps({"ok": True, "data": {"values": vals}}), ""
    return run, calls


class TestIncidentGuards(_Tmp):
    TRUNCATED = {"ok": True, "code": "ok",
                 "data": {"saved_to": "tool-results/gog-1796305153431.txt", "total_chars": 42811,
                          "range": "GPT_OUTBOX!A1:H1000",
                          "values": {"omitted": "list", "items": 36}},
                 "warnings": [{"code": "output_saved"}]}

    def test_truncated_envelope_is_shape_error_not_empty(self):
        g = GogSheets(runner=lambda a, t: (0, json.dumps(self.TRUNCATED), ""))
        with self.assertRaises(LedgerShapeError) as cm:
            g.get_rows()
        self.assertIn("TRUNCATED", str(cm.exception))
        self.assertIn("saved_to", str(cm.exception))

    def test_truncated_read_leaves_cursor_pending_handled_untouched(self):
        st = LedgerState(self.sdir)
        st.save_cursor("GPT-1", 1)
        st.add_handled(["GPT-1"])
        before = {p.name: p.read_text(encoding="utf-8") for p in self.sdir.glob("*.json")}
        g = GogSheets(runner=lambda a, t: (0, json.dumps(self.TRUNCATED), ""))
        with self.assertRaises(LedgerShapeError):
            ingest(st, g)
        after = {p.name: p.read_text(encoding="utf-8") for p in self.sdir.glob("*.json")}
        self.assertEqual(before, after, "잘린 응답은 커서·pending·handled 를 바꾸지 않는다")
        self.assertFalse((self.sdir / "pending_ingest.json").exists())

    def test_chunked_reader_header_ids_row_window(self):
        rows = [list(COLUMNS),
                ["GPT-1", "t", "", "PROTOCOL", "NORMAL", "기준선", "b", ""],
                ["GPT-2", "t", "", "REQUEST", "HIGH", "요청2", "b"],          # 7칸(끝 빈칸 생략)
                [],
                ["GPT-3", "t", "", "POLICY", "HIGH", "정책3", "b", ""]]
        run, calls = _sheet_runner(rows)
        g = GogSheets(runner=run)
        new, meta = g.get_new_rows("GPT-1", set())
        self.assertEqual([r[0] for r in new], ["GPT-2", "GPT-3"])
        self.assertEqual(meta["last_id"], "GPT-3")
        self.assertEqual(meta["rows"], 4)
        # 요청한 범위가 전부 작은 창인지(잘림 방지)
        self.assertTrue(all("!A" in c[-1] for c in calls), calls)
        self.assertIn("GPT_OUTBOX!A1:H1", [c[-1] for c in calls])
        self.assertIn("GPT_OUTBOX!A2:A", [c[-1] for c in calls])

    def test_reader_rejects_duplicate_header_short_row(self):
        base = [list(COLUMNS), ["GPT-1", "t", "", "PROTOCOL", "NORMAL", "a", "b", ""]]
        dup = base + [["GPT-1", "t", "", "REQUEST", "HIGH", "a", "b", ""]]
        with self.assertRaises(LedgerShapeError):
            GogSheets(runner=_sheet_runner(dup)[0]).get_new_rows("GPT-1", set())
        short = base + [["GPT-2", "t", "", "REQUEST", "HIGH", "a"]]
        with self.assertRaises(LedgerShapeError):
            GogSheets(runner=_sheet_runner(short)[0]).get_new_rows("GPT-1", set())
        badhdr = [["message_id"], ["GPT-1", "t", "", "PROTOCOL", "N", "a", "b", ""]]
        with self.assertRaises(LedgerShapeError):
            GogSheets(runner=_sheet_runner(badhdr)[0]).get_new_rows("GPT-1", set())

    def test_reader_http_error_is_ledger_error_and_no_state_change(self):
        st = LedgerState(self.sdir)
        st.save_cursor("GPT-1", 1)
        g = GogSheets(runner=lambda a, t: (1, "", "502 bad gateway"))
        with self.assertRaises(LedgerError):
            ingest(st, g)
        self.assertEqual(st.load()["cursor_id"], "GPT-1")

    def test_work_kind_requires_task_specific_artifacts(self):
        rows = ROWS[:1] + [["GPT-W", "2026-12-02 23:40:00 KST", "", "CODE_PROPOSAL", "HIGH",
                            "코드 제안", "body", ""]]
        posted = []

        class FakePoster:
            def list_ids(self):
                return set()

            def append(self, row, existing_ids=None):
                posted.append(row)
                return {"ok": True, "message_id": row["message_id"],
                        "updatedRange": "'PICKLE_OUTBOX'!A%d:H%d" % (len(posted) + 1, len(posted) + 1)}

        fx = self.fixture(rows)
        write_json(self.sdir / "ledger_cursor.json", {"message_id": "GPT-1", "rows": 1})
        cfg = ORC.Config(state_dir=self.sdir, mode="drain", reader=FileLedger(fx),
                         notify=False, self_research=False, poster=FakePoster())
        r = ORC.run_cycle(cfg)
        t = [x for x in TaskStore(self.sdir).all() if x["source"] == "gpt_outbox"][0]
        self.assertEqual(t["state"], "BLOCKED")
        self.assertEqual([p["kind"] for p in posted], ["ACK"], "산출물 없이는 RESULT 를 내지 않는다")
        self.assertIn("산출물", t["blocked_reason"])

        # 실제 산출물을 붙이면 그때 RESULT 가 나가고 REPORTED 로 닫힌다.
        store = TaskStore(self.sdir)
        store.attach_artifacts(t["task_id"], [{"path": "downloads/x.json", "sha256": "b" * 64}],
                               note="사고 복구 산출물")
        store.transition(t["task_id"], "QUEUED")
        ORC.run_cycle(cfg)
        t2 = TaskStore(self.sdir).get(t["task_id"])
        self.assertEqual(t2["state"], "REPORTED")
        self.assertEqual([p["kind"] for p in posted], ["ACK", "RESULT"])
        self.assertIn("downloads/x.json", posted[-1]["body"])

    def test_failed_posting_does_not_close_task(self):
        rows = ROWS[:1] + [["GPT-F", "2026-12-02 23:50:00 KST", "", "POLICY", "HIGH",
                            "정책", "body", ""]]

        class BrokenPoster:
            def list_ids(self):
                return set()

            def append(self, row, existing_ids=None):
                raise LedgerError("poster rc=1 not_read")

        fx = self.fixture(rows)
        write_json(self.sdir / "ledger_cursor.json", {"message_id": "GPT-1", "rows": 1})
        cfg = ORC.Config(state_dir=self.sdir, mode="drain", reader=FileLedger(fx),
                         notify=False, self_research=False, poster=BrokenPoster())
        ORC.run_cycle(cfg)
        t = [x for x in TaskStore(self.sdir).all() if x["source"] == "gpt_outbox"][0]
        self.assertNotIn(t["state"], ("ACKED", "REPORTED"), "게시 실패를 완료로 닫지 않는다")
        self.assertEqual(t["state"], "TESTED")

    def test_correction_of_fake_reported(self):
        st = TaskStore(self.sdir)
        t, _ = st.create("gpt_outbox", "GPT-X", kind="CODE_PROPOSAL",
                         meta={"message_id": "GPT-X"})
        for s in STEPS[:3]:
            st.start_step(t["task_id"], s)
            st.finish_step(t["task_id"], s, {"skipped": True})
        st.complete_tested(t["task_id"])
        st.mark_reported(t["task_id"], {"note": "허위"})
        self.assertEqual(st.get(t["task_id"])["state"], "REPORTED")
        st.correct_completion(t["task_id"], "BLOCKED", "허위 완료 정정(산출물 없음)")
        t2 = st.get(t["task_id"])
        self.assertEqual(t2["state"], "BLOCKED")
        self.assertEqual(t2["completion_correction"]["from"], "REPORTED")
        self.assertIn("허위", t2["history"][-1]["correction"])

    def test_health_contract_statuses(self):
        now = datetime.now(timezone.utc)

        def h(p, d, w, ok, interval=10800, grace=600):
            return health(now - timedelta(seconds=p),
                          None if d is None else now - timedelta(seconds=d), now,
                          probe_interval_s=interval, grace_s=grace,
                          work_due=w, ingest_ok=ok)["status"]

        self.assertEqual(h(10, 32396, False, True), "QUIET_HEALTHY",
                         "조용한 구간의 오래된 drain 은 정상(허위 정지 경보 금지)")
        self.assertEqual(h(32396, 32396, False, True), "PROBE_STALE")
        self.assertEqual(h(10, 10, False, False), "INGEST_UNHEALTHY")
        self.assertEqual(h(10, 32396, True, True), "DRAIN_OVERDUE")
        self.assertEqual(h(-1, 10, False, True), "PROBE_UNKNOWN")
        self.assertEqual(h(10, 10, None, True), "BACKLOG_UNKNOWN")
        with self.assertRaises(ValueError):
            health(now, now, now.replace(tzinfo=None), probe_interval_s=10800,
                   grace_s=600, work_due=False, ingest_ok=True)

    def test_probe_writes_probe_heartbeat_not_drain_heartbeat(self):
        fx = self.fixture(ROWS)
        ps = self.tmp / "probe"
        ps.mkdir(parents=True)
        write_json(ps / "probe_cursor.json", {"message_id": "GPT-1", "rows": 3})
        ORC.probe(ps, reader=FileLedger(fx), now=datetime(2026, 12, 3, 22, 30, tzinfo=timezone(timedelta(hours=9))),
                  windows=None, drain_state=self.sdir, self_research=False)
        hb = read_json(ps / "probe_heartbeat.json", None)
        self.assertTrue(hb, "관측 1회는 관측 기록을 남긴다")
        self.assertEqual(hb["at"], "2026-12-03T22:30:00+09:00")
        self.assertIn("outcome", hb)
        self.assertFalse((self.sdir / "heartbeat" / "latest.json").exists(),
                         "관측이 drain heartbeat 를 위조하지 않는다")

    def test_truncated_window_is_split(self):
        """8행 창이 잘리면 절반으로 쪼개 읽는다(가짜 러너가 5행 넘는 창을 잘라 응답)."""
        rows = [list(COLUMNS)] + [["GPT-%d" % i, "t", "", "REQUEST", "HIGH", "s", "b", ""]
                                  for i in range(1, 11)]
        calls = []

        def run(args, timeout=45):
            calls.append(args)
            ref = args[-1].partition("!")[2]
            if ref == "A1:H1":
                return 0, json.dumps({"ok": True, "data": {"values": [list(rows[0])]}}), ""
            if ref == "A2:A":
                return 0, json.dumps({"ok": True, "data": {"values": [[r[0]] for r in rows[1:]]}}), ""
            m = re.match(r"A(\d+):H(\d+)$", ref)
            a, b = int(m.group(1)), int(m.group(2))
            if b - a + 1 > 5:
                return 0, json.dumps({"ok": True, "data": {
                    "values": {"omitted": "list", "items": b - a + 1},
                    "saved_to": "tool-results/x.txt"}}), ""
            vals = [list(rows[i - 1]) for i in range(a, min(b, len(rows)) + 1)]
            return 0, json.dumps({"ok": True, "data": {"values": vals}}), ""

        new, meta = GogSheets(runner=run).get_new_rows("GPT-1", set())
        self.assertEqual([r[0] for r in new], ["GPT-%d" % i for i in range(2, 11)])
        self.assertEqual(meta["last_id"], "GPT-10")
        self.assertTrue(any("TRUNCATED" not in c[-1] for c in calls))

    def test_probe_skips_rows_the_drain_already_handled(self):
        """probe 커서가 뒤처져도 drain 이 handled 로 표시한 행은 다시 쌓지 않는다."""
        rows = ROWS[:1] + [list(ROWS[1]), list(ROWS[2])]
        fx = self.fixture(rows)
        write_json(self.sdir / "handled_ids.json", ["GPT-2"])
        ps = self.tmp / "probe"
        ps.mkdir(parents=True)
        write_json(ps / "probe_cursor.json", {"message_id": "GPT-1"})
        ORC.probe(ps, reader=FileLedger(fx), windows=None, drain_state=self.sdir,
                  self_research=False,
                  now=datetime(2026, 12, 3, 12, 0, tzinfo=timezone(timedelta(hours=9))))
        pend = read_json(ps / "probe_pending.json", [])
        self.assertEqual([f["message_id"] for f in pend], ["GPT-3"],
                         "이미 처리된 GPT-2 는 대기열에 다시 들어가지 않는다")

    def test_cycle_drops_probe_facts_already_handled(self):
        """probe_pending 에 남은 이미 처리된 행은 작업을 만들지 않고 비운다(중복 ACK 금지)."""
        ps = self.tmp / "probe"
        ps.mkdir(parents=True)
        write_json(self.sdir / "handled_ids.json", ["GPT-P1"])
        write_json(ps / "probe_pending.json", [
            {"message_id": "GPT-P1", "kind": "REQUEST", "priority": "HIGH", "subject": "이미 처리"}])
        posted = []

        class FakePoster:
            def list_ids(self):
                return set()

            def append(self, row, existing_ids=None):
                posted.append(row)
                return {"ok": True, "message_id": row["message_id"], "updatedRange": "A1:H1"}

        cfg = ORC.Config(state_dir=self.sdir, mode="drain", reader=FileLedger(self.fixture(ROWS[:1])),
                         notify=False, self_research=False, poster=FakePoster(),
                         probe_state=ps, bootstrap=False)
        write_json(self.sdir / "ledger_cursor.json", {"message_id": "GPT-1", "rows": 1})
        r = ORC.run_cycle(cfg)
        self.assertEqual(r.get("skipped_handled"), ["GPT-P1"])
        self.assertEqual(r["tasks_created"], [])
        self.assertEqual(posted, [], "이미 답변된 행에 중복 ACK 를 보내지 않는다")
        self.assertEqual(read_json(ps / "probe_pending.json"), [])

    def test_notice_row_is_receipt_only(self):
        """GPT가 보낸 RESULT/UPDATE 같은 통지 행은 작업 대상이 아니라 수신 확인만 남긴다."""
        rows = ROWS[:1] + [["GPT-N", "2026-12-02 23:55:00 KST", "", "RESULT", "NORMAL",
                            "결과 통지", "body", ""]]
        posted = []

        class FakePoster:
            def list_ids(self):
                return set()

            def append(self, row, existing_ids=None):
                posted.append(row)
                return {"ok": True, "message_id": row["message_id"], "updatedRange": "A1:H1"}

        fx = self.fixture(rows)
        write_json(self.sdir / "ledger_cursor.json", {"message_id": "GPT-1", "rows": 1})
        ORC.run_cycle(ORC.Config(state_dir=self.sdir, mode="drain", reader=FileLedger(fx),
                                 notify=False, self_research=False, poster=FakePoster()))
        t = [x for x in TaskStore(self.sdir).all() if x["source"] == "gpt_outbox"][0]
        self.assertEqual(t["state"], "ACKED")
        self.assertEqual([p["kind"] for p in posted], ["ACK"], "통지 행에 RESULT 를 만들지 않는다")
