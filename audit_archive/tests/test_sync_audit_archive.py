#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""audit_archive/sync_audit_archive.py 단위 검증.

실행: python3 -m unittest discover -s audit_archive/tests -p 'test_sync_audit_archive.py' -v
모두 파일시스템 임시 디렉터리에서 돌며 워크스페이스·저장소·DB 를 건드리지 않는다.
"""
from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import sync_audit_archive as S  # noqa: E402

PII = {"names": ["홍길동"], "birth_dates": ["1990-01-02"], "phones": ["01012345678"],
       "chat_ids": [], "emails": [], "extra_literals": []}


def make_ws(tmp: Path) -> tuple[Path, Path]:
    ws = tmp / "ws"
    repo = tmp / "repo"
    (repo / "audit_archive").mkdir(parents=True)
    (ws / "research" / "reports").mkdir(parents=True)
    (ws / "scheduled-actions" / "A" / "state").mkdir(parents=True)
    (ws / "scheduled-actions" / "B" / "state").mkdir(parents=True)
    (ws / "scheduled-actions" / "A" / "action.md").write_text("A action")
    (ws / "scheduled-actions" / "B" / "action.md").write_text("B action")
    (ws / "scheduled-actions" / "A" / "state" / "x.json").write_text('{"v":1}')
    (ws / "scheduled-actions" / "B" / "state" / "x.json").write_text('{"v":2}')
    (ws / "research" / "reports" / "r1.md").write_text("# 보고서")
    (ws / "research" / "keep.py").write_text("print('keep')")
    (ws / "research" / "x.py").write_text("print('x')")
    (ws / ".audit_pii.local.json").write_text(json.dumps(PII))
    return ws, repo


def make_ctx(ws: Path, repo: Path, **kw) -> S.Ctx:
    state_dir = ws / ".audit_sync"
    state_dir.mkdir(parents=True, exist_ok=True)
    state = kw.pop("state", None) or {"db": {}, "scan_cache": {}, "hash_cache": {}, "plan_cache": {}}
    state.setdefault("plan_cache", {})
    return S.Ctx(ws=ws, repo=repo, root=repo / "audit_archive", pii=PII,
                 state_dir=state_dir, state=state, budget_s=kw.pop("budget", 60.0),
                 started=S.time.time(), **kw)


class TestNormalize(unittest.TestCase):
    def test_redacts_config_and_generic_identifiers(self):
        raw = ("이름 홍길동 생일 1990-01-02 전화 010-1234-5678 "
               "chat_id: 123456789 경로 /workspace/research/x.py "
               "메일 someone@gmail.com").encode()
        out, counts = S.normalize(raw, PII)
        text = out.decode()
        for leaked in ("홍길동", "1990-01-02", "010-1234-5678", "123456789", "/workspace/", "someone@gmail.com"):
            self.assertNotIn(leaked, text)
        for token in ("사용자", "<BIRTH_DATE_REDACTED>", "<PHONE_REDACTED>", "<CHAT_ID_REDACTED>",
                      "<WORKSPACE>/", "<EMAIL_REDACTED>"):
            self.assertIn(token, text)
        self.assertGreaterEqual(counts["names"], 1)

    def test_noreply_email_kept(self):
        raw = b"author mju1417-max@users.noreply.github.com"
        out, _ = S.normalize(raw, PII)
        self.assertIn(b"users.noreply.github.com", out)

    def test_pii_config_missing_fails_closed(self):
        with self.assertRaises(S.SyncError) as cm:
            S.load_pii(Path("/nonexistent/definitely-missing.json"))
        self.assertEqual(cm.exception.code, 2)

    def test_pii_config_empty_names_fails(self):
        with tempfile.TemporaryDirectory() as d:
            p = Path(d) / "pii.json"
            p.write_text(json.dumps({"names": []}))
            with self.assertRaises(S.SyncError):
                S.load_pii(p)


class TestScan(unittest.TestCase):
    def test_detects_secret_token(self):
        data = b'TOKEN = "' + b"ghp_" + b"A" * 36 + b'"'
        hits = S.scan_bytes(data, "audit_archive/src/x.py", PII)
        self.assertTrue(any(h["pattern"] == "github_token" for h in hits))

    def test_detects_pii_term_left_in_bytes(self):
        hits = S.scan_bytes("작성자 홍길동".encode(), "audit_archive/src/x.py", PII)
        self.assertTrue(any(h["pattern"] == "pii_names" for h in hits))

    def test_secret_in_planned_file_is_found_before_write(self):
        """--dry-run 에서도 게시 예정 내용을 실제로 스캔한다."""
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            ws, repo = make_ws(tmp)
            secret = b"ghp_" + b"B" * 36
            (ws / "research" / "leak.py").write_bytes(b"KEY='" + secret + b"'")
            ctx = make_ctx(ws, repo, dry_run=True)
            plans, _, _ = S.collect_files(ctx)
            findings, stats = S.scan_all(ctx, plans)
            self.assertGreaterEqual(stats["planned"], 1)
            self.assertTrue(any(f["pattern"] == "github_token" for f in findings))
            self.assertFalse((repo / "audit_archive" / "src").exists())


class TestPathPreservation(unittest.TestCase):
    def test_two_actions_do_not_collide(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            ctx = make_ctx(ws, repo)
            plans, excluded, _ = S.collect_files(ctx)
            rels = {p.rel: p for p in plans}
            self.assertIn("operations/scheduled_actions_src/A/action.md", rels)
            self.assertIn("operations/scheduled_actions_src/B/action.md", rels)
            self.assertIn("forward/state/A/state/x.json", rels)
            self.assertIn("forward/state/B/state/x.json", rels)
            self.assertEqual(rels["operations/scheduled_actions_src/A/action.md"].data, b"A action")
            self.assertEqual(rels["operations/scheduled_actions_src/B/action.md"].data, b"B action")
            self.assertEqual(excluded, [])

    def test_internal_actions_skipped(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            hb = ws / "scheduled-actions" / "heartbeat"
            hb.mkdir()
            (hb / "action.md").write_text("internal")
            ctx = make_ctx(ws, repo)
            plans, _, _ = S.collect_files(ctx)
            self.assertFalse(any(p.rel.startswith("operations/scheduled_actions_src/heartbeat") for p in plans))


class TestStale(unittest.TestCase):
    def test_legacy_flat_file_removed(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            ctx = make_ctx(ws, repo)
            plans, _, expected = S.collect_files(ctx)
            manifest = {"files": [
                {"path": "audit_archive/operations/scheduled_actions_src/action.md",
                 "source_path": "scheduled-actions/A/action.md", "published": True},
                {"path": "audit_archive/src/research/keep.py",
                 "source_path": "research/keep.py", "published": True},
            ]}
            stale = S.find_stale(ctx, plans, expected, manifest)
            self.assertIn("audit_archive/operations/scheduled_actions_src/action.md", stale)
            self.assertNotIn("audit_archive/src/research/keep.py", stale)

    def test_curated_copy_not_deleted(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            ctx = make_ctx(ws, repo)
            plans, _, expected = S.collect_files(ctx)
            manifest = {"files": [
                {"path": "audit_archive/collectors/common/x.py",
                 "source_path": "research/x.py", "published": True},
            ]}
            self.assertEqual(S.find_stale(ctx, plans, expected, manifest), [])


class TestBudgetAndLock(unittest.TestCase):
    def test_budget_exceeded_raises(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            ctx = make_ctx(ws, repo, budget=-1.0)
            with self.assertRaises(S.BudgetExceeded):
                ctx.check_budget("test")
            self.assertEqual(S.BudgetExceeded("test").code, 5)

    def test_lock_prevents_second_run(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "sync.lock"
            with S.Lock(path):
                with self.assertRaises(S.SyncError) as cm:
                    with S.Lock(path):
                        pass
                self.assertEqual(cm.exception.code, 0)


class TestDbDelta(unittest.TestCase):
    def test_only_new_and_changed_rows_appended(self):
        with tempfile.TemporaryDirectory() as d:
            tmp = Path(d)
            ws, repo = make_ws(tmp)
            db = ws / "rec.db"
            con = sqlite3.connect(db)
            con.execute("CREATE TABLE judgment_record (rec_id TEXT, exp_rise_pct REAL)")
            con.execute("INSERT INTO judgment_record VALUES ('r1', 1.0)")
            con.execute("INSERT INTO judgment_record VALUES ('r2', 2.0)")
            con.commit()
            con.close()
            os.environ["REC_LIVE_DB"] = str(db)
            try:
                ctx = make_ctx(ws, repo)
                specs = [S.DbSpec("rec_live", "judgment_record", "forward/db/judgment_record", "forward", "test")]
                orig = S.DB_DELTAS
                S.DB_DELTAS = specs
                try:
                    plans, _ = S.collect_db_deltas(ctx)
                    self.assertEqual(len(plans), 1)
                    lines = [json.loads(l) for l in plans[0].data.decode().splitlines()]
                    self.assertEqual([l["row"]["rec_id"] for l in lines], ["r1", "r2"])
                    # 반영
                    (repo / "audit_archive" / plans[0].rel).parent.mkdir(parents=True)
                    (repo / "audit_archive" / plans[0].rel).write_bytes(plans[0].data)

                    con = sqlite3.connect(db)
                    con.execute("INSERT INTO judgment_record VALUES ('r3', 3.0)")
                    con.execute("UPDATE judgment_record SET exp_rise_pct=9.9 WHERE rec_id='r1'")
                    con.commit()
                    con.close()
                    ctx2 = make_ctx(ws, repo, state=json.loads(json.dumps(ctx.state)))
                    plans2, _ = S.collect_db_deltas(ctx2)
                    self.assertEqual(len(plans2), 1)
                    lines2 = [json.loads(l) for l in plans2[0].data.decode().splitlines()]
                    # append-only: 기존 게시분 뒤에 이번 회차 변경분(r1 갱신 + r3 신규)만 덧붙는다
                    self.assertTrue(plans2[0].data.startswith(plans[0].data))
                    ids = [l["row"]["rec_id"] for l in lines2[len(lines):]]
                    self.assertEqual(ids, ["r1", "r3"])
                finally:
                    S.DB_DELTAS = orig
            finally:
                os.environ.pop("REC_LIVE_DB", None)


class TestIsolatedCommit(unittest.TestCase):
    def test_other_staged_files_not_in_commit(self):
        with tempfile.TemporaryDirectory() as d:
            repo = Path(d) / "repo"
            repo.mkdir()
            env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@example.com",
                       GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@example.com")
            subprocess.run(["git", "init", "-q", "-b", "main"], cwd=repo, check=True, env=env)
            (repo / "audit_archive").mkdir()
            (repo / "audit_archive" / "a.txt").write_text("a")
            (repo / "other.txt").write_text("other")
            subprocess.run(["git", "add", "-A"], cwd=repo, check=True, env=env)
            subprocess.run(["git", "commit", "-qm", "init"], cwd=repo, check=True, env=env)
            # 다른 작업이 스테이징한 파일
            (repo / "other.txt").write_text("other-staged")
            subprocess.run(["git", "add", "other.txt"], cwd=repo, check=True, env=env)
            # 감사 변경
            (repo / "audit_archive" / "b.txt").write_text("b")
            commit = S.commit_isolated(repo, "audit_archive", "audit only")
            self.assertTrue(commit)
            files = subprocess.run(["git", "show", "--name-only", "--pretty=format:", commit],
                                   cwd=repo, capture_output=True, text=True, env=env).stdout.split()
            self.assertIn("audit_archive/b.txt", files)
            self.assertNotIn("other.txt", files)


class TestVerifyRun(unittest.TestCase):
    def _write(self, root: Path, rel: str, data: bytes) -> str:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
        return S.sha256_bytes(data)

    def test_passes_and_detects_tamper(self):
        with tempfile.TemporaryDirectory() as d:
            ws, repo = make_ws(Path(d))
            root = repo / "audit_archive"
            sha = self._write(root, "src/x.py", b"print(1)\n")
            manifest = {"files": [{"path": "audit_archive/src/x.py", "bytes": 9, "sha256": sha}],
                        "counts": {"published": 4}}
            mbytes = S.jdump(manifest)
            (root / "manifest.json").write_bytes(mbytes)
            msha = S.sha256_bytes(mbytes)
            self._write(root, "audit/integrity_summary.json",
                        S.jdump({"run_id": "R1", "manifest_sha256": msha}))
            self._write(root, "audit/secret_scan_report.json",
                        S.jdump({"run_id": "R1", "manifest_sha256": msha, "findings_total": 0}))
            self._write(root, "audit/remote_verify.json", S.jdump({"run_id": "R1"}))
            ctx = make_ctx(ws, repo)
            self.assertEqual(S.verify_run(ctx), 0)
            (root / "src" / "x.py").write_bytes(b"print(2)\n")
            self.assertEqual(S.verify_run(ctx), 7)


if __name__ == "__main__":
    unittest.main()
