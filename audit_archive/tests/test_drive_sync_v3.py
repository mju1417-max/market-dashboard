#!/usr/bin/env python3
"""research/drive_sync_v3.py 단위·통합 테스트 (네트워크 없음 · gog 호출은 가짜)

실행: python3 -m unittest research/tests/test_drive_sync_v3.py -v
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import tempfile
import unittest

MOD_PATH = os.path.join(os.path.dirname(__file__), "..", "drive_sync_v3.py")


def load_module():
    spec = importlib.util.spec_from_file_location("drive_sync_v3", os.path.abspath(MOD_PATH))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeDrive:
    """gog 대신 메모리에 파일을 두는 가짜 드라이브."""

    def __init__(self, corrupt=False):
        self.store = {}      # drive_id -> bytes
        self.names = {}      # drive_id -> name
        self.corrupt = corrupt
        self.n = 0
        self.uploads = []
        self.downloads = []

    def upload(self, path, folder_id, name=None):
        self.n += 1
        fid = f"fake{self.n:03d}"
        data = open(path, "rb").read()
        self.store[fid] = data
        self.names[fid] = name or os.path.basename(path)
        self.uploads.append({"id": fid, "name": self.names[fid], "folder": folder_id,
                             "sha256": hashlib.sha256(data).hexdigest()})
        return {"drive_id": fid, "size": len(data),
                "webViewLink": f"https://drive.google.com/file/d/{fid}/view",
                "mimeType": "application/json"}

    def download(self, drive_id, out_path):
        self.downloads.append(drive_id)
        data = self.store[drive_id]
        if self.corrupt:
            data = data[:-1] + b"X"
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        with open(out_path, "wb") as f:
            f.write(data)
        return {"path": out_path, "size": len(data)}


class TestPurePlan(unittest.TestCase):
    def setUp(self):
        self.m = load_module()

    def test_unchanged_skips(self):
        files = {"DAILY_REPORTS:a.md": {"sha256": "h1", "drive_id": "d1", "role": "DAILY_REPORTS", "version": 1}}
        action, detail = self.m.plan_entry(files, "DAILY_REPORTS", "a.md", "h1", 10)
        self.assertEqual(action, "skip_unchanged")
        self.assertEqual(detail["drive_id"], "d1")

    def test_new_uploads(self):
        action, detail = self.m.plan_entry({}, "DAILY_REPORTS", "a.md", "h1", 10)
        self.assertEqual((action, detail["version"]), ("upload", 1))

    def test_changed_bumps_version(self):
        files = {"DAILY_REPORTS:a.md": {"sha256": "h1", "drive_id": "d1", "role": "DAILY_REPORTS", "version": 1}}
        action, detail = self.m.plan_entry(files, "DAILY_REPORTS", "a.md", "h2", 10)
        self.assertEqual(action, "upload_version")
        self.assertEqual(detail["version"], 2)
        self.assertEqual(self.m.versioned_name("a.md", 2), "a_v2.md")

    def test_content_dedupe_across_names(self):
        files = {"BACKUP:x.json": {"sha256": "same", "drive_id": "d1", "role": "BACKUP", "version": 1}}
        action, detail = self.m.plan_entry(files, "BACKUP", "y.json", "same", 10)
        self.assertEqual(action, "dedupe_skip")
        self.assertEqual(detail["dup_of"], "BACKUP:x.json")

    def test_dedupe_only_in_same_role(self):
        files = {"BACKUP:x.json": {"sha256": "same", "drive_id": "d1", "role": "BACKUP", "version": 1}}
        action, _ = self.m.plan_entry(files, "DAILY_REPORTS", "y.json", "same", 10)
        self.assertEqual(action, "upload")

    def test_dedupe_can_be_disabled(self):
        files = {"BACKUP:x.json": {"sha256": "same", "drive_id": "d1", "role": "BACKUP", "version": 1}}
        action, _ = self.m.plan_entry(files, "BACKUP", "y.json", "same", 10, dedupe_content=False)
        self.assertEqual(action, "upload")

    def test_secret_scan(self):
        m = self.m
        with tempfile.NamedTemporaryFile("wb", suffix=".json", delete=False) as f:
            f.write(b'{"bot_token": "123456789:ABCdef"}')
            p = f.name
        try:
            self.assertIn("telegram_bot_token", m.scan_secrets(p))
        finally:
            os.remove(p)
        with tempfile.NamedTemporaryFile("wb", suffix=".json", delete=False) as f:
            f.write(b'{"note": "clean"}')
            p = f.name
        try:
            self.assertEqual(m.scan_secrets(p), [])
        finally:
            os.remove(p)


class Harness(unittest.TestCase):
    """run() 전체를 임시 작업공간에서 돌리는 통합 테스트."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.m = load_module()
        self.m.STATE_DIR = os.path.join(self.tmp, "state")
        self.m.VERIFY_DIR = os.path.join(self.tmp, "verify")
        self.m.SPEC_PATH = os.path.join(self.tmp, "spec.json")
        os.makedirs(self.m.STATE_DIR, exist_ok=True)
        self.src = os.path.join(self.tmp, "src")
        os.makedirs(self.src)
        self.f1 = os.path.join(self.src, "daily_auto_preview_20261202.md")
        self.f2 = os.path.join(self.src, "daily_auto_preview_20261202.json")
        with open(self.f1, "w", encoding="utf-8") as f:
            f.write("# report\n" + "x" * 100)
        with open(self.f2, "w", encoding="utf-8") as f:
            f.write('{"ok": true}')
        spec = {"version": 1, "targets": {"DAILY_REPORTS": [self.f1, self.f2]}}
        with open(self.m.SPEC_PATH, "w", encoding="utf-8") as f:
            json.dump(spec, f)

    def _args(self, **kw):
        class A:
            run = True
            dry_run = False
            status = False
            verify_download = True
            only = None
            date = "20261202"
            budget_s = 60
            no_content_dedupe = False
            upload_manifest = False
            force_manifest = False
        a = A()
        for k, v in kw.items():
            setattr(a, k, v)
        return a

    def test_upload_verify_and_second_run_skips(self):
        fake = FakeDrive()
        self.m.GogDrive = lambda *a, **k: fake
        rc = self.m.run(self._args())
        self.assertEqual(rc, 0)
        self.assertEqual(len(fake.uploads), 2)
        st = self.m.load_state()
        self.assertEqual(len(st["files"]), 2)
        self.assertTrue(all(v["verified"] for v in st["files"].values()))
        # 두 번째 실행: 해시 동일 → 전송 0
        rc2 = self.m.run(self._args())
        self.assertEqual(rc2, 0)
        self.assertEqual(len(fake.uploads), 2, "변경 없는 파일은 다시 올리지 않는다")

    def test_hash_mismatch_marks_failure_and_does_not_record(self):
        fake = FakeDrive(corrupt=True)
        self.m.GogDrive = lambda *a, **k: fake
        rc = self.m.run(self._args())
        self.assertEqual(rc, 2)
        st = self.m.load_state()
        self.assertEqual(st["files"], {}, "검증 실패 파일은 state 에 확정 기록하지 않는다")
        statuses = [r["status"] for r in st["runs"][-1]["results"]]
        self.assertIn("hash_mismatch", statuses)

    def test_budget_defers_and_resumes(self):
        fake = FakeDrive()
        self.m.GogDrive = lambda *a, **k: fake
        rc = self.m.run(self._args(budget_s=-1))   # 즉시 예산 초과
        self.assertEqual(rc, 3)
        st = self.m.load_state()
        self.assertGreaterEqual(len(st["checkpoint"]["remaining"]), 1)
        self.assertEqual(fake.uploads, [])
        # 이어받기: 예산 충분 → 전부 업로드
        rc2 = self.m.run(self._args())
        self.assertEqual(rc2, 0)
        self.assertEqual(len(fake.uploads), 2)

    def test_changed_content_uploads_new_version(self):
        fake = FakeDrive()
        self.m.GogDrive = lambda *a, **k: fake
        self.m.run(self._args())
        with open(self.f1, "w", encoding="utf-8") as f:
            f.write("# report v2\n" + "y" * 120)
        rc = self.m.run(self._args())
        self.assertEqual(rc, 0)
        self.assertEqual(len(fake.uploads), 3)
        names = [u["name"] for u in fake.uploads]
        self.assertIn("daily_auto_preview_20261202_v2.md", names)
        st = self.m.load_state()
        self.assertEqual(st["files"]["DAILY_REPORTS:daily_auto_preview_20261202.md"]["version"], 2)

    def test_secret_file_not_uploaded(self):
        with open(os.path.join(self.src, "secret.json"), "w", encoding="utf-8") as f:
            f.write('{"bot_token": "123456789:AAsecret"}')
        spec = {"version": 1, "targets": {"DAILY_REPORTS": [os.path.join(self.src, "secret.json")]}}
        with open(self.m.SPEC_PATH, "w", encoding="utf-8") as f:
            json.dump(spec, f)
        fake = FakeDrive()
        self.m.GogDrive = lambda *a, **k: fake
        rc = self.m.run(self._args())
        self.assertEqual(rc, 0)
        self.assertEqual(fake.uploads, [])
        st = self.m.load_state()
        self.assertEqual(st["runs"][-1]["results"][0]["status"], "secret_skip")

    def test_dry_run_uploads_nothing(self):
        fake = FakeDrive()
        self.m.GogDrive = lambda *a, **k: fake
        rc = self.m.run(self._args(dry_run=True))
        self.assertEqual(rc, 0)
        self.assertEqual(fake.uploads, [])
        self.assertFalse(os.path.exists(self.m.state_path()))


if __name__ == "__main__":
    unittest.main(verbosity=2)
