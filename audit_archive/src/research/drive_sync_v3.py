#!/usr/bin/env python3
"""research/drive_sync_v3.py — 공동 Google Drive 결정론적 증분 공유·백업 (AI 호출 0)

목적(지시서 v3.0 10·11항):
  - 04시 종합 보고서를 `DAILY_REPORTS`에 자동 업로드
  - 연구 코드·공식 계보·검증 원장·연구 상태·체크포인트를 허용 범위에서 증분 백업
  - 성공 판정은 업로드가 아니라 **다시 내려받아 SHA-256 일치**까지 확인했을 때만
  - 해시 기반 변경 감지 · 중복 제거 · 증분 전송 · 체크포인트 · 제한 재시도

경계:
  - 비밀값(bot_token·chat_id·API 키·비밀번호)·개인정보·원시 DB/시세·모델 가중치 원본은
    스펙에서 제외하고, 파일 내용에 비밀 패턴이 보이면 업로드를 건너뛴다(`secret_pattern`).
  - 원격 파일을 삭제·덮어쓰지 않는다. 내용이 바뀌면 `_v2` 파일로 새로 올리고 이전 버전은 남긴다.
  - AI 호출 0. `gog` CLI만 쓴다.

사용:
  python3 research/drive_sync_v3.py --dry-run                     # 계획만(업로드 0)
  python3 research/drive_sync_v3.py --run --verify-download       # 실제 증분 전송 + 다운로드 해시 검증
  python3 research/drive_sync_v3.py --run --only DAILY_REPORTS --date 20261202
  python3 research/drive_sync_v3.py --status                      # 마지막 실행 상태

종료 코드:
  0 완료(스킵 포함) · 2 업로드/검증 실패 · 3 예산 초과로 체크포인트 저장(다음 회차 이어받기)
  4 대상 파일 없음(보고서 미생성 등) 또는 gog/폴더 확인 불가 · 1 사용법 오류
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone, timedelta

KST = timezone(timedelta(hours=9))
ACCOUNT = "<EMAIL_REDACTED>"
ROOT_FOLDER = "1ZHTMF7NHA4FBiGyuQntvBNQX0oYpxr4D"
STATE_DIR = "research/.drive_sync_v3/state"
VERIFY_DIR = "research/.drive_sync_v3/verify"
SPEC_PATH = "research/.drive_sync_v3/spec.json"
DEFAULT_BUDGET_S = 240
MAX_RETRY = 2

FOLDERS = {
    "GPT": "1f__av99jqiPm74XpM8niNQqGh6Yb3soL",
    "PICKLE": "1q7Vm4bAJ0hyU1kmzLjj5E2MTe-xCFcRn",
    "CODEX": "1l_xFfuRiGk_iJZVfuzeYawbuOoAEGyA5",
    "SHARED": "1TSUAqzpGJ_bvyII1JQtXqkHMTpfYZ0UI",
    "VALIDATION": "1mtJ5J3qEqPoIfhi_zXxMflkPHhysLU1I",
    "DAILY_REPORTS": "1tYN_lAyx3VhN8AKGTbUvUc-b2W-mIOtB",
    "BACKUP": "1kAWQOg9HtOCY54EYj0XX_eQQUB7z5Wyw",
    "MANIFEST": "176OFNjchScCn7MPVLQprExpPWLIm8cqI",
    "GUIDE": "19Fm1cgx3zRPvoK6y33JG8aVj4LKUqNk_",
}

# 기본 스펙: 키 = 역할, 값 = 글롭 목록. {date} 는 --date(기본 오늘 KST)로 치환된다.
DEFAULT_SPEC = {
    "version": 1,
    "note": "역할별 증분 공유 대상. 원시 DB·시세·모델 가중치·비밀값은 넣지 않는다.",
    "targets": {
        "DAILY_REPORTS": [
            "research/reports/daily_auto_preview_{date}.md",
            "research/evaluation_summaries/daily_auto_preview_{date}.json",
        ],
        "BACKUP": [
            "research/evaluation_summaries/forecast_eval_latest.json",
            "research/evaluation_summaries/three_market_expected_upside_latest.json",
            "research/evaluation_summaries/scan_coverage_latest.json",
            "research/.p118/finalists.json",
            "scheduled-actions/🌟-3시장-일봉-스윙-통합-shadow/state/swing_shadow.json",
            "scheduled-actions/🕒-kr-시간봉-스윙-shadow/state/kr_1h_swing_shadow.json",
        ],
        "MANIFEST": [
            "research/reports/master_asset_export_20261202.md",
            "research/evaluation_summaries/master_asset_manifest_20261202.json",
        ],
    },
}

SECRET_PATTERNS = [
    (re.compile(rb"bot[_-]?token['\"]?\s*[:=]\s*['\"]?\d{6,}:"), "telegram_bot_token"),
    (re.compile(rb"chat[_-]?id['\"]?\s*[:=]\s*['\"]?-?\d{7,}"), "telegram_chat_id"),
    (re.compile(rb"AKIA[0-9A-Z]{16}"), "aws_access_key"),
    (re.compile(rb"-----BEGIN [A-Z ]*PRIVATE KEY-----"), "private_key"),
    (re.compile(rb"sk-[A-Za-z0-9]{20,}"), "openai_api_key"),
    (re.compile(rb"ghp_[A-Za-z0-9]{30,}"), "github_token"),
    (re.compile(rb"xox[baprs]-[A-Za-z0-9-]{10,}"), "slack_token"),
]


# ---------------------------------------------------------------- 순수 함수
def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def scan_secrets(path: str) -> list[str]:
    with open(path, "rb") as f:
        data = f.read()
    return [name for rx, name in SECRET_PATTERNS if rx.search(data)]


def entry_key(role: str, name: str) -> str:
    return f"{role}:{name}"


def plan_entry(files: dict, role: str, name: str, sha: str, size: int,
               dedupe_content: bool = True):
    """한 파일의 처리 방침을 정한다(순수 함수 · 네트워크 없음).

    반환: (action, detail)
      upload            처음 올림
      upload_version    같은 이름의 내용이 바뀜 → v{n} 으로 새로 올림(이전 버전 보존)
      skip_unchanged    해시 동일 → 전송 안 함
      dedupe_skip       같은 역할에 같은 해시 파일이 다른 이름으로 이미 있음 → 전송 안 함
    """
    key = entry_key(role, name)
    prev = files.get(key)
    if prev and prev.get("sha256") == sha and prev.get("drive_id"):
        return "skip_unchanged", {"drive_id": prev["drive_id"], "version": prev.get("version", 1)}
    if dedupe_content:
        for k, v in files.items():
            if k == key:
                continue
            if v.get("sha256") == sha and v.get("drive_id") and v.get("role") == role:
                return "dedupe_skip", {"dup_of": k, "drive_id": v["drive_id"]}
    if prev:
        return "upload_version", {"version": int(prev.get("version", 1)) + 1,
                                  "supersedes": prev.get("drive_id")}
    return "upload", {"version": 1}


def versioned_name(name: str, version: int) -> str:
    """v2 이상이면 확장자 앞에 `_v{n}` 을 붙인다(같은 내용이 아니면 이전 버전 보존)."""
    if version <= 1:
        return name
    stem, ext = os.path.splitext(name)
    return f"{stem}_v{version}{ext}"


def state_path() -> str:
    return os.path.join(STATE_DIR, "state.json")


def load_state() -> dict:
    p = state_path()
    if not os.path.exists(p):
        return {"version": 1, "files": {}, "runs": [], "checkpoint": None}
    with open(p, encoding="utf-8") as f:
        st = json.load(f)
    st.setdefault("files", {})
    st.setdefault("runs", [])
    return st


def save_state(state: dict) -> None:
    os.makedirs(STATE_DIR, exist_ok=True)
    p = state_path()
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=1, sort_keys=True)
        f.write("\n")
    os.replace(tmp, p)


def load_spec() -> dict:
    if os.path.exists(SPEC_PATH):
        with open(SPEC_PATH, encoding="utf-8") as f:
            return json.load(f)
    return DEFAULT_SPEC


def save_spec(spec: dict) -> None:
    os.makedirs(os.path.dirname(SPEC_PATH), exist_ok=True)
    with open(SPEC_PATH, "w", encoding="utf-8") as f:
        json.dump(spec, f, ensure_ascii=False, indent=2)
        f.write("\n")


# ---------------------------------------------------------------- gog 어댑터
class GogDrive:
    """`gog drive` CLI 래퍼. 테스트에서는 같은 인터페이스의 가짜 객체를 넣는다."""

    def __init__(self, account: str = ACCOUNT, runner=None):
        self.account = account
        self._runner = runner or self._subprocess_runner

    @staticmethod
    def _subprocess_runner(args: list[str], timeout: int = 240):
        cp = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
        return cp.returncode, cp.stdout, cp.stderr

    @staticmethod
    def _parse_json(out: str) -> dict:
        out = (out or "").strip()
        i = out.find("{")
        if i < 0:
            raise ValueError("no json in gog output")
        try:
            return json.loads(out[i:])
        except json.JSONDecodeError:
            m = re.search(r'"id"\s*:\s*"([^"]+)"', out)
            if m:
                return {"ok": True, "data": {"file": {"id": m.group(1)}}}
            raise

    def upload(self, path: str, folder_id: str, name: str | None = None) -> dict:
        args = ["gog", "drive", "upload", path, "--parent", folder_id,
                "--account", self.account, "--convert=false"]
        if name:
            args += ["--name", name]
        rc, out, err = self._runner(args)
        if rc != 0:
            raise RuntimeError(f"upload rc={rc} err={err.strip()[:300]}")
        d = self._parse_json(out)
        if not d.get("ok"):
            raise RuntimeError(f"upload not ok: {str(d)[:300]}")
        f = d["data"]["file"]
        return {"drive_id": f.get("id"), "size": int(f.get("size") or 0),
                "webViewLink": f.get("webViewLink"), "mimeType": f.get("mimeType")}

    def download(self, drive_id: str, out_path: str) -> dict:
        os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
        args = ["gog", "drive", "download", drive_id, "--out", out_path,
                "--account", self.account]
        rc, out, err = self._runner(args)
        if rc != 0:
            raise RuntimeError(f"download rc={rc} err={err.strip()[:300]}")
        if not os.path.exists(out_path):
            raise RuntimeError("download produced no file")
        return {"path": out_path, "size": os.path.getsize(out_path)}


# ---------------------------------------------------------------- 실행
def expand_targets(spec: dict, date: str, only: str | None):
    """(대상 목록, 빈 패턴 목록) 을 돌려준다. 빈 패턴 = 그 역할의 파일이 아예 없다."""
    import glob as _glob
    out, missing = [], []
    for role, patterns in spec.get("targets", {}).items():
        if only and role != only:
            continue
        for pat in patterns:
            hits = [p for p in sorted(_glob.glob(pat.replace("{date}", date))) if os.path.isfile(p)]
            if not hits:
                missing.append({"role": role, "pattern": pat.replace("{date}", date)})
            for p in hits:
                out.append((role, p))
    return out, missing


def run(args) -> int:
    date = args.date or datetime.now(KST).strftime("%Y%m%d")
    spec = load_spec()
    if not os.path.exists(SPEC_PATH):
        save_spec(spec)
    state = load_state()
    files = state["files"]
    started = time.time()
    run_id = datetime.now(KST).strftime("%Y%m%dT%H%M%S") + f"-{int(started) % 1000:03d}"

    targets, missing_patterns = expand_targets(spec, date, args.only)
    if not targets:
        print(json.dumps({"ok": False, "reason": "no_targets", "date": date,
                          "only": args.only,
                          "hint": "해당 날짜의 보고서/백업 파일이 없다. 보고서 생성 여부를 확인하고 실패로 기록하라."},
                         ensure_ascii=False, indent=1))
        return 4
    results = []
    deferred = []
    drive = GogDrive()
    counters = {"upload": 0, "upload_version": 0, "skip_unchanged": 0,
                "dedupe_skip": 0, "verified": 0, "hash_mismatch": 0, "failed": 0,
                "secret_skip": 0}

    state["checkpoint"] = {"run_id": run_id, "started_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
                           "phase": "plan", "remaining": [entry_key(r, os.path.basename(p)) for r, p in targets]}

    for idx, (role, path) in enumerate(targets):
        name = os.path.basename(path)
        key = entry_key(role, name)
        if args.only and role != args.only:
            continue
        # 예산: 이미 끝난 항목은 계속, 남은 항목은 체크포인트로 넘긴다
        if time.time() - started > args.budget_s:
            deferred = [entry_key(r, os.path.basename(p)) for r, p in targets[idx:]]
            state["checkpoint"].update({"phase": "budget_deferred", "remaining": deferred})
            save_state(state)
            break

        sha = sha256_file(path)
        size = os.path.getsize(path)
        hits = scan_secrets(path)
        if hits:
            counters["secret_skip"] += 1
            results.append({"role": role, "name": name, "status": "secret_skip",
                            "patterns": hits})
            state["checkpoint"]["remaining"] = state["checkpoint"]["remaining"][1:]
            continue

        action, detail = plan_entry(files, role, name, sha, size,
                                    dedupe_content=not args.no_content_dedupe)
        rec = {"role": role, "name": name, "local_path": path, "sha256": sha,
               "bytes": size, "action": action, "at_kst": datetime.now(KST).isoformat(timespec="seconds")}

        if action in ("skip_unchanged", "dedupe_skip"):
            counters[action] += 1
            rec["drive_id"] = detail.get("drive_id")
            if action == "dedupe_skip":
                rec["dup_of"] = detail.get("dup_of")
            results.append(rec)
            state["checkpoint"]["remaining"] = state["checkpoint"]["remaining"][1:]
            if args.dry_run:
                continue
            save_state(state)
            continue

        if args.dry_run:
            rec["status"] = "planned"
            rec["planned_name"] = versioned_name(name, detail.get("version", 1))
            results.append(rec)
            continue

        upload_name = versioned_name(name, detail.get("version", 1))
        folder_id = FOLDERS[role]
        last_err = None
        for attempt in range(1, MAX_RETRY + 1):
            try:
                up = drive.upload(path, folder_id, name=upload_name)
                rec.update({"drive_id": up["drive_id"], "remote_name": upload_name,
                            "webViewLink": up.get("webViewLink"),
                            "remote_bytes": up.get("size"), "attempt": attempt})
                last_err = None
                break
            except Exception as e:  # noqa: BLE001 - 재시도 경계
                last_err = str(e)
                time.sleep(min(2 * attempt, 5))
        if last_err:
            rec["status"] = "failed"
            rec["error"] = last_err
            counters["failed"] += 1
            results.append(rec)
            state["checkpoint"]["remaining"] = state["checkpoint"]["remaining"][1:]
            save_state(state)
            continue

        counters[action] += 1
        rec["status"] = "uploaded"

        if args.verify_download:
            vpath = os.path.join(VERIFY_DIR, f"dl_{run_id[:15]}_{upload_name}")
            ok = False
            for attempt in range(1, MAX_RETRY + 1):
                try:
                    drive.download(rec["drive_id"], vpath)
                    got = sha256_file(vpath)
                    if got == sha:
                        ok = True
                        break
                    rec["download_sha256"] = got
                except Exception as e:  # noqa: BLE001
                    rec["verify_error"] = str(e)
                time.sleep(min(2 * attempt, 5))
            rec["verified"] = ok
            if ok:
                counters["verified"] += 1
                rec["status"] = "uploaded_verified"
            else:
                counters["hash_mismatch"] += 1
                rec["status"] = "hash_mismatch"
            try:
                os.remove(vpath)
            except OSError:
                pass

        if rec.get("status") in ("uploaded", "uploaded_verified"):
            files[key] = {k: rec.get(k) for k in
                          ("role", "drive_id", "remote_name", "sha256", "bytes",
                           "version", "verified", "webViewLink", "at_kst")}
            files[key]["version"] = detail.get("version", 1)
        results.append(rec)
        state["checkpoint"]["remaining"] = state["checkpoint"]["remaining"][1:]
        save_state(state)  # 항목마다 체크포인트(중간 종료 시 이어받기)

    counters["total"] = len(targets)
    ran = {"run_id": run_id, "started_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "date": date, "mode": "dry_run" if args.dry_run else "run",
           "verify_download": bool(args.verify_download),
           "elapsed_s": round(time.time() - started, 1),
           "counters": counters, "results": results, "deferred": deferred}
    state["runs"] = (state["runs"] + [ran])[-30:]
    if not args.dry_run:
        state["checkpoint"] = {"run_id": run_id, "phase": "done" if not deferred else "budget_deferred",
                               "remaining": deferred}
        state["last_run"] = {k: ran[k] for k in ("run_id", "started_at_kst", "date",
                                                 "verify_download", "counters", "deferred")}
        save_state(state)

    manifest = build_manifest(state, ran, date)
    changed = counters["upload"] + counters["upload_version"]
    if not args.dry_run and args.upload_manifest and (changed or getattr(args, "force_manifest", False)):
        try:
            mp = os.path.join(STATE_DIR, f"drive_sync_manifest_{date}.json")
            with open(mp, "w", encoding="utf-8") as f:
                json.dump(manifest, f, ensure_ascii=False, indent=1)
            up = drive.upload(mp, FOLDERS["MANIFEST"], name=f"drive_sync_manifest_{date}.json")
            manifest["uploaded"] = {"drive_id": up["drive_id"], "webViewLink": up.get("webViewLink"),
                                    "bytes": up.get("size")}
            with open(mp, "w", encoding="utf-8") as f:
                json.dump(manifest, f, ensure_ascii=False, indent=1)
        except Exception as e:  # noqa: BLE001
            manifest["uploaded"] = {"error": str(e)}

    ran["missing_patterns"] = missing_patterns
    if missing_patterns:
        print(json.dumps({"ok": False, "reason": "missing_targets", "missing": missing_patterns,
                          "run": ran, "deferred": deferred,
                          "manifest": manifest.get("uploaded"),
                          "hint": "이 역할의 원본 파일이 없다. 보고서 생성 여부를 확인하고 실패로 기록하라."},
                         ensure_ascii=False, indent=1))
        return 2
    print(json.dumps({"ok": counters["failed"] == 0 and counters["hash_mismatch"] == 0,
                      "run": ran, "deferred": deferred,
                      "manifest": manifest.get("uploaded")}, ensure_ascii=False, indent=1))

    if deferred:
        return 3
    if counters["failed"] or counters["hash_mismatch"]:
        return 2
    return 0


def build_manifest(state: dict, ran: dict, date: str) -> dict:
    files = []
    for key, v in sorted(state["files"].items()):
        files.append({
            "key": key, "role": v.get("role"), "name": v.get("remote_name") or key.split(":", 1)[-1],
            "drive_id": v.get("drive_id"),
            "url": v.get("webViewLink") or (f"https://drive.google.com/file/d/{v.get('drive_id')}/view"
                                            if v.get("drive_id") else None),
            "sha256": v.get("sha256"), "bytes": v.get("bytes"),
            "version": v.get("version"), "verified": v.get("verified"),
            "uploaded_at_kst": v.get("at_kst"),
        })
    return {
        "kind": "DRIVE_SYNC_MANIFEST",
        "version": 1,
        "generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
        "date": date,
        "root_folder_id": ROOT_FOLDER,
        "folders": FOLDERS,
        "run": {"run_id": ran["run_id"], "mode": ran["mode"], "counters": ran["counters"],
                "verify_download": ran["verify_download"]},
        "files": files,
        "notes": ["해시는 로컬 원본 기준 SHA-256", "verified=true 는 업로드 후 재다운로드 해시 일치",
                  "원시 DB·시세·모델 가중치·비밀값은 대상 아님"],
    }


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Google Drive 증분 공유·백업 (AI 호출 0)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--run", action="store_true", help="실제 전송")
    g.add_argument("--dry-run", action="store_true", help="계획만 출력(전송 0)")
    g.add_argument("--status", action="store_true", help="마지막 실행 상태만 출력")
    ap.add_argument("--verify-download", action="store_true", help="업로드 후 재다운로드 SHA-256 검증")
    ap.add_argument("--only", default=None, help="역할 하나만(예: DAILY_REPORTS)")
    ap.add_argument("--date", default=None, help="{date} 치환값(YYYYMMDD, 기본 오늘 KST)")
    ap.add_argument("--budget-s", type=int, default=DEFAULT_BUDGET_S, help="이 회차 예산(초)")
    ap.add_argument("--no-content-dedupe", action="store_true", help="내용 중복 제거 끄기")
    ap.add_argument("--upload-manifest", dest="upload_manifest", action="store_true", default=True)
    ap.add_argument("--no-upload-manifest", dest="upload_manifest", action="store_false")
    ap.add_argument("--force-manifest", action="store_true", help="변경 0건이어도 MANIFEST 를 올림")
    args = ap.parse_args(argv)

    if args.status:
        st = load_state()
        print(json.dumps({"last_run": st.get("last_run"), "checkpoint": st.get("checkpoint"),
                          "tracked_files": len(st["files"]),
                          "state_path": state_path()}, ensure_ascii=False, indent=1))
        return 0
    if not (args.run or args.dry_run):
        ap.print_help()
        return 1
    if args.run and not args.dry_run:
        args.dry_run = False
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
