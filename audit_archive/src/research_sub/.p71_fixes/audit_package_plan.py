#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제71차 4항 — 비공개 감사자료 제공 **방안 검토**(패키징 계획 + 비밀정보 스캔).

아무것도 외부로 보내지 않는다(업로드·push·메일 0). 포함 대상/배제 대상, 크기, 비밀정보 스캔 결과,
SHA-256 매니페스트, 전달 3안과 권장안만 산출한다.

실행: python3 research/.p71_fixes/audit_package_plan.py
산출: research/.p71_fixes/logs/audit_package_plan.json
"""
import hashlib
import json
import re
import sys
from pathlib import Path

ROOT = Path("<WORKSPACE>/research")
sys.path.insert(0, str(ROOT))
import p70_track_b_common as C      # noqa: E402

# 포함(화이트리스트) — 개인정보·계정키·인증정보가 없는 산출물만
INCLUDE = [
    ("ledger", ROOT / ".p70_track_b" / "p70_multimarket_ledger.db", "원장 DB(예측·상태·결과·영수증·회차)"),
    ("state_manifest", ROOT / ".p70_track_b" / "state", "상태 캐시(세대별 5분 격자 3시장)"),
    ("model", ROOT / ".p69_track_b" / "mm" / "models_purged", "사전학습 모델(고정)"),
    ("code", ROOT, "p70/p71 코드 스냅샷(p70_track_b_*·p71_ledger_ext·검증 스크립트)"),
    ("diffs", ROOT / ".p71_fixes" / "diffs", "제71차 수정 unified diff"),
    ("verify", ROOT / "test_results", "검증 JSON(p69~p71)"),
    ("report", ROOT / "reports", "보고서·백데이터"),
]
# 배제(하드 차단) — 어떤 경우에도 패키지에 넣지 않는다
EXCLUDE_PATTERNS = [
    "*.telegram_config.json", ".telegram_config.json", "*dashboard_pat*", "*.env", "*.pem", "*.key",
    "*id_rsa*", "*.p12", "*.kdbx", "USER.md", "SOUL.md", "MEMORY.md", "*.log.secret",
]
SECRET_RE = {
    "telegram_bot_token": re.compile(r"\b\d{8,10}:[A-Za-z0-9_-]{35}\b"),
    "github_token": re.compile(r"\b(ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b"),
    "slack_token": re.compile(r"\bxox[abpr]-[A-Za-z0-9-]{10,}\b"),
    "aws_key": re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    "openai_key": re.compile(r"\bsk-[A-Za-z0-9]{20,}\b"),
    "private_key_block": re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----"),
    "korean_phone": re.compile(r"\b01[016789]-?\d{3,4}-?\d{4}\b"),
    "email": re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]{2,}\b"),
}


def sha(p, chunk=1 << 20):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        while True:
            b = f.read(chunk)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def iter_code_files():
    for p in sorted(ROOT.glob("p7[01]_*.py")):
        yield p
    for p in sorted(ROOT.glob("p69_track_b_*common*.py")):
        yield p


def main():
    out = {"at": C.now_kst(), "policy": {
        "include": [{"kind": k, "path": str(p).replace("<WORKSPACE>/", ""), "desc": d}
                    for k, p, d in INCLUDE],
        "exclude_globs": EXCLUDE_PATTERNS,
        "rules": ["개인정보(이름·전화·생년월일·위치)·계정키·인증정보(토큰·쿠키·세션) **불포함**",
                  "운영 수집기 코드는 포함하지 않고 경로·스키마만 문서로 제공",
                  "전달은 사용자의 결정(업로드·메일·push 자동 실행 0)"]},
        "items": {}, "secret_scan": {}, "excluded_present": []}

    # 1) 원장
    led = ROOT / ".p70_track_b" / "p70_multimarket_ledger.db"
    out["items"]["ledger"] = {"path": str(led).replace("<WORKSPACE>/", ""), "bytes": led.stat().st_size,
                              "sha256": sha(led)}
    # 2) 상태 캐시
    st = ROOT / ".p70_track_b" / "state"
    tot = sum(p.stat().st_size for p in st.rglob("*") if p.is_file())
    out["items"]["state_cache"] = {"path": str(st).replace("<WORKSPACE>/", ""), "bytes": tot,
                                   "files": sum(1 for p in st.rglob("*") if p.is_file()),
                                   "markets": {mk: {"bytes": sum(p.stat().st_size for p in (st / mk).rglob("*")
                                                                 if p.is_file()),
                                                    "generation": ((C.jload(st / mk / "manifest.json") or {})
                                                                   .get("generation"))}
                                               for mk in C.MARKETS}}
    # 3) 모델
    mm = ROOT / ".p69_track_b" / "mm" / "models_purged"
    out["items"]["model"] = {"path": str(mm).replace("<WORKSPACE>/", ""),
                             "bytes": (sum(p.stat().st_size for p in mm.rglob("*") if p.is_file())
                                       if mm.exists() else 0),
                             "files": ([p.name for p in mm.iterdir()] if mm.exists() else [])}
    # 4) 코드·diff·검증·보고서
    code = list(iter_code_files())
    out["items"]["code"] = {"n": len(code), "bytes": sum(p.stat().st_size for p in code),
                            "files": {str(p).replace("<WORKSPACE>/", ""): sha(p) for p in code}}
    d = ROOT / ".p71_fixes" / "diffs"
    out["items"]["diffs"] = {"files": {p.name: {"bytes": p.stat().st_size, "sha256": sha(p)}
                                       for p in sorted(d.glob("*.diff"))}}
    v = ROOT / "test_results"
    out["items"]["verify"] = {"files": {p.name: sha(p) for p in sorted(v.glob("verify_p7*.json"))}}

    # 5) 비밀정보 스캔(포함 예정 텍스트 파일 + 원장 DB 전 테이블 텍스트)
    hits = {}
    scanned = 0
    for p in list(code) + list(d.glob("*.diff")):
        try:
            txt = p.read_text(encoding="utf-8", errors="ignore")
        except Exception:                          # noqa: BLE001
            continue
        scanned += 1
        for name, rx in SECRET_RE.items():
            m = rx.findall(txt)
            if m:
                hits.setdefault(str(p).replace("<WORKSPACE>/", ""), []).append(
                    {"pattern": name, "count": len(m), "sample_masked": (m[0][:4] + "***")})
    out["secret_scan"]["text_files_scanned"] = scanned
    # 원장 DB 내 텍스트 컬럼도 스캔(토큰·전화·메일 유입 확인)
    db_hits = {}
    try:
        import sqlite3
        con = sqlite3.connect(f"file:{led}?mode=ro", uri=True)
        tabs = [r[0] for r in con.execute("select name from sqlite_master where type='table'")]
        cells = 0
        for t in tabs:
            cols = [r[1] for r in con.execute(f"pragma table_info({t})")]
            for c in cols:
                for (v,) in con.execute(f"select {c} from {t} where typeof({c})='text' limit 200000"):
                    cells += 1
                    s_ = str(v)
                    for name, rx in SECRET_RE.items():
                        if rx.search(s_):
                            db_hits.setdefault(t, []).append({"column": c, "pattern": name})
        con.close()
        out["secret_scan"]["db_text_cells_scanned"] = cells
    except Exception as e:                         # noqa: BLE001
        out["secret_scan"]["db_scan_error"] = str(e)[:200]
    out["secret_scan"]["db_hits"] = db_hits
    out["secret_scan"]["clean"] = (not hits) and (not db_hits)
    out["secret_scan"]["hits"] = hits

    # 6) 배제 대상이 실제로 서버에 존재하는지(패키지에서 반드시 빠져야 할 목록)
    for pat in EXCLUDE_PATTERNS:
        for p in ROOT.rglob(pat):
            if p.is_file():
                out["excluded_present"].append(str(p).replace("<WORKSPACE>/", ""))
    out["excluded_present"] = sorted(set(out["excluded_present"]))

    # 7) 패키지 예상 크기
    sub = ROOT / "evaluation_summaries"
    out["items"]["backdata"] = {"files": {p.name: p.stat().st_size for p in sorted(sub.glob("gpt_7*.json"))}}
    est = (out["items"]["ledger"]["bytes"] + out["items"]["state_cache"]["bytes"]
           + out["items"]["model"].get("bytes", 0) + out["items"]["code"]["bytes"])
    out["package"] = {"raw_bytes": est, "raw_mb": round(est / 1e6, 1),
                      "est_zip_mb": round(est / 1e6 * 0.35, 1),
                      "note": "npy·sqlite 는 압축률이 높아 대략 1/3 수준(실측 아님)"}

    out["options"] = [
        {"id": "A", "name": "비공개 GitHub 저장소(1회용)",
         "how": "`gh repo create <owner>/p71-audit-private --private` 후 위 화이트리스트만 push, 감사 종료 후 archive",
         "pros": "버전·SHA 고정, 재현 스크립트 실행 용이", "cons": "사용자 계정에 저장소가 남음(공개 전환 위험), push 실행은 사용자 승인 필요",
         "auto": False},
        {"id": "B", "name": "암호화 ZIP + SHA-256 매니페스트(권장)",
         "how": "`7z a -p<별도 채널 비밀번호> -mhe=on p71_audit.zip <화이트리스트>` → 사용자가 직접 전달",
         "pros": "외부 계정 흔적 0, 개인정보·키 미포함을 스캔으로 증명, 크기 ~%.0fMB" % round(est / 1e6 * 0.35, 1),
         "cons": "비밀번호 전달 채널을 따로 정해야 함", "auto": False},
        {"id": "C", "name": "해시 매니페스트 + 재현 스크립트만 공개",
         "how": "원장은 로컬 보관, `manifest.sha256`+스키마+`verify_p71.py` 만 전달 → GPT가 절차·기대값을 독립 실행",
         "pros": "데이터 반출 0", "cons": "GPT가 원장 전체를 직접 재계산할 수는 없음", "auto": False},
    ]
    out["recommendation"] = {
        "pick": "B", "reason": "원장 전체 재계산이 가능하면서(요구) 개인정보·계정키 반출 0(경계)을 동시에 만족. "
                              "자동 전송·push 없이 사용자가 전달 시점을 결정한다.",
        "must_scan": "패키징 직전 SECRET_RE 8종 + EXCLUDE_PATTERNS 재스캔, 히트 1건이라도 있으면 중단"}
    p = ROOT / ".p71_fixes" / "logs" / "audit_package_plan.json"
    p.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("package", "secret_scan", "excluded_present")},
                     ensure_ascii=False, indent=1)[:2500])
    print(f"→ {p}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
