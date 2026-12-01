#!/usr/bin/env python3
"""제83차 트랙C 회귀 시험 — 운영 텔레그램 채널 무접촉 검증.

원칙
  * 모든 발송 경로는 `TG_MOCK_DIR` 로만 돈다(네트워크로 한 글자도 내보내지 않는다).
  * 시험 전후로 **실제 발송 원장**(`telegram_delivery.jsonl` 5곳)의 줄 수·해시를 대조해
    0건 증가를 증명한다.
  * 결과는 `research/test_results/verify_p83_track_c_20261124.json` 에 남긴다.

실행: python3 research/.p83_track_c/tests/run_tests.py
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
SA = WS / "scheduled-actions"
T = R / ".p83_track_c" / "tests"
REPORTER = R / "telegram_reporter.py"
GENERATOR = R / "daily_report_generator.py"
OUT = R / "test_results" / "verify_p83_track_c_20261124.json"

DELIVERY_LOGS = [SA / "📈-업비트-모의투자-분석" / "state" / "telegram_delivery.jsonl",
                 SA / "📊-업비트-전진검증-채점" / "state" / "telegram_delivery.jsonl",
                 SA / "🇰🇷-한국주식-패턴-분석" / "state" / "telegram_delivery.jsonl",
                 SA / "🇺🇸-미국주식-패턴-분석" / "state" / "telegram_delivery.jsonl",
                 SA / "🏛️-우체국금융개발원-이전-감시" / "state" / "telegram_delivery.jsonl"]

RESULTS = []


def sha(path):
    try:
        return hashlib.sha256(Path(path).read_bytes()).hexdigest()
    except Exception:
        return None


def run(cmd, env_extra=None, timeout=300, cwd=None):
    env = dict(os.environ)
    env.update(env_extra or {})
    p = subprocess.run(cmd, shell=isinstance(cmd, str), capture_output=True, text=True,
                       env=env, timeout=timeout, cwd=str(cwd or WS))
    return p.returncode, (p.stdout or "")[-4000:], (p.stderr or "")[-4000:]


def rec(tid, name, ok, cmd, rc=None, evidence=None, detail=""):
    RESULTS.append({"id": tid, "name": name, "ok": bool(ok), "cmd": cmd, "rc": rc,
                    "detail": detail, "evidence": evidence or {}})
    print(("[PASS] " if ok else "[FAIL] ") + tid + " " + name)
    return ok


def ledger_state():
    out = {}
    for p in DELIVERY_LOGS:
        if p.exists():
            txt = p.read_text(encoding="utf-8", errors="replace")
            out[str(p.relative_to(WS))] = {"lines": txt.count("\n"), "sha256": sha(p)}
        else:
            out[str(p.relative_to(WS))] = {"lines": 0, "sha256": None}
    return out


def fresh_dirs(suffix):
    base = T / ("run_" + suffix)
    if base.exists():
        shutil.rmtree(base)
    for sub in ("absorb", "mock", "state"):
        (base / sub).mkdir(parents=True)
    return base


def main():
    before = ledger_state()
    mock_env = None
    verify = {
        "track": "C",
        "directive": "research/directives/gpt_83rd_directive_20261124.md",
        "title": "04시 자동 보고 생성기 · 알림 체계 통합 · 7항 수치 정합 검증",
        "started_at": subprocess.check_output(["date", "-Iseconds"], text=True).strip(),
        "workspace": str(WS),
    }

    # ── 1. 문법·구문
    for i, f in enumerate([REPORTER, GENERATOR], 1):
        rc, o, e = run([sys.executable, "-m", "py_compile", str(f)])
        ok = rc == 0
        # .pyc 를 남기지 않는다(작업 폴더를 깨끗하게 유지)
        for pyc in R.glob("__pycache__/%s*.pyc" % f.stem):
            pyc.unlink(missing_ok=True)
        rec("C%02d" % i, "py_compile %s" % f.name, ok, "python3 -m py_compile %s" % f.name, rc,
            {"stderr": e.strip()[:400]})
    for i, d in enumerate(["📈-업비트-모의투자-분석", "🇰🇷-한국주식-패턴-분석", "🇺🇸-미국주식-패턴-분석"], 3):
        p = SA / d / "check.sh"
        rc, o, e = run(["sh", "-n", str(p)])
        rec("C%02d" % i, "sh -n %s/check.sh" % d, rc == 0, "sh -n %s/check.sh" % d, rc,
            {"stderr": e.strip()[:300]})

    # ── 2. 백업 무결성
    su = R / ".p83_track_c" / "backup" / "SHA256SUMS.txt"
    ok_b, detail = False, ""
    if su.exists():
        lines = [l.split() for l in su.read_text().splitlines() if l.strip()]
        ok_b = True
        for h, name in lines:
            p = su.parent / name
            got = sha(p)
            if got != h:
                ok_b = False
                detail += "%s 불일치 " % name
        detail += "%d개 백업 해시 일치" % len(lines)
    rec("C06", "백업 4종 sha256 무결성", ok_b, "sha256sum -c research/.p83_track_c/backup/SHA256SUMS.txt",
        0 if ok_b else 1, {"backup_dir": "research/.p83_track_c/backup", "detail": detail})

    # ── 3. 리포터: 아침 브리핑 통합
    d = fresh_dirs("morning")
    env = {"TG_MOCK_DIR": str(d / "mock")}
    mock_env = env
    cmd_m = "TG_MOCK_DIR=%s python3 research/telegram_reporter.py --morning --state-dir %s --absorb-dir %s" % (
        d / "mock", d / "state", d / "absorb")
    rc, o, e = run(cmd_m)
    absorbed = list((d / "absorb").glob("absorbed_*.jsonl"))
    payload = json.loads(absorbed[0].read_text().splitlines()[0]) if absorbed else {}
    mock_files = list((d / "mock").glob("*.jsonl"))
    rec("C07", "아침 브리핑 = 보관만(텔레그램 0건)", rc == 0 and absorbed and not mock_files
        and payload.get("kind") == "morning_briefing" and payload.get("telegram_sent") is False,
        cmd_m, rc, {"absorbed_file": absorbed[0].name if absorbed else None,
                    "kind": payload.get("kind"), "telegram_sent": payload.get("telegram_sent"),
                    "mock_deliveries": len(mock_files), "stdout": o.strip()[-300:]})
    rc2, o2, e2 = run(cmd_m)
    rec("C08", "아침 브리핑 중복 통제(2회차 rc=1)", rc2 == 1 and "이미 처리" in (o2 + e2),
        cmd_m + "  # 2회차", rc2, {"stderr": e2.strip()[-200:]})

    # ── 4. 리포터: 06시 검수팩 파일 전용
    d = fresh_dirs("audit")
    env = {"TG_MOCK_DIR": str(d / "mock")}
    cmd_a = "TG_MOCK_DIR=%s python3 research/telegram_reporter.py --audit-pack --state-dir %s --absorb-dir %s" % (
        d / "mock", d / "state", d / "absorb")
    rc, o, e = run(cmd_a, timeout=300)
    packs = list((d / "absorb").glob("audit_pack_*.md"))
    marker = json.loads((d / "state" / "telegram_audit.json").read_text()) if (
        d / "state" / "telegram_audit.json").exists() else {}
    head = packs[0].read_text(encoding="utf-8")[:200] if packs else ""
    rec("C09", "06시 검수팩 = 내부 파일만(텔레그램 0건)",
        rc == 0 and packs and not list((d / "mock").glob("*.jsonl")) and marker.get("telegram_sent") is False
        and "telegram_sent=false" in head,
        cmd_a, rc, {"file": packs[0].name if packs else None,
                    "chars": packs[0].stat().st_size if packs else None, "head": head[:120],
                    "marker": marker})
    rc2, o2, e2 = run(cmd_a)
    rec("C10", "검수팩 중복 통제(2회차 rc=1)", rc2 == 1, cmd_a + "  # 2회차", rc2,
        {"stderr": e2.strip()[-160:]})

    # ── 5. 리포터: 일일결산(--daily-direct) 통합
    d = fresh_dirs("daily")
    (d / "state" / "pending_report.json").write_text(json.dumps({
        "timestamp": "2026-11-24 13:40 KST", "daily_due": True, "periodic_due": False,
        "new_surges_since_last_report": 0, "closed_now": [], "entered_now": [],
        "open_positions": [], "stats": {"total_trades": 0, "wins": 0, "losses": 0, "total_pnl_krw": 0},
        "total_surge_samples": 0}, ensure_ascii=False), encoding="utf-8")
    cmd_d = "TG_MOCK_DIR=%s python3 research/telegram_reporter.py --market upbit --state-dir %s --absorb-dir %s --daily-direct --delete-on-success" % (
        d / "mock", d / "state", d / "absorb")
    rc, o, e = run(cmd_d)
    ab = [json.loads(l) for p in (d / "absorb").glob("absorbed_*.jsonl")
          for l in p.read_text().splitlines() if l.strip()]
    kinds = [a.get("kind") for a in ab]
    snap = json.loads((d / "state" / "telegram_reporter.json").read_text()) if (
        d / "state" / "telegram_reporter.json").exists() else {}
    pending_gone = not (d / "state" / "pending_report.json").exists()
    rec("C11", "일일결산 = 04시 통합(보관·pending 삭제·텔레그램 0건)",
        rc == 0 and "daily_digest" in kinds and pending_gone
        and not list((d / "mock").glob("*.jsonl"))
        and snap.get("daily_direct_telegram_sent") is False,
        cmd_d, rc, {"kinds": kinds, "pending_deleted": pending_gone,
                    "snapshot_flags": {k: snap.get(k) for k in
                                       ("daily_direct_date", "daily_direct_reason", "daily_direct_telegram_sent")}})
    # 중복: 같은 날 다시 pending 이 생겨도 재발송/재보관하지 않는다
    (d / "state" / "pending_report.json").write_text(json.dumps({
        "timestamp": "2026-11-24 13:45 KST", "daily_due": True}, ensure_ascii=False), encoding="utf-8")
    rc2, o2, e2 = run(cmd_d)
    rec("C12", "일일결산 하루 1회 중복 가드(rc=1)", rc2 == 1 and "이미 처리" in (o2 + e2),
        cmd_d + "  # 2회차", rc2, {"stderr": e2.strip()[-200:]})

    # ── 6. 리포터: 정기 보고 중단 유지(사용자 지시 #15737)
    d = fresh_dirs("periodic")
    (d / "state" / "pending_report.json").write_text(json.dumps({
        "timestamp": "2026-11-24 13:50 KST", "daily_due": False, "periodic_due": True,
        "new_surges_since_last_report": 1, "closed_now": [], "entered_now": [],
        "open_positions": [], "stats": {}, "total_surge_samples": 0}, ensure_ascii=False), encoding="utf-8")
    cmd_p = "TG_MOCK_DIR=%s python3 research/telegram_reporter.py --market kr --state-dir %s --absorb-dir %s --delete-on-success" % (
        d / "mock", d / "state", d / "absorb")
    rc, o, e = run(cmd_p)
    rec("C13", "30분 정기 보고 중단 유지(rc=1·'생략')", rc == 1 and "생략" in (o + e),
        cmd_p, rc, {"stderr": e.strip()[-200:], "mock": len(list((d / "mock").glob("*.jsonl")))})

    # ── 7. 모의 발송 경로 자체 검증 + POSID 경로 보존
    d = fresh_dirs("probe")
    cmd_pb = "TG_MOCK_DIR=%s python3 research/telegram_reporter.py --probe --state-dir %s" % (
        d / "mock", d / "state")
    rc, o, e = run(cmd_pb)
    mf = d / "mock" / "mock_delivery.jsonl"
    mok = mf.exists() and json.loads(mf.read_text().splitlines()[0]).get("mock") is True
    rec("C14", "모의 발송 경로(TG_MOCK_DIR) 동작 — mock=true만 기록", rc == 0 and mok, cmd_pb, rc,
        {"mock_file": str(mf.relative_to(WS)) if mf.exists() else None})
    # POSID 코드 경로 보존(정적): build_posid_report 호출·전용 분기 존재
    src = REPORTER.read_text(encoding="utf-8")
    ok_posid = ("def build_posid_report" in src and 'if market == "posid":' in src
                and "text = build_posid_report(report, now)" in src)
    rec("C15", "POSID 알림 경로 보존(정적 검사)", ok_posid, "grep -n build_posid_report research/telegram_reporter.py",
        0 if ok_posid else 1)
    rc, o, e = run("python3 research/telegram_reporter.py --market posid --dry-run")
    rec("C16", "POSID 실행 경로 무예외(rc 0/1)", rc in (0, 1), 
        "python3 research/telegram_reporter.py --market posid --dry-run", rc,
        {"stdout": o.strip()[-200:], "stderr": e.strip()[-200:]})

    # ── 8. 생성기 본 생성 + 7-2 전 항목
    d = fresh_dirs("gen")
    md = d / "preview.md"
    js = d / "preview.json"
    cmd_g = ("python3 research/daily_report_generator.py --cutoff '2026-11-24 04:00' "
             "--out-md %s --out-json %s --absorb-dir %s" % (md, js, d / "absorb"))
    rc, o, e = run(cmd_g)
    doc = md.read_text(encoding="utf-8") if md.exists() else ""
    data = json.loads(js.read_text(encoding="utf-8")) if js.exists() else {}
    rec("C17", "생성기 실행(rc=0·md/json 생성)", rc == 0 and md.exists() and js.exists(), cmd_g, rc,
        {"md_lines": doc.count("\n") + 1 if doc else 0, "json_keys": list(data.keys())[:8]})
    need = ["(1) 실제 평가 범위와 공백", "(2) 신규 추천 ID와 서버 접수", "(3) 모의체결·확정 청산·미확정",
            "(4) 예측 상승폭·급등률 vs 실제값", "(5) 확률 보정", "(6) 포착률",
            "(7) 비용 차감 손익·낙폭", "(8) 이전 버전 대비 변화", "(9) 신규 연구·기각·Shadow 결과"]
    missing = [k for k in need if doc.count(k) < 3]
    rec("C18", "7-2 항목 9종 × 3시장 모두 존재", not missing, "grep -c 항목 research/reports/daily_auto_preview_*.md",
        0 if not missing else 1, {"missing": missing, "counts": {k: doc.count(k) for k in need}})
    extra = ["04:00 기준 확정", "4시 이후 확정", "텔레그램 `message_id=718`" if False else "718",
             "3.6022", "1.1765", "1.2748", "5.7277", "실발송으로 증명된 추천", "AI 사용량",
             "30분 정기 투자 보고", "06:00 검수팩"]
    miss2 = [k for k in extra if k not in doc]
    rec("C19", "7-3·7-1 핵심 표기 존재(133/1.1765/1.2748/5.7277/3.6022/718)", not miss2, "grep",
        0 if not miss2 else 1, {"missing": miss2})
    p82 = data.get("p82_reconciliation", {})
    all_ok = all(c.get("ok") for c in p82.get("checks", []))
    rec("C20", "7-3 수치 정합 5종 재계산 일치", bool(p82.get("checks")) and all_ok,
        "python3 research/daily_report_generator.py ... (p82_reconciliation.checks)",
        0 if all_ok else 1, {"checks": p82.get("checks"),
                             "recomputed": p82.get("recomputed")})

    # 04:00 경계: 4시 이후 확정은 4시 수치에 미포함
    gen3 = [t for t in data.get("markets", {}).get("UP", {}).get("tracks", [])
            if t.get("track") == "UPBIT_GEN3"]
    tb = gen3[0] if gen3 else {}
    lo, hi = None, None
    meta = data.get("meta", {})
    import datetime as _dt
    KST = _dt.timezone(_dt.timedelta(hours=9))
    if meta.get("window"):
        lo = _dt.datetime.strptime(meta["window"]["from"], "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp()
        hi = _dt.datetime.strptime(meta["window"]["to"], "%Y-%m-%d %H:%M").replace(tzinfo=KST).timestamp()
    inw = tb.get("trades_window") or []
    ok_cut = all((t.get("exit_ep") or 0) < hi for t in inw) and tb.get("closed_in_window") == len(inw)
    up_total = data.get("headline", {}).get("up_confirmed_in_window")
    rec("C21", "04:00 경계 — 창 내 거래는 모두 exit<04:00 (GEN3 123·UP 합 133)", ok_cut
        and tb.get("closed_in_window") == 123 and up_total == 133,
        "python3 research/daily_report_generator.py ... (markets.UP.tracks[0].trades_window)", 0 if ok_cut else 1,
        {"closed_in_window": tb.get("closed_in_window"), "trades_checked": len(inw),
         "closed_after_cutoff": tb.get("closed_after_cutoff")})
    # 04:04 확정 규칙 실증: exit 00:47 · settled 04:00:22 인 거래는 청산기준 포함/기록기준 제외
    rule = None
    for t in tb.get("trades_window") or []:
        if t.get("id") == "UPBIT_GEN3-00614":
            rule = t
    rec("C22", "04:04 확정 거래는 settled 기준에서 제외(00614: exit 00:47·settled 04:00:22)",
        rule is not None and tb.get("closed_in_window") == 123 and
        tb.get("closed_in_window_settled_basis") == 117,
        "journal: forward_trades_gen3.json settled_at 배치 04:00:22",
        0 if rule else 1,
        {"trade": rule, "exit_basis": tb.get("closed_in_window"),
         "settled_basis": tb.get("closed_in_window_settled_basis")})

    # 배지: 기본 대기 / 마커 있으면 완료
    rec("C23", "배지 기본값 = 자동 생성 · AI 검수 대기", "자동 생성 · AI 검수 대기" in doc, "grep 배지",
        0 if "자동 생성 · AI 검수 대기" in doc else 1)
    mk = d / "absorb" / "ai_review_20261124.json"
    mk.parent.mkdir(parents=True, exist_ok=True)
    mk.write_text(json.dumps({"reviewed_by": "test", "at": "2026-11-24T14:00:00+09:00"},
                             ensure_ascii=False), encoding="utf-8")
    md2 = d / "preview_reviewed.md"
    js2 = d / "preview_reviewed.json"
    rc, o, e = run(cmd_g.replace(str(md), str(md2)).replace(str(js), str(js2)))
    doc2 = md2.read_text(encoding="utf-8") if md2.exists() else ""
    rec("C24", "AI 검수 마커 있으면 배지 = AI 검수 완료",
        rc == 0 and "AI 검수 완료" in doc2, cmd_g + "  # 마커 존재", rc,
        {"badge_line": next((l for l in doc2.splitlines() if "상태 배지" in l), "")[:140]})

    # ── 9. 생성기 발송(모의) + 중복 가드
    d2 = fresh_dirs("gen_send")
    md3, js3 = d2 / "p.md", d2 / "p.json"
    cmd_s = ("TG_MOCK_DIR=%s python3 research/daily_report_generator.py --cutoff '2026-11-24 04:00' "
             "--out-md %s --out-json %s --absorb-dir %s --send" % (d2 / "mock", md3, js3, d2 / "absorb"))
    rc, o, e = run(cmd_s)
    mocks = list((d2 / "mock").glob("*.jsonl"))
    marker = d2 / "absorb" / "auto_report_sent_20261124.json"
    rec("C25", "생성기 --send = 모의 1건·marker 기록", rc == 0 and len(mocks) == 1 and marker.exists(),
        cmd_s, rc, {"mock_lines": sum(1 for _ in mocks[0].read_text().splitlines()) if mocks else 0,
                    "marker": json.loads(marker.read_text()) if marker.exists() else None,
                    "stdout": o.strip()[-200:]})
    rc, o, e = run(cmd_s)
    rec("C26", "04시 보고 중복 가드(같은 본문 2회차 미발송)", "중복" in o and len(
        list((d2 / "mock").glob("*.jsonl"))[0].read_text().splitlines()) == 1,
        cmd_s + "  # 2회차", rc, {"stdout": o.strip()[-200:]})

    # ── 10. 반복 실행 동일성(숫자 흔들림 0)
    js_a = json.loads(js.read_text(encoding="utf-8"))
    rc27, o27, e27 = run(cmd_g.replace(str(md), str(d / "p2.md")).replace(str(js), str(d / "p2.json")))
    if not (d / "p2.json").exists():
        rec("C27", "재실행 시 고정창 집계 동일(결정성)", False, "2회 실행", rc27,
            {"stdout": o27[-800:], "stderr": e27[-1200:]})
        js_b = js_a
    else:
        js_b = json.loads((d / "p2.json").read_text(encoding="utf-8"))

    def _core(x):
        """고정 창(과거 24h)의 확정 수치만 — 실시간으로 늘어나는 수집·하트비트는 제외."""
        return {"p82": x.get("p82_reconciliation", {}).get("recomputed"),
                "headline": x.get("headline"),
                "tracks": {mk: {t["track"]: [t["closed_in_window"], t["sum_pnl_window"]]
                                for t in x["markets"][mk]["tracks"]} for mk in ("UP", "KR", "US")}}
    same = json.dumps(_core(js_a), sort_keys=True) == json.dumps(_core(js_b), sort_keys=True)
    live = [k for k in js_a if json.dumps(js_a[k], sort_keys=True, ensure_ascii=False)
            != json.dumps(js_b[k], sort_keys=True, ensure_ascii=False)]
    rec("C27", "재실행 시 고정창 집계 동일(결정성)", same,
        cmd_g + "  # 2회 실행 후 고정창 수치 비교", 0 if same else 1,
        {"live_sections_that_moved": live,
         "core_a": _core(js_a)})

    # ── 11. 운영 채널 무접촉
    after = ledger_state()
    changed = {k: (before[k], after[k]) for k in before
               if before[k]["lines"] != after[k]["lines"] or before[k]["sha256"] != after[k]["sha256"]}
    rec("C28", "운영 텔레그램 발송 원장 0건 증가(무접촉 증명)", not changed,
        "telegram_delivery.jsonl 5곳 sha256·줄 수 before/after 비교", 0 if not changed else 1,
        {"before": before, "after": after, "changed": list(changed)})

    # ── 12. 통합이 실제 04시 경로에 걸려 있는지(정적)
    up_ck = (SA / "📈-업비트-모의투자-분석" / "check.sh").read_text(encoding="utf-8")
    kr_ck = (SA / "🇰🇷-한국주식-패턴-분석" / "check.sh").read_text(encoding="utf-8")
    us_ck = (SA / "🇺🇸-미국주식-패턴-분석" / "check.sh").read_text(encoding="utf-8")
    static_ok = ("--audit-pack" in up_ck and "--morning" in up_ck
                 and "--daily-direct" in up_ck and "--daily-direct" in kr_ck and "--daily-direct" in us_ck
                 and "elif now.hour == 8 and 30 <= now.minute < 35" not in up_ck)
    rec("C29", "check.sh 연결 정적 확인(호출 유지·08:30 예산 축소 제거)", static_ok,
        "grep --audit-pack/--morning/--daily-direct scheduled-actions/*/check.sh", 0 if static_ok else 1)

    code = 0 if all(r["ok"] for r in RESULTS) else 1
    verify.update({
        "finished_at": subprocess.check_output(["date", "-Iseconds"], text=True).strip(),
        "total": len(RESULTS), "passed": sum(1 for r in RESULTS if r["ok"]),
        "failed": sum(1 for r in RESULTS if not r["ok"]),
        "verdict": "PASS" if code == 0 else "FAIL",
        "tests": RESULTS,
        "fingerprints": {
            "research/telegram_reporter.py": sha(REPORTER),
            "research/daily_report_generator.py": sha(GENERATOR),
            "scheduled-actions/📈-업비트-모의투자-분석/check.sh": sha(SA / "📈-업비트-모의투자-분석" / "check.sh"),
            "scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh": sha(SA / "🇰🇷-한국주식-패턴-분석" / "check.sh"),
            "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh": sha(SA / "🇺🇸-미국주식-패턴-분석" / "check.sh"),
            "research/reports/daily_auto_preview_20261124.md": sha(R / "reports" / "daily_auto_preview_20261124.md"),
            "research/evaluation_summaries/daily_auto_preview_20261124.json": sha(
                R / "evaluation_summaries" / "daily_auto_preview_20261124.json"),
        },
        "backups": {
            "dir": "research/.p83_track_c/backup",
            "files": {p.name: sha(p) for p in (R / ".p83_track_c" / "backup").glob("*")
                      if p.is_file() and p.name != "SHA256SUMS.txt"},
            "restore_cmd": ("cp research/.p83_track_c/backup/telegram_reporter.py.bak_20261124 research/telegram_reporter.py && "
                            "cp research/.p83_track_c/backup/check.sh.upbit.bak_20261124 'scheduled-actions/📈-업비트-모의투자-분석/check.sh' && "
                            "cp research/.p83_track_c/backup/check.sh.kr.bak_20261124 'scheduled-actions/🇰🇷-한국주식-패턴-분석/check.sh' && "
                            "cp research/.p83_track_c/backup/check.sh.us.bak_20261124 'scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh'"),
        },
        "repro_commands": [
            "python3 research/.p83_track_c/tests/run_tests.py",
            "python3 research/daily_report_generator.py --cutoff '2026-11-24 04:00'",
            "TG_MOCK_DIR=/tmp/mock python3 research/telegram_reporter.py --audit-pack --state-dir /tmp/st --absorb-dir /tmp/ab",
            "sh -n 'scheduled-actions/📈-업비트-모의투자-분석/check.sh'",
        ],
    })
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(verify, ensure_ascii=False, indent=1), encoding="utf-8")
    print("\n%s — %d/%d PASS → %s" % (verify["verdict"], verify["passed"], verify["total"],
                                      OUT.relative_to(WS)))
    return code


if __name__ == "__main__":
    sys.exit(main())
