#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/apply_status_88.py — 04시 보고용 '실제 운영 적용 / 사본 검증 / 미확정' 3구분 장부.

왜 있나
  제88차 마무리 지시: 04시 보고에 **실제 운영 적용 · 사본 검증 · 미확정**을 구분해 싣는다.
  사람이 매번 손으로 쓰면 반드시 낡는다. 그래서 각 항목에 **지금 상태를 확인하는 검사**를 붙여
  매 보고 시점에 다시 판정한다(파일 지문·키 존재·수치 비교). 확인할 수 없으면 '미확정'으로 둔다.

3구분의 뜻
  applied  운영 코드·DB·원장에 실제로 반영됐고, 그 사실을 파일/원장에서 확인했다.
  copy     사본(샌드박스)에서 검증만 됐다 — 운영에는 아직 반영하지 않았다(승인 대기 포함).
  pending  아직 확인 불가(시장 재개 전·승인 전·보류 지시) 또는 확인에 실패했다.

사용
  python3 research/apply_status_88.py --print
  python3 research/apply_status_88.py --json     # 기계 판독(백데이터용)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path("/workspace")
SA = ROOT / "scheduled-actions"
R = ROOT / "research"
KST = timezone(timedelta(hours=9))
KR_STATE = SA / "🇰🇷-한국주식-패턴-분석" / "state"
US_STATE = SA / "🇺🇸-미국주식-패턴-분석" / "state"
UP_STATE = SA / "📈-업비트-모의투자-분석" / "state"
S16 = R / "forward_tracker_kr_s16.py"
P87 = R / ".p87_track_a" / "p87_cutover.py"
US_CHECK = SA / "🇺🇸-미국주식-패턴-분석" / "check.sh"
S16_DEPLOYED_SHA = "972d8b57c813f137034cc5b357948297587b8ae7a7dbe93ad238542e3a2055f5"
PUBLIC_LATEST = "https://raw.githubusercontent.com/mju1417-max/market-dashboard/main/monitor/latest.json"
PUBLIC_API = "https://api.github.com/repos/mju1417-max/market-dashboard/contents/monitor/latest.json"


def sha(p):
    try:
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""):
                h.update(b)
        return h.hexdigest()
    except Exception:
        return None


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def _txt(p):
    try:
        return Path(p).read_text(encoding="utf-8", errors="replace")
    except Exception:
        return ""


# ───────────────────────────────────────────────────────────── 검사기
def chk_kr_r1r2():
    txt = _txt(S16)
    sha_ok = sha(S16) == S16_DEPLOYED_SHA
    marks = all(k in txt for k in ("GATE_LOOKBACK_DAYS", "MIN_NONTRADING_ATTEMPTS", "collection_delayed:"))
    st = jload(KR_STATE / "forward_trades_kr_s16.json", {}) or {}
    ls = st.get("last_status") or {}
    ran = bool(ls.get("started_at"))
    return {"ok": bool(marks and ran), "sha_match": sha_ok, "markers": marks,
            "last_run": ls.get("started_at"), "gate_dates_field": "gate_dates" in ls,
            "fallback_note": ("" if sha_ok else "지문 불일치 — 다른 수정이 있었는지 확인(마커·동작은 유지)")}


def chk_kr_labels():
    st = jload(KR_STATE / "forward_trades_kr_s16.json", {}) or {}
    labs = st.get("date_labels") or {}
    want = {"2026-11-23": 28, "2026-11-24": 38, "2026-11-25": 25, "2026-11-26": 28}
    got = {d: int((labs.get(d) or {}).get("signals_confirmed") or 0) for d in want}
    lc = [d for d in want if (labs.get(d) or {}).get("label") == "low_coverage_confirmed"]
    return {"ok": len(lc) == 4 and got == want, "labels": {d: (labs.get(d) or {}).get("label") for d in want},
            "signals": got, "total_signals": len(st.get("signals") or [])}


def chk_kr_replay():
    st = jload(KR_STATE / "forward_trades_kr_s16.json", {}) or {}
    vc = jload(KR_STATE / "forward_trades_kr_vcp.json", {}) or {}
    sep = st.get("replay_separation") or {}
    vsep = vc.get("forward_separation") or {}
    ids = [x.get("id") for x in (vsep.get("excluded") or [])]
    vst = vc.get("stats") or {}
    live_ok = bool(vst.get("excluded_from_forward") == 1 and vst.get("realtime_entries") == 2)
    return {"ok": bool(sep.get("n") and ids and live_ok), "s16_replay_n": sep.get("n"),
            "s16_by_reason": sep.get("by_reason"), "vcp_excluded": ids,
            "vcp_open_total": len(vc.get("open") or []),
            "vcp_entries": vst.get("entries"), "vcp_realtime_entries": vst.get("realtime_entries"),
            "vcp_excluded_n": vst.get("excluded_from_forward")}


def chk_us_reconcile():
    txt = _txt(P87)
    marks = all(k in txt for k in ("union_selfcheck", "retention_cutoff_utc", "88차 트랙D 수정"))
    rep = jload(R / "evaluation_summaries" / "p87_us_cutover_mini.json", {}) or {}
    mini = (rep.get("manifest_after") or {}).get("union_selfcheck") or {}
    return {"ok": bool(marks and mini and all(mini.values())), "markers": marks,
            "mini_union": (rep.get("manifest_after") or {}).get("union_rows_total"),
            "mini_selfcheck": mini, "mini_report": "research/evaluation_summaries/p87_us_cutover_mini.json"}


def _us_unified_fast():
    """라이브+부품 고유 건수(겹침 조인만 — 캐시된 파일 크기 사용). 20초 초과 또는 실패 시 None/오류."""
    import time as _time
    try:
        import us_history
        files = [Path(p) for p in us_history.history_files()]
        live = US_STATE / "us_1m.db"
        c = sqlite3.connect("file:%s?mode=ro" % live, uri=True, timeout=20)
        c.execute("PRAGMA busy_timeout=20000")
        deadline = _time.time() + 20.0
        c.set_progress_handler(lambda: 1 if _time.time() > deadline else 0, 20000)
        try:
            rows = c.execute("select count(*) from candles_1m").fetchone()[0]
            for i, p in enumerate(files):
                c.execute("ATTACH DATABASE ? AS h%d" % i, ("file:%s?mode=ro" % p,))
                rows += c.execute("select count(*) from h%d.candles_1m" % i).fetchone()[0]
            ov = 0
            for i in range(len(files)):
                ov += c.execute("select count(*) from main.candles_1m m join h%d.candles_1m h "
                                "on h.symbol=m.symbol and h.ts_utc=m.ts_utc" % i).fetchone()[0]
                for j in range(i + 1, len(files)):
                    ov += c.execute("select count(*) from h%d.candles_1m a join h%d.candles_1m b "
                                    "on b.symbol=a.symbol and b.ts_utc=a.ts_utc" % (i, j)).fetchone()[0]
            return {"unique": rows - ov, "live_plus_parts": rows, "overlap": ov, "parts": len(files)}
        finally:
            c.set_progress_handler(None, 0)
            c.close()
    except Exception as exc:
        return {"error": "%s: %s" % (type(exc).__name__, str(exc)[:120])}


def chk_us_count():
    mine = _us_unified_fast()
    pub = None
    # ① GitHub API(캐시 없음) → ② raw CDN(캐시될 수 있음) 순서로 읽는다.
    try:
        import base64
        req = urllib.request.Request(PUBLIC_API, headers={"User-Agent": "Mozilla/5.0",
                                                          "Accept": "application/vnd.github+json"})
        with urllib.request.urlopen(req, timeout=8) as r:
            _c = json.loads(r.read(4_000_000).decode("utf-8")).get("content") or ""
        d = json.loads(base64.b64decode(_c).decode("utf-8"))
        pub = {"value": (d.get("totals") or {}).get("us_unified_candles_1m"),
               "generated_at": d.get("generated_at"), "via": "api"}
    except Exception as exc:
        try:
            req = urllib.request.Request(PUBLIC_LATEST, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=8) as r:
                d = json.loads(r.read(4_000_000).decode("utf-8"))
            pub = {"value": (d.get("totals") or {}).get("us_unified_candles_1m"),
                   "generated_at": d.get("generated_at"), "via": "raw",
                   "api_error": "%s: %s" % (type(exc).__name__, str(exc)[:80])}
        except Exception as exc2:
            pub = {"error": "%s: %s" % (type(exc2).__name__, str(exc2)[:100])}
    ok = bool(pub.get("value") and mine.get("unique") and int(pub["value"]) == int(mine["unique"]))
    return {"ok": ok, "local_unique": mine.get("unique"), "local_live_plus_parts": mine.get("live_plus_parts"),
            "local_overlap": mine.get("overlap"), "published": pub,
            "diff": (int(pub["value"]) - int(mine["unique"])) if ok or (pub.get("value") and mine.get("unique")) else None}


def chk_us_first_new_bar():
    """11-27 18:00 KST 프리마켓 재개 후 첫 신규 봉이 들어왔는가."""
    now = datetime.now(KST)
    resume = datetime(2026, 11, 27, 18, 0, tzinfo=KST)
    try:
        c = sqlite3.connect("file:%s?mode=ro" % (US_STATE / "us_1m.db"), uri=True, timeout=20)
        mx = c.execute("select max(ts_kst) from candles_1m").fetchone()[0]
        c.close()
    except Exception:
        mx = None
    post = bool(mx and mx >= "2026-11-26T10:00:00")
    if now < resume:
        return {"ok": False, "status": "pending", "max_bar": mx,
                "note": "추수감사절 휴장 — 11-27 18:00 KST 재개 후 확인 예정"}
    return {"ok": post, "status": ("done" if post else "pending"), "max_bar": mx,
            "note": ("재개 후 첫 신규 봉 확인" if post else "재개 시각 이후인데 신규 봉 없음 — 수집 확인 필요")}


def chk_us_routing():
    txt = _txt(US_CHECK)
    marks = ("route_aligned" in txt and "us_bar_routing" in txt)
    sbx = jload(R / ".p88_finalize" / "us_sbx" / "state" / "us_bar_route.json", {}) or {}
    return {"ok": bool(marks and sbx.get("archive")), "markers": marks,
            "sandbox_route": {k: sbx.get(k) for k in ("live", "archive", "fallback", "cut_utc_iso")},
            "module": "research/us_bar_routing.py"}


def chk_up_split():
    eng = R / "p88_up_split_v2.py"
    txt = _txt(eng)
    v = jload(R / ".p88_finalize" / "up_inflow_verify.json", {}) or {}
    plan = R / "reports" / "up_split_v2_runplan_20261126.md"
    prod = UP_STATE / "upbit_1m.db"
    return {"ok": bool(txt and v.get("PASS") and plan.exists()),
            "engine": str(eng.relative_to(ROOT)), "prod_split_done": (UP_STATE / "archive" / "up_history_manifest.json").exists(),
            "prod_bytes": (prod.stat().st_size if prod.exists() else None),
            "copy_pass": v.get("PASS"), "synthetic_in_live": v.get("in_live"),
            "precutover_rows": v.get("precutover_rows"), "union_minus_precutover": v.get("union_minus_precutover"),
            "plan": str(plan.relative_to(ROOT))}


def chk_shadow():
    st = jload(R / "shadow" / "shadow_entry_gap_status.json", {}) or {}
    pre = R / ".p88_track_b" / "shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json"
    return {"ok": bool(pre.exists() and st), "prereg": str(pre.relative_to(ROOT)),
            "registered": False, "n_matured": (st.get("judgement") or {}).get("n_matured"),
            "n_blocks": (st.get("judgement") or {}).get("n_blocks"),
            "verdict": (st.get("judgement") or {}).get("verdict"),
            "unverified_input": (st.get("input") or {}).get("n_unverified")}


ITEMS = [
    dict(id="KR_S16_R1R2", stage="1", bucket="applied", title="KR S16 R1·R2 운영 적용",
         evidence=["research/forward_tracker_kr_s16.py (sha 972d8b57…)", ".bak_p88_pre_r1r2_20261126T1725.py"],
         check=chk_kr_r1r2,
         detail="R1 평가일별 커버리지 재검사(R1) / 미달 시 data_gate=incomplete / 거래일 무수신 collection_delayed"),
    dict(id="KR_LEDGER_LABELS", stage="1", bucket="applied", title="부분 확정 53+66건 원장 보존·라벨",
         evidence=["state/forward_trades_kr_s16.json date_labels", "evaluation_summaries/p88_ledger_labels_20261126.json"],
         check=chk_kr_labels, detail="삭제·덮어쓰기 없이 low_coverage_confirmed 라벨(11-23 28·11-24 38·11-25 25·11-26 28)"),
    dict(id="KR_REPLAY_SPLIT", stage="1", bucket="applied", title="판단>체결 건 실시간 성과 분리",
         evidence=["s16 initialization_replay 4건", "vcp forward_separation 044820"],
         check=chk_kr_replay, detail="S16 decision_after_fill 4건 + VCP 044820(15:59 판단/09:00 체결) 분모 제외"),
    dict(id="US_RECONCILE_FIX", stage="2", bucket="applied", title="p87_cutover phase_reconcile 실측 갱신",
         evidence=["research/.p87_track_a/p87_cutover.py", "evaluation_summaries/p87_us_cutover_mini.json"],
         check=chk_us_reconcile, detail="union_* 실측(중복 제거)·겹침·백업 무손실 자기검증 + retention_cutoff 기록"),
    dict(id="US_BACKFILL_ROUTE", stage="2", bucket="applied", title="US 오래된 백필 → 아카이브 직행",
         evidence=["research/us_bar_routing.py", "scheduled-actions/🇺🇸-미국주식-패턴-분석/check.sh", ".p88_finalize/us_sbx/state/us_bar_route.json"],
         check=chk_us_routing, detail="보관 창(ET 11-23) 이전 봉은 최신 부품으로, 라이브∩부품 겹침 0 유지"),
    dict(id="US_PUBLIC_COUNT", stage="2", bucket="applied", title="공개 집계 = 고유 건수 일치",
         evidence=["research/export_dashboard_json.py", "monitor/latest.json"],
         check=chk_us_count, detail="캐시 서명이 바뀌면 겹침을 즉시 재계산(부품끼리 겹침 포함)"),
    dict(id="US_FIRST_NEW_BAR", stage="2", bucket="pending", title="11-27 18:00 재개 후 첫 신규 봉",
         evidence=["state/us_1m.db max(ts_kst)"], check=chk_us_first_new_bar,
         detail="추수감사절 휴장으로 미확인 — 재개 후 04시 보고에서 자동 확인"),
    dict(id="UP_SPLIT_PREP", stage="3", bucket="copy", title="UP 수동 분할 v2 실행안(승인 대기)",
         evidence=["research/p88_up_split_v2.py", "reports/up_split_v2_runplan_20261126.md", ".p88_finalize/up_inflow_verify.json"],
         check=chk_up_split, detail="rollback 정상순서 제외·쓰기 잠금·유입분 anti-join 병합·80%=409.60MiB / 운영 분할 보류"),
    dict(id="SHADOW_ENTRY_GAP", stage="4", bucket="copy", title="Shadow ENTRY_GAP R2 준비(등록 대기)",
         evidence=["research/shadow_entry_gap.py", "research/.p88_track_b/shadow_prereg_UP_GEN3_ENTRY_GAP_R2.json"],
         check=chk_shadow, detail="영수증 검증·슬롯 채움 비교(B vs C)·성숙 200+블록 10 판정 / REGIME_GATE 보류"),
]


def collect():
    out = {"at_kst": datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S"),
           "buckets": {"applied": [], "copy": [], "pending": []}}
    for it in ITEMS:
        try:
            chk = it["check"]()
        except Exception as exc:
            chk = {"ok": False, "error": "%s: %s" % (type(exc).__name__, str(exc)[:160])}
        row = {k: it[k] for k in ("id", "stage", "title", "detail", "evidence")}
        row["check"] = chk
        b = it["bucket"]
        if b == "applied" and not chk.get("ok"):
            b = "pending"          # 확인 실패는 '적용됨'으로 말하지 않는다
            row["downgraded"] = "검사 실패 — 미확정으로 내림"
        out["buckets"][b].append(row)
    out["counts"] = {k: len(v) for k, v in out["buckets"].items()}
    return out


def to_markdown(d=None):
    d = d or collect()
    L = []
    L.append("## 7-3. 88차 적용 상태 — 실제 운영 적용 / 사본 검증 / 미확정")
    L.append("")
    L.append("- **실제 운영 적용 %d · 사본 검증 %d · 미확정 %d** (매 보고 시점에 파일·원장에서 다시 확인)"
             % (d["counts"]["applied"], d["counts"]["copy"], d["counts"]["pending"]))
    L.append("")
    for key, label in (("applied", "실제 운영 적용"), ("copy", "사본 검증(운영 미반영)"), ("pending", "미확정")):
        rows = d["buckets"][key]
        L.append("### %s — %d건" % (label, len(rows)))
        L.append("")
        if not rows:
            L.append("- 없음")
            L.append("")
            continue
        L.append("| 단계 | 항목 | 지금 상태 |")
        L.append("|---|---|---|")
        for r in rows:
            c = r.get("check") or {}
            bits = []
            for k in ("last_run", "max_bar", "published", "local_unique", "copy_pass", "n_matured",
                      "n_blocks", "prod_bytes", "sandbox_route", "mini_union", "signals", "vcp_excluded"):
                if c.get(k) not in (None, "", [], {}):
                    v = c[k]
                    if isinstance(v, (dict, list)):
                        v = json.dumps(v, ensure_ascii=False)[:150]
                    bits.append("%s=%s" % (k, v))
            if c.get("note"):
                bits.append(str(c["note"]))
            if r.get("downgraded"):
                bits.append("⚠ " + r["downgraded"])
            L.append("| %s | %s | %s |" % (r["stage"], r["title"], " · ".join(bits) or "-"))
        L.append("")
    L.append("- 규칙: 검사가 실패한 '적용' 항목은 자동으로 **미확정**으로 내려 표기한다(적용됐다고 말하지 않는다).")
    L.append("")
    return "\n".join(L)


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--print", dest="do_print", action="store_true")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)
    d = collect()
    if a.json:
        print(json.dumps(d, ensure_ascii=False, indent=1))
    else:
        print(to_markdown(d))
    return 0


if __name__ == "__main__":
    sys.exit(main())
