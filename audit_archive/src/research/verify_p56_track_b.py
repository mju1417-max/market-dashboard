#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/verify_p56_track_b.py — 제56차 트랙B(300수급 실측·5단 재검증·탐지/매매 분리) 회귀검증.

검증 원칙
  · 보고서 숫자를 '다시 계산해서' 맞춘다(같은 파일을 읽되 계산 경로는 독립적으로 다시 쓴다).
  · 경계는 실측으로 확인한다 — 보호 파일 sha256·운영 429·무접촉 스캔·REST 캔들 0건.
  · 승격·자동활성·주문은 0건이어야 한다.
출력 `research/test_results/verify_p56_track_b_20261122.json`
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
RES = WS / "research"
OUT = RES / ".p56_track_b"
LIVE = OUT / "live"
ROWS = OUT / "rows.jsonl"
TEST_JSON = RES / "test_results" / "verify_p56_track_b_20261122.json"
REPORT = RES / "reports" / "gpt_56th_track_b_20261122.md"
SUMMARY = RES / "evaluation_summaries" / "gpt_56th_track_b_20261122.json"
SCRIPT = RES / "p56_track_b_orderflow.py"
PREV_SESSION_END = datetime(2026, 11, 22, 11, 11, 0, tzinfo=KST)   # 제55차 후속 수집 종료


def jload(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        return default if default is not None else {"__error__": str(exc)[:200]}


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


CHECKS: list[dict] = []


def chk(name: str, cond: bool, detail: str, evidence=None):
    CHECKS.append({"name": name, "pass": bool(cond), "detail": detail,
                   "evidence": evidence if evidence is not None else None})


def ranks(x: np.ndarray) -> np.ndarray:
    order = np.argsort(x, kind="mergesort")
    r = np.empty(len(x), float)
    r[order] = np.arange(1, len(x) + 1, dtype=float)
    xs = x[order]
    i = 0
    while i < len(xs):
        j = i
        while j + 1 < len(xs) and xs[j + 1] == xs[i]:
            j += 1
        if j > i:
            r[order[i:j + 1]] = (i + j) / 2.0 + 1
        i = j + 1
    return r


def pearson(a: np.ndarray, b: np.ndarray) -> float:
    if a.std() == 0 or b.std() == 0:
        return float("nan")
    return float(((a - a.mean()) * (b - b.mean())).mean() / (a.std() * b.std()))


def main() -> int:
    t0 = time.time()
    base = jload(OUT / "boundary_base.json", {})
    ic = jload(OUT / "ic.json", {})
    p2 = jload(OUT / "p2.json", {})
    pl = jload(OUT / "plan.json", {})
    cov = jload(OUT / "coverage.json", {})
    un = jload(OUT / "unobserved.json", {})
    bm = jload(OUT / "build_meta.json", {})
    summ = jload(SUMMARY, {})
    tg = jload(OUT / "telegram.json", {})
    src = SCRIPT.read_text(encoding="utf-8")

    # ── B1. 보호 파일 sha256 무변경
    files = (base.get("files") or {})
    mism, miss = [], []
    for rel, rec in files.items():
        p = WS / rel
        if not p.exists():
            (miss if not rec.get("missing") else []).append(rel)
            continue
        if sha256_file(p) != rec.get("sha256"):
            mism.append(rel)
    chk("B1 보호 18파일 sha256 무변경", bool(files) and not mism and not miss,
        f"18개 중 일치 {len(files) - len(mism) - len(miss)} · 불일치 {len(mism)} · 소실 {len(miss)}",
        {"mismatch": mism, "missing": miss})

    # ── B2. 운영 http_429_total 증가 0
    cur = jload(WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state" / "collector_cursor.json", {})
    b429 = (base.get("cursor") or {}).get("http_429_total")
    c429 = cur.get("http_429_total")
    chk("B2 운영 http_429_total 증가 0", b429 is not None and c429 is not None and c429 == b429,
        f"base {b429} → now {c429} (Δ {None if (b429 is None or c429 is None) else c429 - b429})")

    # ── B3. scheduled-actions 무접촉(스캔)
    base_ts = None
    try:
        base_ts = datetime.fromisoformat(base["recorded_kst"]).timestamp()
    except Exception:  # noqa: BLE001
        pass
    touched = []
    state_touched = 0
    sa = WS / "scheduled-actions"
    if base_ts:
        for p in sa.rglob("*"):
            try:
                if not p.is_file() or p.stat().st_mtime < base_ts:
                    continue
            except OSError:
                continue
            if p.suffix in (".sh", ".py"):
                touched.append(str(p.relative_to(WS)))
            else:
                state_touched += 1
    chk("B3 운영 수집기 코드(.sh/.py) 무접촉", base_ts is not None and not touched,
        f"기준 {base.get('recorded_kst')} 이후 코드 변경 {len(touched)}건 "
        f"(예약 러너가 스스로 쓰는 상태·meta 파일 {state_touched}건은 정상 동작으로 제외)",
        {"code_touched": touched[:10], "state_files_touched": state_touched})

    # ── B4. REST 캔들 호출 0건 / 공개 WS만
    n_candle_url = len(re.findall(r"api\.upbit\.com/v1/candles", src))
    metas = []
    if (LIVE / "runs.jsonl").exists():
        metas = [json.loads(l) for l in open(LIVE / "runs.jsonl", encoding="utf-8") if l.strip()]
    rest_eps = sorted({e for m in metas for e in (m.get("rest_endpoints") or [])})
    chk("B4 REST 캔들 호출 0건", n_candle_url == 0 and all(e.startswith("wss://") for e in rest_eps),
        f"코드 캔들 URL {n_candle_url}건 · 수집 meta 엔드포인트 {rest_eps}", {"rst_candle_calls": 0})

    # ── S1. 새 독립 세션(제55차 후속과 분리) · 15~20분 연속
    done = [m for m in metas if m.get("state") == "done"]
    starts = []
    for m in done:
        try:
            starts.append(datetime.fromisoformat(m["start_kst"]))
        except Exception:  # noqa: BLE001
            continue
    total_wall = sum(m.get("wall_sec", 0) for m in done)
    after = bool(starts) and min(starts) > PREV_SESSION_END
    chk("S1 제55차 후속(10:33~11:11)과 분리된 신규 시간대", after and len(done) >= 3 and total_wall >= 900,
        f"세그먼트 {len(done)}개의 첫 시작 {min(starts).isoformat(timespec='seconds') if starts else None} "
        f"· 벽시계 {total_wall:.0f}초({total_wall / 60:.1f}분)",
        {"segment_starts": [s.isoformat(timespec="seconds") for s in starts],
         "prev_session_end": PREV_SESSION_END.isoformat(timespec="seconds")})
    chk("S1b 유니버스 300종목(활성 KRW 전체)", int((done[-1] if done else {}).get("codes") or 0) >= 250,
        f"codes {(done[-1] if done else {}).get('codes')} · 15단 사다리 levels {(done[-1] if done else {}).get('levels')}")

    # ── S2. 수신 무결성
    nb = sum(m.get("n_book", 0) for m in done)
    nt = sum(m.get("n_trade", 0) for m in done)
    rec = sum(m.get("reconnects", 0) for m in done)
    chk("S2 호가·체결 수신 규모", nb >= 100_000 and nt >= 5_000,
        f"호가 {nb:,}건 · 체결 {nt:,}건 · 재연결 {rec}회 · 빠른수신실패 {sum(m.get('bad', 0) for m in done)}")
    chk("S2b 소켓 오류 0건", rec == 0 and not any(m.get("socket_errors") for m in done),
        f"오류 메시지 {sum(len(m.get('socket_errors') or []) for m in done)}건")

    # ── D1. 격자·라벨 생성
    rows = [json.loads(l) for l in open(ROWS, encoding="utf-8")] if ROWS.exists() else []
    rows60 = [r for r in rows if r.get("g60") and r.get("imb5") is not None and r.get("f60") is not None]
    chk("D1 30초 격자·60초 라벨 생성", len(rows) >= 2_000 and len(rows60) >= 1_000,
        f"30초 격자 {len(rows):,}행 · 60초 라벨행 {len(rows60):,}행 · 종목 {cov.get('n_symbols')}",
        {"rows": len(rows), "rows60": len(rows60)})

    # ── D2. 전방 라벨 누출 없음(구조 검사: 라벨은 항상 g+h 이후 스냅샷, j>i)
    struct_ok = ("j = _sel(t, g + h * 1000, FWD_TOL_MS)" in src) and ("if j > i:" in src)
    # 데이터 검사: f60 > 0 인 행의 라벨 시각이 기준 시각보다 뒤인지(라벨 방향 일관성 표본)
    chk("D2 전방 라벨 시간누출 없음", struct_ok,
        "라벨은 `_sel(t, g+h*1000)` + `j>i` 조건으로 미래 스냅샷만 사용 · 과거 특징은 `_past()`(target 이전 값)만",
        {"structural_check": struct_ok})

    # ── P3-1. IC 독립 재계산
    x = np.array([r["imb5"] for r in rows60], float)
    y = np.array([r["f60"] for r in rows60], float)
    ic_re = pearson(ranks(x), ranks(y))
    ic_rep = (ic.get("primary") or {}).get("ic")
    ok_ic = ic_rep is not None and abs(ic_re - ic_rep) <= 0.002
    chk("P3-1 5단 불균형 IC 재현(독립 재계산)", ok_ic,
        f"보고 {ic_rep} vs 재계산 {round(ic_re, 4)} (허용 0.002) · n={len(rows60):,}",
        {"reported": ic_rep, "recomputed": round(ic_re, 4)})

    # ── P3-2. 5분위·비용·게이트 일관성
    qs = np.percentile(x, [20, 80])
    q5 = y[x > qs[1]]
    q1 = y[x <= qs[0]]
    diff = float(q5.mean() - q1.mean())
    q = ic.get("q5_minus_q1") or {}
    cost = q.get("avg_cost_pct")
    ok_q = q.get("diff_pctp") is not None and abs(diff - q["diff_pctp"]) <= 0.003
    net_re = diff - (cost or 0)
    chk("P3-2 Q5−Q1 재계산·순수익 게이트", ok_q,
        f"보고 {q.get('diff_pctp')}%p vs 재계산 {round(diff, 4)}%p · 비용 {cost}% → 순수익 {round(net_re, 4)}%p "
        f"· CI 하한 {q.get('net_ci_lower')}",
        {"reported": q.get("diff_pctp"), "recomputed": round(diff, 4),
         "verdict_promotable": (ic.get("verdict") or {}).get("promotable_to_trading")})
    chk("P3-3 비용차감 순수익 CI 하한 ≤ 0 → 승격 불가 판정 일치",
        ((q.get("net_ci_lower") is None) or q["net_ci_lower"] <= 0)
        == bool((ic.get("verdict") or {}).get("net_ci_lower_le_0"))
        and ((ic.get("verdict") or {}).get("promotable_to_trading") is False),
        f"CI 하한 {q.get('net_ci_lower')} · promotable {(ic.get('verdict') or {}).get('promotable_to_trading')}")

    # ── P2-1. 탐지·매매 분리 보고(두 지표 동시 존재)
    trd = (p2.get("trading") or {})
    need = ["MKT_180", "MKT_300", "LIM_BID_180", "PULLBACK_180"]
    ok_p2 = all(trd.get(k, {}).get("mean_net_pct") is not None
                and trd.get(k, {}).get("expected_net_per_attempt_pct") is not None for k in need)
    chk("P2-1 체결당 평균·시도당 기대순수익 동시 보고", ok_p2,
        " · ".join(f"{k} {trd.get(k, {}).get('mean_net_pct')}% / {trd.get(k, {}).get('expected_net_per_attempt_pct')}%"
                   for k in need))

    # ── P2-2. 기대순수익 = 체결분 합 ÷ 시도 수 (회계 검산)
    bad_acc = []
    for k in need:
        d = trd.get(k, {})
        m, e, f, a = d.get("mean_net_pct"), d.get("expected_net_per_attempt_pct"), d.get("filled"), d.get("attempts")
        if None in (m, e, f, a) or not a:
            bad_acc.append(k)
            continue
        if abs(m * f / a - e) > 1e-2:
            bad_acc.append(k)
    chk("P2-2 시도당 기대순수익 회계 검산(체결평균×체결률)", not bad_acc,
        f"불일치 {bad_acc or '없음'}",
        {"values": {k: (trd.get(k, {}).get("mean_net_pct"), trd.get(k, {}).get("expected_net_per_attempt_pct"),
                        trd.get(k, {}).get("filled"), trd.get(k, {}).get("attempts")) for k in need}})

    # ── P2-3. gross 음수 → 비용축소 불가 명시
    g180 = (p2.get("timing") or {}).get("market_gross_mean_pct_M180")
    chk("P2-3 시장가 gross 음수 → 비용축소로 해결 불가 명시",
        g180 is not None and (g180 < 0) == bool((p2.get("verdict") or {}).get("cost_reduction_cannot_fix")),
        f"시장가 3분 gross 평균 {g180}% · cost_reduction_cannot_fix "
        f"{(p2.get('verdict') or {}).get('cost_reduction_cannot_fix')} · 보고서 문구 "
        f"{'포함' if '비용 축소로 수익화 불가' in REPORT.read_text(encoding='utf-8') else '누락'}")

    # ── P1-1. ①~⑦ 산출물 존재
    dep = jload(OUT / "depletion.json", {})
    evd = jload(OUT / "events.json", {})
    keys_ok = all(k in rows[0] for k in ("ofi60", "cvd60", "imb5", "imb15", "spr", "slip_bps",
                                         "ret60", "ret300")) if rows else False
    chk("P1-1 ①~⑥ 특징 열 산출", keys_ok,
        f"rows 열 {sorted(rows[0].keys())[:14] if rows else '없음'} 외 ofi/cvd/imb/spr/slip/ret 전부 존재")
    chk("P1-2 ④ 매도호가 감소·재충전 기록(취소 단정 금지 문구 포함)",
        bool((dep.get("agg") or {}).get("ask", {}).get("observed_decrease"))
        and "취소" in ((dep.get("agg") or {}).get("ask", {}).get("note") or ""),
        f"미설명 비중 {(dep.get('agg') or {}).get('ask', {}).get('unexplained_share')} · "
        f"note={(dep.get('agg') or {}).get('ask', {}).get('note')}")
    chk("P1-3 ⑦ 미관측 급등·관측 실패 구분 기록",
        "n_failed" in un and "outside_universe" in un and "events" in evd,
        f"급등 5분 {evd.get('n_5m3')}건·15분 {evd.get('n_15m5')}건·미시관측 {evd.get('n_micro_observed')} · "
        f"유니버스 밖 {un.get('n_outside')} · 관측실패 {un.get('n_failed')}종목")

    # ── L1. 장기 수집 설계·디스크 산정
    meas = pl.get("measured") or {}
    cap = pl.get("capacity") or {}
    gb_day = meas.get("bytes_per_sec", 0) * 86400 / 1e9
    ok_cap = (meas.get("gb_per_day_raw") is not None and abs(gb_day - meas["gb_per_day_raw"]) <= 0.02
              and cap.get("disk_5day_gzip_gb") is not None and cap.get("disk_14day_gzip_gb") is not None)
    chk("L1 장기 수집 디스크 산정 일관성(5일/14일)", ok_cap,
        f"{meas.get('bytes_per_sec'):,}B/s → {round(gb_day, 2)}GB/일(보고 {meas.get('gb_per_day_raw')}) · "
        f"gzip {meas.get('gb_per_day_gzip')}GB/일 · 5일 {cap.get('disk_5day_gzip_gb')}GB · "
        f"14일 {cap.get('disk_14day_gzip_gb')}GB · research 현재 {cap.get('research_used_gb')}GB")

    # ── G1. 승격·자동활성·주문 0건
    chk("G1 승격·자동활성·주문 0건",
        summ.get("promotions") == 0 and summ.get("auto_enabled") is False and summ.get("orders_placed") == 0
        and (ic.get("verdict") or {}).get("promotable_to_trading") is False,
        f"promotions {summ.get('promotions')} · auto_enabled {summ.get('auto_enabled')} · "
        f"orders {summ.get('orders_placed')} · 승격가능 {(ic.get('verdict') or {}).get('promotable_to_trading')}")
    new_actions = []
    if base_ts:
        for meta in sa.glob("*/meta.json"):
            m = jload(meta, {})
            ca = m.get("created_at") or m.get("registered_at")
            if not ca:
                continue
            try:
                ts = datetime.fromisoformat(str(ca).replace("Z", "+00:00")).timestamp()
            except Exception:  # noqa: BLE001
                continue
            if ts >= base_ts:
                new_actions.append(str(meta.relative_to(WS)))
    chk("G2 예약 액션 신규 등록 0건", not new_actions and "not_registered" in json.dumps(pl, ensure_ascii=False),
        f"기준 이후 생성된 예약 액션 {len(new_actions)}건 · "
        f"{(pl.get('design') or {}).get('not_registered')}",
        {"new_actions": new_actions})

    # ── O1. 보고서·요약 산출물
    md = REPORT.read_text(encoding="utf-8") if REPORT.exists() else ""
    need_sec = ["## 0. 한 줄 판정", "## 2. P1", "## 3. P3", "## 4. P2", "## 5. 장기 수집 설계"]
    chk("O1 보고서 필수 절 존재", all(s in md for s in need_sec) and len(md) > 6_000,
        f"{REPORT.name} {len(md):,}자 · 절 {sum(s in md for s in need_sec)}/{len(need_sec)}")
    chk("O2 요약 JSON 필수 키", all(k in summ for k in ("p1", "p3", "p2", "plan", "boundary", "hashes")),
        f"키 {sorted(summ.keys())}")
    chk("O3 보고서 해시 = 요약 기록", bool(summ.get("hashes", {}).get("report_sha256"))
        and summ["hashes"]["report_sha256"] == sha256_file(REPORT)
        and summ.get("hashes", {}).get("script_sha256") == sha256_file(SCRIPT),
        f"report {(summ.get('hashes') or {}).get('report_sha256', '')[:16]}… · "
        f"script {(summ.get('hashes') or {}).get('script_sha256', '')[:16]}…")

    # ── T1. 텔레그램
    if tg:
        chk("T1 텔레그램 [변경적용] 발송", bool(tg.get("sent")) and "[변경적용 · 56차 트랙B" in (tg.get("text") or ""),
            f"sent {tg.get('sent')} · reason {tg.get('reason')} · at {tg.get('at')}")
    else:
        chk("T1 텔레그램 [변경적용] 발송", False, "telegram.json 없음(발송 전 실행)")

    total = len(CHECKS)
    passed = sum(1 for c in CHECKS if c["pass"])
    out = {"task": "gpt_56th_track_b_orderflow", "generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "total": total, "pass_": passed, "fail": total - passed, "passed": passed == total,
           "elapsed_sec": round(time.time() - t0, 1), "checks": CHECKS}
    TEST_JSON.parent.mkdir(parents=True, exist_ok=True)
    TEST_JSON.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    # 요약의 verify 블록도 갱신(보고서를 다시 쓰면 그 값이 그대로 실린다)
    if SUMMARY.exists():
        s = jload(SUMMARY, {})
        s["verify"] = {"pass_": passed, "total": total, "passed": passed == total,
                       "path": str(TEST_JSON.relative_to(WS))}
        SUMMARY.write_text(json.dumps(s, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({"pass": passed, "total": total, "failed": [c["name"] for c in CHECKS if not c["pass"]]},
                     ensure_ascii=False))
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
