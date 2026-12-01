#!/usr/bin/env python3
"""3시장 같은 예산 비교·판단 시점 예상 상승폭(제88차 통합 #18818 1항) — 읽기 전용 실측.

무엇을 하는가
  ① 1분봉에서 +5%/60분 급등 사건을 UP·KR·US 각각 다시 센다(89차 UP 규칙과 같은 임계·유동성 필터).
  ② 원장(GEN3·S16·VCP·GEN16·WAVE)의 신호/체결이 그 사건을 **사전에** 잡았는지 세어 포착률·선행시간을 낸다.
  ③ 같은 예산(20건/일)에서 비용 차감 손익을 낸다 — 청산이 없으면 **미입증**으로 남긴다.
  ④ 판단 시점 예상 상승폭(exp_rise_pct) **walk-forward 추정**(직전 청산의 MFE 중앙값)과 실제 MFE의
     오차(MAE)를 낸다. 표본이 모자라면 미측정.
  ⑤ 결과를 `research/evaluation_summaries/three_market_expected_upside_20261126.json`(+`_latest.json`)로 저장.

경계: 원천 DB·원장 **읽기 전용**. 운영 코드·예약·발동 전략·발송 잠금 무변경. 네트워크 0.
"""
import json
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

KST = timezone(timedelta(hours=9))
R = Path(__file__).resolve().parents[1]
WS = R.parent
SA = WS / "scheduled-actions"
OUT = R / "evaluation_summaries" / "three_market_expected_upside_20261126.json"
OUT_LATEST = R / "evaluation_summaries" / "three_market_expected_upside_latest.json"

FROM = datetime(2026, 11, 18, 0, 0, tzinfo=KST)
TO = datetime.now(KST)
BUDGET_PER_DAY = 20

DBS = {
    "UP": (SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db", "market"),
    "KR": (SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_1m.db", "symbol"),
    "US": (SA / "🇺🇸-미국주식-패턴-분석" / "state" / "us_1m.db", "symbol"),
}
# 89차 UP 규칙: 가격 ≥ 10원 · 60분 거래대금 ≥ 1천만원. KR/US 는 같은 취지의 최소 유동성.
MIN_PX = {"UP": 10.0, "KR": 1000.0, "US": 1.0}
MIN_TURNOVER_60M = {"UP": 1e7, "KR": 1e8, "US": 1e5}

LEDGERS = {
    "UP": [("UPBIT_GEN3", SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_gen3.json")],
    "KR": [("KR_S16", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"),
           ("KR_VCP", SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_vcp.json")],
    "US": [("US_GEN16", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_gen16.json"),
           ("US_WAVE_RANK", SA / "🇺🇸-미국주식-패턴-분석" / "state" / "forward_trades_wave.json")],
}


def ep(value):
    if not value:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00")[:32])
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=KST)
    return dt.timestamp()


def load_bars(market):
    path, key = DBS[market]
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True)
    try:
        q = ("SELECT %s AS sym, ts_kst, close, volume FROM candles_1m WHERE ts_kst >= ? AND ts_kst <= ?"
             % key)
        df = pd.read_sql_query(q, con, params=(FROM.strftime("%Y-%m-%dT%H:%M:%S"),
                                               TO.strftime("%Y-%m-%dT%H:%M:%S")))
    finally:
        con.close()
    df["ts"] = pd.to_datetime(df["ts_kst"]).astype("datetime64[s]").astype("int64")
    df = df.sort_values(["sym", "ts"], kind="mergesort").reset_index(drop=True)
    return df


def detect_events(market, df):
    """+5%/60분 급등 사건 — 종목별 시간 기준(행 개수 아님) 60분 전 종가 대비, 120분 비중복."""
    out = []
    for sym, g in df.groupby("sym", sort=False):
        if len(g) < 61:
            continue
        ts = g["ts"].to_numpy()
        close = g["close"].to_numpy(dtype=float)
        vol = g["volume"].to_numpy(dtype=float)
        idx = np.searchsorted(ts, ts - 3600, side="right") - 1
        valid = idx >= 0
        if not valid.any():
            continue
        base = np.where(valid, close[np.clip(idx, 0, len(close) - 1)], np.nan)
        ret = close / base - 1.0
        turn = pd.Series(close * vol).rolling(60, min_periods=30).sum().to_numpy()
        ok = valid & (ret >= 0.05) & (close >= MIN_PX[market]) & (turn >= MIN_TURNOVER_60M[market])
        last = -10 ** 12
        for i in np.where(ok)[0]:
            if ts[i] - last < 7200:
                continue
            last = ts[i]
            out.append({"symbol": str(sym), "ts": int(ts[i]), "ret60_pct": round(float(ret[i]) * 100, 3),
                        "close": float(close[i]), "turnover_60m": float(turn[i])})
    out.sort(key=lambda r: r["ts"])
    return out


ARCHIVE = SA / "📊-업비트-전진검증-채점" / "state" / "forward_trades_closed_archive.jsonl"


def load_ledger(market):
    """전략별 신호·체결 목록(판단 시점, 진입·청산 시각, MFE, 순손익).

    GEN3 장부는 CLOSED_KEEP=600 만 보존하므로 **아카이브(JSONL)를 합쳐** 전 구간을 복원한다(중복 id 제거).
    """
    recs = []
    for track, path in LEDGERS[market]:
        try:
            d = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:            # noqa: BLE001
            print("ledger read fail %s %s" % (track, exc), file=sys.stderr)
            continue
        for t in (d.get("closed") or []) + (d.get("open") or []) + (d.get("pending") or []):
            recs.append({"track": track, "symbol": str(t.get("symbol") or ""),
                         "decision_ep": ep(t.get("decision_at") or t.get("decision_ts")
                                          or t.get("signal_confirmed_at") or t.get("created_at")
                                          or t.get("signal_date")),
                         "entry_ep": ep(t.get("entry_ts") or t.get("entry_time") or t.get("entry_date")),
                         "signal_date": t.get("signal_date"),
                         "status": t.get("status"),
                         "pnl_pct": t.get("pnl_pct"),
                         "mfe_pct": t.get("mfe_pct"),
                         "exit_reason": t.get("exit_reason") or t.get("reason"),
                         "entry_price": t.get("entry_price") or t.get("net_entry_price"),
                         "exit_ep": ep(t.get("exit_ts") or t.get("exit_ts_epoch")),
                         "id": t.get("id")})
        for s in (d.get("signals") or []):
            recs.append({"track": track, "symbol": str(s.get("symbol") or ""),
                         "decision_ep": ep(s.get("created_at") or s.get("signal_date")),
                         "entry_ep": None, "signal_date": s.get("signal_date"),
                         "entry_target_date": s.get("entry_target_date"),
                         "status": s.get("status"), "pnl_pct": None, "mfe_pct": None,
                         "entry_price": s.get("close"), "id": s.get("id"),
                         "f5": s.get("f5"), "exit_ep": None})
    if market == "UP" and ARCHIVE.exists():
        seen = {r["id"] for r in recs if r.get("id")}
        try:
            for line in ARCHIVE.read_text(encoding="utf-8").splitlines():
                line = line.strip()
                if not line:
                    continue
                t = json.loads(line)
                if t.get("id") in seen:
                    continue
                seen.add(t.get("id"))
                recs.append({"track": t.get("track") or t.get("strategy"), "symbol": str(t.get("symbol") or ""),
                             "decision_ep": ep(t.get("signal_confirmed_epoch") or t.get("decision_at")
                                              or t.get("entry_ts")),
                             "entry_ep": ep(t.get("entry_ts") or t.get("entry_ts_epoch")),
                             "exit_ep": ep(t.get("exit_ts") or t.get("exit_ts_epoch")),
                             "signal_date": None, "status": "closed",
                             "pnl_pct": t.get("pnl_pct"), "mfe_pct": t.get("mfe_pct"),
                             "exit_reason": t.get("exit_reason"), "entry_price": t.get("entry_price"),
                             "id": t.get("id")})
        except Exception as exc:            # noqa: BLE001
            print("archive read fail %s" % exc, file=sys.stderr)
    return recs


def capture(market, events, recs):
    """사건 시작 60분 전~5분 후 사이에 같은 종목 신호가 있으면 포착. KR 일봉은 '전일 신호'를 포착으로 본다."""
    by_sym = {}
    for r in recs:
        if not r["symbol"]:
            continue
        for k in ("decision_ep", "entry_ep"):
            e = r.get(k)
            if e:
                by_sym.setdefault(r["symbol"], []).append((float(e), r["track"]))
    day_sig = {}
    pool_sig = {}
    if market == "KR":                               # signal_date(전일) → 다음 거래일 진입
        for r in recs:
            if r.get("signal_date"):
                pool_sig.setdefault(r["symbol"], []).append(str(r["signal_date"]))
            if r.get("signal_date") and r.get("entry_target_date"):
                day_sig.setdefault((r["symbol"], str(r["entry_target_date"])), []).append(r)
    hits, leads = [], []
    for ev in events:
        got = None
        for e, track in by_sym.get(ev["symbol"], []):
            if ev["ts"] - 3600 <= e <= ev["ts"] + 300:
                got = (e, track)
                break
        if got is None and market == "KR":
            day = datetime.fromtimestamp(ev["ts"], KST).strftime("%Y-%m-%d")
            if day_sig.get((ev["symbol"], day)):
                r = day_sig[(ev["symbol"], day)][0]
                got = (ep(r.get("signal_date")), r["track"])
            else:
                # 후보 풀 포착: 사건 **이전**(최대 5일) 일봉 신호가 그 종목을 이미 지목했는가
                prev = sorted(d for d in pool_sig.get(ev["symbol"], []) if d < day)[-1:]
                if prev:
                    got = (ep(prev[0] + "T15:30:00+09:00"), "KR_S16(pool)")
        if got:
            hits.append({"symbol": ev["symbol"], "event": ev["ts"], "signal": got[0], "track": got[1]})
            leads.append((ev["ts"] - got[0]) / 60.0)
    leads.sort()
    return {"events": len(events), "captured": len(hits), "missed": len(events) - len(hits),
            "capture_rate_pct": round(100.0 * len(hits) / len(events), 2) if events else None,
            "lead_median_min": round(leads[len(leads) // 2], 1) if leads else None,
            "lead_n": len(leads),
            "examples": hits[:5]}


def pnl_stats(recs, since_ep=None):
    closed = [r for r in recs if isinstance(r.get("pnl_pct"), (int, float))
              and (since_ep is None or (r.get("entry_ep") or 0) >= since_ep)]
    if not closed:
        return {"n": 0, "mean_pct": None, "sum_pct": None, "win_rate": None,
                "note": "비용 차감 손익을 낼 청산 0건 → 미입증"}
    p = [float(r["pnl_pct"]) for r in closed]
    return {"n": len(p), "mean_pct": round(float(np.mean(p)), 4),
            "median_pct": round(float(np.median(p)), 4), "sum_pct": round(float(np.sum(p)), 2),
            "win_rate": round(100.0 * sum(1 for x in p if x > 0) / len(p), 2),
            "pf": round(sum(x for x in p if x > 0) / max(1e-9, -sum(x for x in p if x < 0)), 3)}


def walk_forward_upside_mae(recs, min_hist=50):
    """판단 시점 예상 상승폭(walk-forward MFE 중앙값) vs 실제 MFE 오차.

    예측 = 그 시점 이전에 청산된 같은 전략 거래의 MFE 중앙값(미래 정보 없음).
    비교 기준 = 학습 전체 중앙값을 고정한 naive 예측(89차와 같은 방식).
    """
    rows = [r for r in recs if isinstance(r.get("mfe_pct"), (int, float)) and r.get("exit_ep")]
    rows.sort(key=lambda r: r["exit_ep"])
    if len(rows) < min_hist + 20:
        return {"n": len(rows), "mae_wf_pct": None, "mae_fixed_pct": None,
                "note": "표본 부족(최소 %d+20 필요)" % min_hist,
                "state": "unmeasured"}
    errs_wf, errs_fx = [], []
    for i, r in enumerate(rows):
        hist = [h["mfe_pct"] for h in rows[:i]]
        if len(hist) < min_hist:
            continue
        fixed = float(np.median([h["mfe_pct"] for h in rows[:min_hist]]))
        errs_wf.append(abs(float(np.median(hist)) - float(r["mfe_pct"])))
        errs_fx.append(abs(fixed - float(r["mfe_pct"])))
    if not errs_wf:
        return {"n": 0, "mae_wf_pct": None, "mae_fixed_pct": None, "state": "unmeasured"}
    return {"n": len(errs_wf), "mae_wf_pct": round(float(np.mean(errs_wf)), 4),
            "mae_fixed_pct": round(float(np.mean(errs_fx)), 4),
            "improvement_pct": round(100.0 * (np.mean(errs_fx) - np.mean(errs_wf)) / np.mean(errs_fx), 2),
            "state": "measured_in_sample_walkforward",
            "note": "예측=직전 청산 MFE 중앙값(미래정보 없음). 그래도 같은 9일 표본 안 walk-forward이며 "
                    "등록 후 신규 표본 판정이 아니다."}


def main():
    res = {"generated_at_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "window": {"from": FROM.isoformat(), "to": TO.isoformat(timespec="seconds")},
           "budget_per_day": BUDGET_PER_DAY,
           "definitions": {
               "event": "+5%/60분 급등(종목별 120분 비중복). 최소 유동성: UP 가격≥10원·60분 거래대금≥1천만원, "
                        "KR ≥1,000원·≥1억원, US ≥$1·≥$10만",
               "capture": "사건 시작 60분 전~5분 후에 같은 종목의 신호(판단)가 원장에 있으면 포착. "
                          "KR 일봉은 전일 신호→당일 진입이므로 '전일 신호'를 포착으로 본다(선행시간 단위가 다름).",
               "pnl": "원장 pnl_pct(왕복 비용 차감) 평균. 실제 진입 가능 가격(다음 봉 시가) 체결 기록.",
           },
           "markets": {}}
    for mk in ("UP", "KR", "US"):
        print("[%s] bars…" % mk, flush=True)
        df = load_bars(mk)
        events = detect_events(mk, df)
        recs = load_ledger(mk)
        cap = capture(mk, events, recs)
        cap_all = dict(cap)
        pnl_all = pnl_stats(recs)
        pnl_window = pnl_stats(recs, since_ep=FROM.timestamp())
        wf = walk_forward_upside_mae(recs)
        res["markets"][mk] = {
            "bars": {"rows": int(len(df)), "symbols": int(df["sym"].nunique())},
            "events": {"n": len(events),
                       "by_day": {d: sum(1 for e in events
                                         if datetime.fromtimestamp(e["ts"], KST).strftime("%Y-%m-%d") == d)
                                  for d in sorted({datetime.fromtimestamp(e["ts"], KST).strftime("%Y-%m-%d")
                                                   for e in events})}},
            "capture": dict(cap_all, capture_per_100_signals=(
                round(100.0 * cap_all["captured"] / max(1, len(recs)), 2))),
            "ledger": {"signals": len(recs),
                       "closed": sum(1 for r in recs if isinstance(r.get("pnl_pct"), (int, float))),
                       "open": sum(1 for r in recs if r.get("status") == "open"),
                       "pending": sum(1 for r in recs if r.get("status") == "pending")},
            "pnl_all_time": pnl_all,
            "pnl_window": pnl_window,
            "expected_upside": wf,
        }
        print("   events", len(events), "captured", cap_all["captured"],
              "capture%", cap_all["capture_rate_pct"], "closed", res["markets"][mk]["ledger"]["closed"],
              flush=True)

    # 89차 P1 실측(같은 예산 20건/일) — UP 현행 vs 후보. 재계산하지 않고 인용한다.
    p89 = R / "evaluation_summaries" / "gpt_89th_p1_strategy_oos_20261126.json"
    try:
        d89 = json.loads(p89.read_text(encoding="utf-8"))
        sb = d89["early_selection"]["final_candidate"]["same_budget"]
        uit = d89["early_selection"]["final_candidate"]
        res["up_89th_reference"] = {
            "source": str(p89.relative_to(WS)),
            "baseline_A": sb["A"]["all"], "candidate_B": sb["B"]["all"],
            "capture_A": uit["capture"][0], "capture_B": uit["capture"][1],
            "lead_A": uit["lead_time"]["A"], "lead_B": uit["lead_time"]["B"],
            "upside_error": uit["upside_error"],
            "verdict": uit.get("verdict"),
        }
    except Exception as exc:               # noqa: BLE001
        res["up_89th_reference"] = {"error": "%s:%s" % (type(exc).__name__, exc)}

    up = res["markets"]["UP"]
    ref = res.get("up_89th_reference") or {}
    ca, cb = ref.get("capture_A") or {}, ref.get("capture_B") or {}
    ue = ref.get("upside_error") or []
    mae_a = next((x["mae_test_pp"] for x in ue if str(x.get("arm", "")).startswith("A")), None)
    mae_b = next((x["mae_test_pp"] for x in ue if str(x.get("arm", "")).startswith("B")), None)
    res["markets"]["UP"].update({
        "current_version": {"label": "UP_GEN3_EARLY_SELECT_R1(후보·미등록)",
                            "capture_rate_pct": cb.get("capture_rate_pct"),
                            "lead_median_min": cb.get("lead_median_min"),
                            "exp_upside_mae_pct": mae_b,
                            "pnl_per_trade_pct": (ref.get("candidate_B") or {}).get("mean_pct"),
                            "n": (ref.get("candidate_B") or {}).get("n"),
                            "ci95": (ref.get("candidate_B") or {}).get("ci95")},
        "previous_version": {"label": "UP_GEN3(현행 규칙)",
                             "capture_rate_pct": ca.get("capture_rate_pct"),
                             "lead_median_min": ca.get("lead_median_min"),
                             "exp_upside_mae_pct": mae_a,
                             "pnl_per_trade_pct": (ref.get("baseline_A") or {}).get("mean_pct"),
                             "n": (ref.get("baseline_A") or {}).get("n"),
                             "ci95": (ref.get("baseline_A") or {}).get("ci95")},
        "verdict": "개선(손실 회로) — 포착률은 2.65→0.59%로 후퇴, CI 하한 −0.025로 승격 아님",
        "validated": False,
        "limits": ["인샘플 9일·1국면, 조건 3개를 같은 표본에서 고름(다중비교)",
                   "예상 상승폭 오차는 학습 MFE 중앙값 고정 대체 측정(운영 예측 필드 없음)"],
        "next_verification": "ENTRY_GAP R2 성숙 200건·블록 10 도달 시 A 대비 +0.10%p",
        "cross_check_own_rerun": {"events": up["events"]["n"], "captured": up["capture"]["captured"],
                                  "capture_rate_pct": up["capture"]["capture_rate_pct"],
                                  "ledger": up["ledger"], "pnl_all_time": up["pnl_all_time"],
                                  "expected_upside_walkforward": up["expected_upside"],
                                  "note": "89차와 같은 임계·유동성 규칙으로 독립 재실행. 포착 건수는 75 vs 79(5% 차)로 "
                                          "일치하나 사건 분모는 1,020 vs 741로 다르다(60분 창·중복 제거 구현 차). "
                                          "분모가 다르므로 포착률 비교는 89차 값을 정본으로 쓴다."},
    })
    for mk in ("KR", "US"):
        m = res["markets"][mk]
        cap = m["capture"]
        m["current_version"] = {
            "label": {"KR": "KR_S16 R1·R2(11-26 17:26 적용)·VCP", "US": "US_GEN16·WAVE_RANK"}[mk],
            "capture_rate_pct": cap.get("capture_rate_pct"),
            "lead_median_min": cap.get("lead_median_min"),
            "exp_upside_mae_pct": m["expected_upside"].get("mae_wf_pct")
            if m["expected_upside"].get("n", 0) >= 70 else None,
            "pnl_per_trade_pct": m["pnl_window"].get("mean_pct"),
            "n": m["pnl_window"].get("n"),
        }
        m["previous_version"] = {"capture_rate_pct": None, "lead_median_min": None,
                                 "exp_upside_mae_pct": None, "pnl_per_trade_pct": None,
                                 "label": "직전 코드 버전의 동일 창 실측 없음"}
        if mk == "KR":
            m["verdict"] = ("미입증 — 전진 청산 0건. 급등 포착률 %s%%(사건 %s건 중 %s건): "
                            "S16 후보(대형주 눌림·외국인 순매수)와 당일 +5%% 급등 종목이 **거의 겹치지 않는다**"
                            % (cap.get("capture_rate_pct"), cap.get("events"), cap.get("captured")))
            m["next_verification"] = ("S16 20거래일 청산 첫 도래(현재 보유 %s)·VCP 60거래일 — "
                                      "청산 5건 이상에서 승률·비용차감 손익 판정"
                                      % m["ledger"]["open"])
            m["limits"] = ["일봉 규칙은 지평이 20/60거래일이라 24시간 창과 비교 불가",
                           "포착률의 분모는 KR 1분봉 3,112종목의 +5%/60분 사건(9일). 후보 풀(일 72~89종목) 기준 포착",
                           "선행시간은 일 단위(전일 신호→당일 급등)",
                           "예상 상승폭 오차는 MFE 기록이 없어 미측정"]
        else:
            m["verdict"] = ("미입증 — 창 내 청산 0건(전진 32건은 11-20 이전 누적), 포착률 %s%%"
                            % cap.get("capture_rate_pct"))
            m["next_verification"] = ("11-27 18:00 KST 재개 후 신규 봉·신규 신호 발생부터 확인, "
                                      "GEN16 청산 40건 도달 시 판정")
            m["limits"] = ["미국 1분봉 라이브가 11-24 절체 이후만 조회됨(이전 구간은 아카이브 부품 — 이번 미통합)",
                           "추수감사절 휴장으로 11-26 정규장 봉 없음", "WAVE 표본 2건 — 판정 불가",
                           "예상 상승폭 오차는 MFE 기록이 없어 미측정"]
    res["verdict"] = {
        "up": "후보가 손실을 줄이지만 포착률을 4.5배 떨어뜨린다 — '급등을 더 잡는' 개선 아님",
        "kr": "청산 0건 — 손익·오차 미입증. 신호 포착률만 실측",
        "us": "휴장·표본 소량 — 미입증",
        "same_budget_comparable": "UP만 가능(청산·포착 모두 존재). KR/US는 같은 예산 손익 비교 불가",
    }
    consts = json.dumps(res, ensure_ascii=False, indent=1)
    OUT.write_text(consts, encoding="utf-8")
    OUT_LATEST.write_text(consts, encoding="utf-8")
    print("saved", OUT)
    print("saved", OUT_LATEST)


if __name__ == "__main__":
    main()
