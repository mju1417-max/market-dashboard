#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P77 트랙A 3-A — 급등 사건 분모 통일.

목적
  1) 기존 보고서의 `three_groups.UP` 519건과 `missing_structure` 573건이 왜 달랐는지
     원본 스크립트(p75_08_groups.py / p75_13_missed.py) 그대로 재현해 분해한다.
  2) 시간범위·대상종목·중복제거·시점·event_id를 하나로 통일한 뒤
     UP·KR·US 고유 급등 사건 수·포착/미포착·패턴 비중을 재계산한다.

경계
  · 원천은 research/.p75_analysis/out/surges_*.parquet (p75_02b가 1분봉 DB에서 read-only로 산출)과
    scheduled-actions/*/state/forward_trades_*.json (전진 원장, 읽기 전용)뿐이다.
  · 쓰기는 research/.p77_track_a/ 아래로만 한다.  운영 파일 수정 0, 예약 0, 거래 0.
"""
import json, os
from datetime import datetime, timezone, timedelta
import numpy as np
import polars as pl

ROOT = "<WORKSPACE>"
OUT75 = f"{ROOT}/research/.p75_analysis/out"
OUT = f"{ROOT}/research/.p77_track_a"
KST = timezone(timedelta(hours=9))
os.makedirs(OUT, exist_ok=True)

SA = f"{ROOT}/scheduled-actions"
LEDGERS = {
    "UPBIT_GEN2":   (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen2.json", "UP"),
    "UPBIT_GEN3":   (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_gen3.json", "UP"),
    "UP_ZVOL_GATE": (f"{SA}/📊-업비트-전진검증-채점/state/forward_trades_zvol.json", "UP"),
    "KR_S16":       (f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_s16.json", "KR"),
    "KR_VCP":       (f"{SA}/🇰🇷-한국주식-패턴-분석/state/forward_trades_kr_vcp.json", "KR"),
    "US_GEN16":     (f"{SA}/🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json", "US"),
    "US_WAVE_RANK": (f"{SA}/🇺🇸-미국주식-패턴-분석/state/forward_trades_wave.json", "US"),
}

MATCH_BEFORE, MATCH_AFTER = 900, 300     # p75 규칙 그대로: 사건 앵커 -15분 ~ +5분 신호
KST_ = lambda e: datetime.fromtimestamp(int(e), KST).strftime("%Y-%m-%d %H:%M:%S")


# ─────────────────────────────────────────────── 원장 로드
def load_ledger(path):
    d = json.load(open(path))
    sig, recs = {}, []
    for key in ("closed", "open", "pending", "expired"):
        for r in (d.get(key) or []):
            se = r.get("signal_bar_epoch") or r.get("entry_ts_epoch")
            if not se:
                continue
            se = int(se)
            recs.append(dict(track=d.get("track") or os.path.basename(path), status=key,
                             symbol=r.get("symbol"), signal_epoch=se,
                             first_received_epoch=r.get("first_received_epoch"),
                             decision_epoch=r.get("decision_epoch"),
                             entry_epoch=r.get("entry_ts_epoch")))
            sig.setdefault(r.get("symbol"), []).append(se)
    return dict(start=(d.get("forward_started_at") or d.get("started_at")),
                last_run=d.get("last_run_at"), sig=sig, recs=recs,
                n_closed=len(d.get("closed") or []), n_open=len(d.get("open") or []),
                n_pending=len(d.get("pending") or []))


def to_epoch(s):
    if s is None:
        return None
    s = s.replace("+09:00", "")
    dt = datetime.strptime(s[:19], "%Y-%m-%dT%H:%M:%S")
    # 원장 표기는 KST (GEN3: forward_started_at '2026-11-18T17:29:11' = KST)
    return int(dt.replace(tzinfo=KST).timestamp())


# ─────────────────────────────────────────────── 포착 판정
def capture(events, sig, before=MATCH_BEFORE, after=MATCH_AFTER):
    cap, miss = [], []
    for e in events:
        ss = sig.get(e["symbol"], [])
        (cap if any(e["ts"] - before <= s <= e["ts"] + after for s in ss) else miss).append(e)
    return cap, miss


def lead_capture(events, sig, lo_min=5, hi_min=60):
    """사건 앵커 5~60분 전 신호만 인정(사전포착 정의, p76 event_recall 정합)."""
    cap, miss = [], []
    for e in events:
        ss = sig.get(e["symbol"], [])
        ok = [s for s in ss if lo_min * 60 <= e["ts"] - s <= hi_min * 60]
        (cap if ok else miss).append(e)
    return cap, miss


# ─────────────────────────────────────────────── 패턴 분류(p75_13 정의 그대로)
def bucket(r):
    r15, vx = r.get("ret_15"), r.get("volx_5")
    if r15 is None or vx is None or not np.isfinite(r15) or not np.isfinite(vx):
        return "NA"
    if r15 > 1 and vx >= 1.5:
        return "①이미 급등중(모멘텀)"
    if r15 > 1:
        return "②완만한 상승"
    if r15 < -1:
        return "③눌림/하락 후 반등"
    return "④횡보(조용한 바닥)"


def state_mix(rows):
    if not rows:
        return {}
    d = {}
    for r in rows:
        d.setdefault(bucket(r), []).append(r)
    return {k: dict(n=len(v), share=round(len(v) / len(rows), 4),
                    median_gain30=round(float(np.median([x["gain30"] for x in v])), 3))
            for k, v in sorted(d.items())}


def med(rows, k):
    v = [r[k] for r in rows if r.get(k) is not None and np.isfinite(r[k])]
    return round(float(np.median(v)), 4) if v else None


def main():
    led = {k: load_ledger(p) for k, (p, _) in LEDGERS.items()}
    g3 = led["UPBIT_GEN3"]
    up_all_sig = {}
    for k in ("UPBIT_GEN2", "UPBIT_GEN3", "UP_ZVOL_GATE"):
        for s, v in led[k]["sig"].items():
            up_all_sig.setdefault(s, []).extend(v)
    us_all_sig = {}
    for k in ("US_GEN16", "US_WAVE_RANK"):
        for s, v in led[k]["sig"].items():
            us_all_sig.setdefault(s, []).extend(v)

    ev = {m: pl.read_parquet(f"{OUT75}/surges_{m}.parquet").to_dicts() for m in ("UP", "KR", "US")}
    res = {"generated_kst": datetime.now(KST).isoformat(timespec="seconds"),
           "boundary": {"read_only_sources": [f"{OUT75}/surges_*.parquet", "scheduled-actions/*/state/forward_trades_*.json"],
                        "writes": OUT, "trading": False, "orders": False}}

    # ── 1) 재현: 519 / 573
    lo8 = int(np.datetime64("2026-11-18T10:54:59").astype("datetime64[s]").astype("int64"))  # p75_08 (naive→UTC)
    lo13 = 1794960000                                                                          # p75_13
    grid = {}
    for name, cover, sig, src in (
            ("p75_08_groups", lo8, up_all_sig, "UP 7원장 전체 신호(실제로는 GEN2/GEN3/ZVOL)"),
            ("p75_13_missed", lo13, g3["sig"], "UPBIT_GEN3 단일"),
            ("decomp_g3_lo8", lo8, g3["sig"], "UPBIT_GEN3 단일"),
            ("decomp_all_lo13", lo13, up_all_sig, "UP 3원장 전체")):
        sub = [e for e in ev["UP"] if e["ts"] >= cover]
        cap, miss = capture(sub, sig)
        grid[name] = dict(cover_epoch=cover, cover_kst=KST_(cover), signal_source=src,
                          n_events=len(sub), captured=len(cap), missed=len(miss),
                          miss_rate=round(len(miss) / len(sub), 4) if sub else None)
    res["reproduction_519_573"] = grid

    # ── US 269건 재현(p75_08: COVER US '2026-11-17T21:41:27' naive→UTC, US 2원장 신호 전체)
    lo_us8 = int(np.datetime64("2026-11-17T21:41:27").astype("datetime64[s]").astype("int64"))
    us_sub = [e for e in ev["US"] if e["ts"] >= lo_us8]
    us_cap, us_miss = capture(us_sub, us_all_sig)
    res["reproduction_US_269"] = dict(cover_epoch=lo_us8, cover_kst=KST_(lo_us8), n_events=len(us_sub),
                                      captured=len(us_cap), missed=len(us_miss),
                                      miss_rate=round(len(us_miss) / len(us_sub), 4) if us_sub else None)

    # GEN2 원장의 forward_started_at 이 519의 cover 문자열의 출처임을 기록
    res["cover_origin"] = dict(
        p75_08_cover_epoch=lo8, p75_08_cover_kst=KST_(lo8),
        gen2_forward_started_at=led["UPBIT_GEN2"]["start"],
        note=("p75_08 은 COVER['UP']='2026-11-18T10:54:59'(GEN2 원장 forward_started_at)를 "
              "np.datetime64 로 파싱해 UTC 로 해석 → 실제 KST 19:54:59. p75_13 은 1794960000 = KST 09:00."),
        p75_13_cover_epoch=lo13, p75_13_cover_kst=KST_(lo13))

    # ── 2) 통일 기준
    #  시간범위: 시장별 '실제 첫 전진 신호 시각' 이후(그 전은 알림이 존재할 수 없음)
    #  대상종목: 1분봉 DB에 봉이 있는 전 종목
    #  중복제거: p75_02b 정의(종목별 60분 쿨다운, 60분 공백 블록 분리) — event_id = market|symbol|anchor_ts
    #  시점: 앵커 = 기준봉 종가 시각 t, 상승은 (t, t+30분] 고가 기준
    def unify(market, sig, cover, sig_label, sig_note):
        sub = sorted([e for e in ev[market] if e["ts"] >= cover], key=lambda x: (x["symbol"], x["ts"]))
        for e in sub:
            e["event_id"] = f"{market}|{e['symbol']}|{e['ts']}"
        ids = [e["event_id"] for e in sub]
        cap, miss = capture(sub, sig) if sig else ([], sub)
        cap2, miss2 = lead_capture(sub, sig) if sig else ([], sub)
        d = dict(market=market, window_start_epoch=cover, window_start_kst=KST_(cover),
                 window_end_kst=KST_(max(e["ts"] for e in sub)) if sub else None,
                 symbols_with_events=len({e["symbol"] for e in sub}),
                 n_events=len(sub), event_id_unique=len(set(ids)) == len(ids),
                 alert_source=sig_label, alert_note=sig_note,
                 n_alert_signals=sum(len(v) for v in sig.values()) if sig else 0,
                 captured=len(cap) if sig else None,
                 captured_definition="-15분~+5분 신호 존재" if sig else "산출 불가(수신 원장 없음)",
                 miss_rate=round(len(miss) / len(sub), 6) if sig else None,
                 captured_strict_5to60=len(cap2) if sig else None,
                 miss_rate_strict=round(len(miss2) / len(sub), 6) if sig else None,
                 pattern_mix_all=state_mix(sub),
                 pattern_mix_captured=state_mix(cap) if sig else None,
                 pattern_mix_missed=state_mix(miss) if sig else None,
                 captured_vs_missed={k: dict(captured=med(cap, k), missed=med(miss, k))
                                     for k in ("ret_5", "ret_15", "ret_60", "volx_5", "upper_wick_5",
                                               "turnover_60", "rng_comp", "dist_hi60")} if sig else None)
        return d, sub

    up_cover = int(min(r["signal_epoch"] for r in g3["recs"]))       # 실제 첫 GEN3 신호
    kr_cover = to_epoch(led["KR_S16"]["start"])
    us_cover = int(min(r["signal_epoch"] for r in led["US_GEN16"]["recs"]))
    res["up_first_signal_kst"] = KST_(up_cover)
    res["us_first_signal_kst"] = KST_(us_cover)
    res["kr_forward_start_kst"] = KST_(kr_cover)

    d_up, ev_up = unify("UP", g3["sig"], up_cover, "UPBIT_GEN3",
                        "실제 운용 중인 단일 전략. GEN2/ZVOL 신호는 별도 민감도로 분리.")
    d_kr, ev_kr = unify("KR", None, kr_cover, "없음",
                        "KR_S16/VCP 는 신호 시각 원장이 없어(대기 28·보유 2) 포착률 산출 불가.")
    d_us, ev_us = unify("US", us_all_sig, us_cover, "US_GEN16 + US_WAVE_RANK",
                        "미국은 GEN16 34 + WAVE 2 신호. 수신 영수증은 없음(원장 시각만).")
    # 민감도: UP 전략 전체 신호
    d_up_all, _ = unify("UP", up_all_sig, up_cover, "UP 3전략 전체", "민감도(참고)")
    for k in ("captured", "miss_rate", "captured_strict_5to60", "miss_rate_strict"):
        d_up_all[k] = d_up_all[k]
    res["unified"] = {"UP": d_up, "KR": d_kr, "US": d_us}
    res["unified_sensitivity_UP_all_strategies"] = {k: d_up_all[k] for k in
        ("n_events", "captured", "miss_rate", "captured_strict_5to60", "miss_rate_strict")}

    # ── 3) 보고서 C-1(전체 구간)과의 reconciliation
    res["reconciliation_db_span"] = {m: dict(n_events_full_span=len(ev[m]),
                                             n_events_in_cover={"UP": d_up, "KR": d_kr, "US": d_us}[m]["n_events"],
                                             note="C-1 표는 전체 구간, C-3/D 는 전진 원장 가동 구간")
                                     for m in ("UP", "KR", "US")}

    # ── 4) 이벤트 원장 저장(감사 재현용)
    pl.DataFrame([{k: e.get(k) for k in ("market", "symbol", "ts", "ts_kst", "gain30", "event_id",
                                         "ret_5", "ret_15", "ret_60", "volx_5", "upper_wick_5",
                                         "turnover_60", "rng_comp", "dist_hi60")}
                  for e in (ev_up + ev_kr + ev_us)]).write_parquet(f"{OUT}/events_unified.parquet")

    json.dump(res, open(f"{OUT}/s01_denominator.json", "w"), ensure_ascii=False, indent=1)
    print(json.dumps({k: res[k] for k in ("reproduction_519_573", "cover_origin")}, ensure_ascii=False, indent=1))
    for m in ("UP", "KR", "US"):
        d = res["unified"][m]
        print(m, "n", d["n_events"], "cap", d["captured"], "miss", d["miss_rate"], "strict", d["captured_strict_5to60"],
              "| mix", {k: v["share"] for k, v in d["pattern_mix_all"].items()})
    print("UP all-strategy sensitivity", res["unified_sensitivity_UP_all_strategies"])


if __name__ == "__main__":
    main()
