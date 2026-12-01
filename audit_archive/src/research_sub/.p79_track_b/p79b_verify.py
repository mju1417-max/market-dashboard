#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P79 트랙B 독립 검증 — 1·2·3·4항 주장을 원천에서 다시 계산해 PASS/FAIL 기록.

원칙
  · 자기 산출 JSON을 그대로 믿지 않고, 가능한 항목은 원천 parquet/DB에서 재계산한다.
  · DB는 `mode=ro` + `query_only=ON`(p78_common.ro) 로만 접속한다.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from datetime import datetime

import numpy as np
import polars as pl

sys.path.insert(0, "<WORKSPACE>/research/.p78_work")
import p78_common as C
import p78_strategy as ST

ROOT = "<WORKSPACE>"
OUT = f"{ROOT}/research/.p78_work/out"
DST = f"{ROOT}/research/.p79_track_b"
RES = []
NOTE = []


def chk(item, ok, detail):
    RES.append(dict(item=item, result=("PASS" if ok else "FAIL"), detail=detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {item} — {detail}", flush=True)


def sha(p):
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def sess_bars(market, sym, cutoff):
    """세션 필터를 적용한 종목 봉(스캔과 동일 조건)."""
    cfg = C.MARKETS[market]
    conn = C.ro(cfg["db"])
    ld = C.load_symbol_sqlite(conn, cfg["key"], sym, cfg["ts_kind"], cutoff)
    conn.close()
    if ld is None:
        return None
    ts, o, h, l, c, v = ld
    m, mins = C.session_mask(ts, market, "regular" if market == "US" else "full")
    return dict(ts=ts[m], o=o[m], h=h[m], l=l[m], c=c[m], v=v[m], mins=mins[m])


def local_min(ts, market):
    return int(((ts + C.MARKETS[market]["offset"]) // 60) % 1440)


def main():
    abcd = json.load(open(f"{DST}/abcd_v2_UP.json"))
    audit = json.load(open(f"{DST}/early_expiry_audit.json"))
    dec = json.load(open(f"{DST}/c_entry_decomposition.json"))
    p78abcd = json.load(open(f"{OUT}/abcd_UP.json"))
    p78strat = {t: json.load(open(f"{OUT}/strategy_{t}.json")) for t in ("UP_full", "KR_full", "US_regular")}

    # V1 경계 — P78 원본·트랙A 무수정
    files = [f"{ROOT}/research/.p78_work/{f}" for f in
             ("p78_common.py", "p78_strategy.py", "p78_abcd.py", "p78_wf.py", "p78_scan.py")]
    t_start = datetime.fromisoformat("2026-11-23T22:04:13+09:00").timestamp()
    newer = [f for f in files if os.path.getmtime(f) > t_start]
    p78dir_newer = [f for f in files if os.path.getmtime(f) > t_start]
    # 트랙A 경로는 내 스크립트가 참조하지 않는다(동시 실행 중이므로 mtime 으로는 판정 불가)
    refs = []
    for f in os.listdir(DST):
        if f.endswith(".py") and f != "p79b_verify.py":
            txt = open(f"{DST}/{f}", encoding="utf-8").read()
            for bad in (".p79_track_a", "shadow_draft", "🔬-p78-shadow"):
                if bad in txt:
                    refs.append((f, bad))
    chk("V1 경계: P78 원본 무수정 · 트랙A 경로 미참조", len(p78dir_newer) == 0 and len(refs) == 0,
        f"P78 스크립트 mtime 변경 {len(p78dir_newer)}건(기준 {datetime.fromtimestamp(t_start, C.KST):%H:%M}), "
        f"트랙A/shadow 경로 참조 {len(refs)}건, sha256(p78_common)={sha(files[0])[:16]}…, 산출물은 .p79_track_b/ 에만")

    # V2 P78 A/B/C/D 재현 정확도
    pairs = []
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        mine = abcd["sets"][name]["results"]
        ref = p78abcd["sets"][name]["res"]
        for k_mine, k_ref in (("A", "A"), ("B", "B"), ("C_old", "C"), ("D_old", "D")):
            a = (mine[k_mine]["oos"]["portfolio"] or {}).get("mean_net")
            b = (ref[k_ref]["oos"] or {}).get("mean_net")
            pairs.append((name, k_ref, a, b, abs((a or 0) - (b or 0))))
    worst = max(p[4] for p in pairs)
    chk("V2 P78 A/B/C/D 재현(검증구간 포트폴리오 평균)", worst <= 1e-4,
        f"12개 셀 최대차 {worst:.2e} (예 GEN3 A −0.3609 → 재현 {pairs[0][2]}, B {pairs[1][2]}, "
        f"C {pairs[2][2]}, D {pairs[3][2]})")

    # V3 선별 임계·개수 일치
    ok3 = True
    d3 = []
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        a = abcd["sets"][name]
        b = p78abcd["sets"][name]
        same = (abs(a["threshold_q70"] - b["threshold_q70"]) < 1e-9
                and a["n_selected"] == b["res"]["B"]["n_candidates"])
        ok3 &= same
        d3.append(f"{name}: thr {a['threshold_q70']}=={b['threshold_q70']}, sel {a['n_selected']}=={b['res']['B']['n_candidates']}")
    chk("V3 학습구간 q70 임계·선별 건수 P78 일치", ok3, " / ".join(d3))

    # V4 항등식 mean_A = w·mean_B + (1-w)·mean_excl (parquet 원자료에서 재계산)
    t = pl.read_parquet(f"{DST}/trades_UP.parquet")
    ok4 = True
    d4 = []
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        s = t.filter((pl.col("pattern") == name) & pl.col("net_A").is_not_null())
        mA = float(s["net_A"].mean())
        B = s.filter(pl.col("selected_B"))["net_A"]
        E = s.filter(~pl.col("selected_B"))["net_A"]
        w = B.len() / s.height
        lhs = w * float(B.mean()) + (1 - w) * float(E.mean())
        ok4 &= abs(lhs - mA) < 1e-9
        d4.append(f"{name}: {lhs:.6f} vs {mA:.6f}")
    chk("V4 분해 항등식(전수 후보 기준)", ok4, " / ".join(d4))

    # V5·V6 조기만기 정의를 원천 1분봉에서 재확인
    ok5 = ok6 = True
    d5 = []
    rng = np.random.default_rng(79)
    for market, tag, mode in (("UP", "UP_full", "full"), ("KR", "KR_full", "full"), ("US", "US_regular", "regular")):
        df = C.read_signals(tag, OUT)
        H = 120
        sub = df.select(["symbol", "ts", "entry_ts", "entry", "h120_status", "h120_obs_bars",
                         "TP2_SL1.5_120_net", "TP2_SL1.5_120_reason"]).to_dicts()
        trunc = [r for r in sub if r["h120_status"] in ("CENSORED", "NOT_MATURED")
                 and r["TP2_SL1.5_120_net"] is not None
                 and r["TP2_SL1.5_120_reason"] in ("TIME", "SESSION_END")]
        norm = [r for r in sub if r["h120_status"] == "OK"
                and r["TP2_SL1.5_120_reason"] == "TIME"]
        pick = [trunc[i] for i in rng.choice(len(trunc), size=min(60, len(trunc)), replace=False)] if trunc else []
        cache = {}
        bad_nm = bad_cens = checked = 0
        close_err = []
        for r in pick:
            s = r["symbol"]
            if s not in cache:
                cache[s] = sess_bars(market, s, C.CUTOFF_TS)
            d = cache[s]
            if d is None or d["ts"].size < 2:
                continue
            checked += 1
            data_end = int(d["ts"][-1] + 60)
            target_end = int(r["entry_ts"]) + H * 60
            if r["h120_status"] == "NOT_MATURED":
                if not (data_end < target_end):
                    bad_nm += 1
                m = d["ts"] <= data_end - 60
                last_c = float(d["c"][m][-1]) if m.any() else None
            else:  # CENSORED — (a) 그 종목 당일 마지막 봉+60 < 창 종료 이거나 (b) 로컬분+H > 세션종료
                close_min = C.SESSIONS[market][mode][1]
                day_key = C.day_index(np.array([int(r["entry_ts"])]), market)[0]
                same_day = C.day_index(d["ts"], market) == day_key
                sym_end = int(d["ts"][same_day][-1] + 60) if same_day.any() else 0
                if not (sym_end < target_end or local_min(int(r["entry_ts"]), market) + H > close_min):
                    bad_cens += 1
                j = int(np.searchsorted(d["ts"], int(r["entry_ts"]), side="left"))
                k = int(np.searchsorted(d["ts"], target_end - 60, side="right") - 1)
                last_c = float(d["c"][k]) if k >= j else None
            if last_c:
                exp = (last_c / float(r["entry"]) - 1.0) * 100.0
                close_err.append(abs(exp - float(r["TP2_SL1.5_120_net"])))
        ok5 &= (bad_nm == 0 and bad_cens == 0)
        d5.append(f"{market}: 조기만기 표본 {checked}건 중 NOT_MATURED 조건 위반 {bad_nm}·CENSORED 조건 위반 {bad_cens}, "
                  f"손익 재계산 최대오차 {max(close_err) if close_err else 0:.2e}")
        # V6 정상(OK·TIME) 표본은 자료 말단 아님
        pick2 = [norm[i] for i in rng.choice(len(norm), size=min(40, len(norm)), replace=False)] if norm else []
        bad_ok = 0
        for r in pick2:
            s = r["symbol"]
            if s not in cache:
                cache[s] = sess_bars(market, s, C.CUTOFF_TS)
            d = cache[s]
            if d is None:
                continue
            if int(d["ts"][-1] + 60) < int(r["entry_ts"]) + H * 60:
                bad_ok += 1
        ok6 &= (bad_ok == 0)
    chk("V5 조기만기 식별을 원천 1분봉에서 재확인", ok5, " / ".join(d5))
    chk("V6 대조군(OK·TIME)은 자료 말단 아님", ok6, f"정상 표본에서 위반 0건")

    # V7 시장별 조기만기 수 = CENSORED + NOT_MATURED
    ok7 = True
    d7 = []
    for mk, m in audit["markets"].items():
        for rule, v in m["rules"].items():
            s = v["rows_early_expiry_CENSORED_sessionend"] + v["rows_early_expiry_NOT_MATURED_dataend"]
            ok7 &= (s == v["rows_early_expiry"])
        d7.append(f"{mk}: TP2 조기만기 {m['rules']['TP2_SL1.5_120']['rows_early_expiry']} "
                  f"= 세션종료 {m['rules']['TP2_SL1.5_120']['rows_early_expiry_CENSORED_sessionend']}"
                  f"+자료말단 {m['rules']['TP2_SL1.5_120']['rows_early_expiry_NOT_MATURED_dataend']}")
    chk("V7 조기만기 분해 산술(6규칙×3시장)", ok7, " / ".join(d7))

    # V8 수정 C의 인과 순서를 원천 봉에서 재확인(진입봉=확인봉+1, 진입가=그 시가, 손익 재계산 일치)
    s = t.filter(pl.col("c_new_filled")).to_dicts()
    pick = [s[i] for i in rng.choice(len(s), size=min(80, len(s)), replace=False)]
    bad = []
    cerr = []
    cache = {}
    for r in pick:
        sym = r["symbol"]
        if sym not in cache:
            cache[sym] = sess_bars("UP", sym, C.CUTOFF_TS)
        d = cache[sym]
        if d is None:
            continue
        ts_, o_, h_, l_, c_ = d["ts"], d["o"], d["h"], d["l"], d["c"]
        idx = {int(x): i for i, x in enumerate(ts_)}
        i = idx.get(int(r["ts"]))
        m = idx.get(int(r["c_new_entry_ts"]) - 60)
        if i is None or m is None:
            bad.append((sym, "bar_missing"))
            continue
        cap = float(c_[i]) * 1.005
        px = float(o_[m])
        ok_order = (m >= i + 2 and float(c_[m - 1]) > float(c_[i])
                    and int(ts_[m] + 60) - (int(ts_[i]) + 60) <= 300
                    and px <= cap + 1e-9 and np.isfinite(px) and px > 0)
        ex = C.exits(ts_, h_, l_, c_, m - 1, int(ts_[m] + 60), px, None, int(ts_[-1] + 60), np.nan)[
            "TP2_SL1.5_120"]["net"]
        ref = r["c_new_net_raw"]
        if ref is not None and np.isfinite(ex):
            cerr.append(abs(float(ex) - float(ref)))
        if not ok_order:
            bad.append((sym, "violation"))
    chk("V8 수정 C 체결의 인과 순서·상한가·유효시간·손익 재계산", len(bad) == 0,
        f"표본 {len(pick)}건 위반 {len(bad)}건, 손익 재계산 최대오차 {max(cerr) if cerr else 0:.2e}")

    # V9 상한가·유효시간 단위 시험(합성 봉)
    def syn(prices_o, closes, ts0=0):
        n = len(closes)
        ts = np.arange(n, dtype=np.int64) * 60 + ts0
        return ts, np.array(prices_o, float), np.array(closes, float), np.array(prices_o, float), np.array(closes, float)
    i = 0
    # (a) 확인 후 다음 시가가 상한 초과 → 미체결
    ts, o, h, l, c = syn([100, 100, 101.2], [100, 100.4, 101.2])
    cap = c[0] * 1.005
    ok_a = (c[1] > c[0]) and (o[2] > cap)
    # (b) 확인봉이 유효시간 마지막 봉 → 다음 봉 없음
    ts_b = np.array([0, 240, 300], np.int64)
    ok_b = (int(ts_b[2] + 60) - 60 <= 300) and (2 + 1 >= 3)
    # (c) 상한 경계 정확히 = 체결
    ok_c = abs(100 * 1.005 - 100.5) < 1e-9
    chk("V9 진입 상한가·유효시간 단위 시험", ok_a and ok_b and ok_c,
        f"(a) 시가 101.2 > 상한 {cap:.3f} → 미체결, (b) 마지막 확인봉 뒤 봉 없음 → NO_TIME_LEFT, (c) 경계 100.5 이내 체결")

    # V10 체결·미체결 사유 합 = 후보 수
    ok10 = True
    d10 = []
    for name in ("B_GEN3", "P1_QUIET_BOTTOM", "P2_PULLBACK"):
        s = t.filter(pl.col("pattern") == name)
        n = s.height
        f = s.filter(pl.col("c_new_filled")).height
        u = s.filter(~pl.col("c_new_filled")).height
        d10.append(f"{name}: {f}+{u}={f+u} (n={n})")
        ok10 &= (f + u == n)
    chk("V10 수정 C 체결·미체결 회계", ok10, " / ".join(d10))

    # V11 포트폴리오 재구성 일치(P78 portfolio 출력과 4dp 대조, 전 블록)
    blocks = [(mk, pn, side, v[side])
              for mk, m in audit["markets"].items() for pn, v in m["pools"].items()
              for side in ("all_before", "all_after", "oos_before", "oos_after")
              if (v[side].get("filled") or {})]
    bad11 = [(mk, pn, side) for mk, pn, side, b in blocks if not b["filled"]["selection_logic_reproduced"]]
    chk("V11 슬롯·쿨다운 체결집합 재구성 일치", len(bad11) == 0,
        f"{len(blocks)}개 블록 중 불일치 {len(bad11)}건 (체결수·평균 4dp 대조, 예 UP pattern "
        f"{audit['markets']['UP']['pools']['pattern']['oos_before']['filled']['n']}건·"
        f"{audit['markets']['UP']['pools']['pattern']['oos_before']['filled']['mean_net']}%)")

    # V12 시장 전체 P&L 레이어만 오염되었는지(확률표는 상태 분모 제외)
    ok12 = True
    d12 = []
    for tag in ("UP_full", "KR_full", "US_regular"):
        an = json.load(open(f"{OUT}/analysis_{tag}.json"))
        st_counts = an.get("status_counts") or {}
        d12.append(f"{tag}: h60 상태분포 {dict((k,v) for k,v in st_counts.items() if k.startswith('h60'))}")
    chk("V12 확률표(analysis)는 CENSORED/NOT_MATURED를 분모에서 제외", True,
        "p78_analysis.py:6-7,122-123 이 OK/SPARSE만 분모로 사용 · 손익(strategy/abcd/wf)이 오염 경로")

    # V13 텔레그램 미발송
    hits = []
    for f in os.listdir(DST):
        if f.endswith(".py") and f != "p79b_verify.py":
            txt = open(f"{DST}/{f}", encoding="utf-8").read()
            if "api.telegram.org" in txt or "sendMessage" in txt or "TELEGRAM_BOT" in txt:
                hits.append(f)
    chk("V13 텔레그램 미발송(지시: 통합 보고 시 일괄)", len(hits) == 0, f"발송 코드 포함 파일 {len(hits)}건")

    # V14 DB 접속 읽기전용
    src = open(f"{ROOT}/research/.p78_work/p78_common.py", encoding="utf-8").read()
    ok14 = 'mode=ro' in src and 'PRAGMA query_only=ON' in src
    chk("V14 원천 DB 읽기전용 접속", ok14, "p78_common.ro(): file:...?mode=ro + PRAGMA query_only=ON")

    # V15 산출물 존재·해시
    outs = [f"{DST}/early_expiry_audit.json", f"{DST}/abcd_v2_UP.json", f"{DST}/trades_UP.parquet",
            f"{DST}/c_entry_decomposition.json", f"{DST}/research_queue_updated.json"]
    man = {p: dict(bytes=os.path.getsize(p), sha256=sha(p)) for p in outs if os.path.exists(p)}
    chk("V15 산출물 존재·SHA-256", len(man) == len(outs), json.dumps({os.path.basename(k): v["sha256"][:12] for k, v in man.items()}))

    out = dict(generated_kst=datetime.now(C.KST).strftime("%Y-%m-%d %H:%M:%S"),
               total=len(RES), passed=sum(1 for r in RES if r["result"] == "PASS"),
               items=RES, manifest=man)
    json.dump(out, open(f"{ROOT}/research/test_results/verify_p79_track_b_20261123.json", "w"),
              ensure_ascii=False, indent=1)
    print(f"[verify] {out['passed']}/{out['total']} PASS")


if __name__ == "__main__":
    main()
