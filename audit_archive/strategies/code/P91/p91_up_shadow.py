#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""91차 P91_UP_DIPRESUME_R1 — UP 상승 지속 Shadow 전진(비거래·관측 전용).

한 회차(tick):
  1) 운영 1분봉 DB(upbit_1m.db, mode=ro)에서 마지막 처리 봉 이후 신규 확정 봉만 읽는다.
  2) 각 봉의 트레일링 특징(online_evaluator.compute_feats와 동일 정의)을 계산해 고정 규칙을 적용한다.
     규칙: ret30 >= 0.00527705  and  ret5 <= -0.00666667  and  vcontract <= 0.81020123
  3) 예산(하루 20건 FIFO)·종목 30분 쿨다운을 적용해 신호를 남긴다.
  4) 대기 신호는 **다음 1분봉 시가**로 체결(봉이 실제로 있을 때만), 5분 내 봉이 없으면 EXPIRED_NO_FILL.
  5) 진입 60분 뒤 종가로 청산하고 왕복 0.1999%를 차감한다.
  쓰기는 state/ 안에서만. 어떤 것도 외부로 보내지 않는다.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import sys
import time

import numpy as np

WS = "<WORKSPACE>"
UP_DB = os.path.join(WS, "scheduled-actions", "📈-업비트-모의투자-분석", "state", "upbit_1m.db")
KST = dt.timezone(dt.timedelta(hours=9))
RULE_ID = "P91_UP_DIPRESUME_R1"
VERSION = "p91/1.0.0"
CONDS = [dict(col="ret30", idx=2, op=">=", thr=0.00527705),
         dict(col="ret5", idx=0, op="<=", thr=-0.00666667),
         dict(col="vcontract", idx=9, op="<=", thr=0.81020123)]
FEE = 0.0005
SLIP = 0.0005
BUDGET_PER_DAY = 20
COOLDOWN_SEC = 1800
HOLD_MIN = 60
FILL_WINDOW_SEC = 300
PRICE_MIN = 10.0          # 검증과 동일 유니버스(가격 ≥ 10원)
TV60_MIN = 1e7            # 검증과 동일 유니버스(60분 거래대금 ≥ 1천만원)
VERIFY_PLAN = dict(min_labelled=200, min_days=10, ci_lower_gt=0.0, pf_gt=1.05, excl_top3_gt=0.0,
                   note="91차 사전등록 — 비거래 관측 전용, 승격 없음. live_enabled=false 유지.")
# 예상 상승폭: 91차는 **신호별 예측식을 만들지 않았다**(관측된 것은 실현 최고 상승폭의 중앙값뿐).
# 그래서 신호에는 per-signal 예상값을 '미측정'으로 남기고, 판단 시점에 쓸 수 있는 고정 참조값만 병기한다.
#   · reference_max_rise_pct = 91차 발견(IS) 구간 실현 60분 최고 상승폭 중앙값 3.38% (예측식 아님)
#   · realized_max_rise_pct   = 이 신호의 진입~60분 최고가 상승폭(청산 뒤 채워진다)
EXPECTED_RISE = dict(per_signal_model="미측정",
                     reference_max_rise_pct=3.38,
                     reference_version="P91_EXPUP_REF1",
                     reference_basis="91차 IS(2026-11-09~22) 실현 60분 최고 상승폭 중앙값 — 예측식이 아니라 기준값",
                     note="신호별 예상 상승폭 예측식이 없어 판단 시점 값은 미측정으로 남긴다. 참조값과 실현값만 비교한다.")
TIER = "전진검증 중 · 비거래"


def now_s():
    return int(time.time())


def iso(ts=None):
    return dt.datetime.fromtimestamp(ts or now_s(), KST).strftime("%Y-%m-%dT%H:%M:%S")


def log_state(state_dir, line):
    p = os.path.join(state_dir, "tick.log")
    with open(p, "a", encoding="utf-8") as fh:
        fh.write(line + "\n")
    try:
        if os.path.getsize(p) > 400_000:
            lines = open(p, encoding="utf-8").read().splitlines()[-2000:]
            open(p, "w", encoding="utf-8").write("\n".join(lines) + "\n")
    except OSError:
        pass


def load_ledger(path):
    if os.path.exists(path):
        try:
            return json.load(open(path, encoding="utf-8"))
        except Exception:
            os.replace(path, path + ".corrupt")
    return dict(version=VERSION, rule_id=RULE_ID, conds=CONDS, registered_at=iso(), registered_epoch=now_s(),
                fee_roundtrip_pct=round((1 - (1 - FEE) * (1 - SLIP)) * 2 * 100, 4),
                verify_plan=VERIFY_PLAN, last_bar_ts=None, symbols_cursor=0,
                signals=[], last_tick_at=None, last_status=None, stats={})


def save_ledger(path, d):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(d, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def segments(ts, maxgap=90):
    n = len(ts)
    if n == 0:
        return []
    br = np.where(np.diff(ts) > maxgap)[0]
    b = np.concatenate([[-1], br, [n - 1]])
    return [(int(b[k] + 1), int(b[k + 1] + 1)) for k in range(len(b) - 1)]


def swv(a, w):
    """window max/min helper — online_evaluator 와 같은 정의(여기선 최대/최소만 필요)."""
    s = np.concatenate([[0.0], np.cumsum(a)])
    E = np.concatenate([[0.0], np.cumsum(a * a)])
    return s, E


def feats_at(ts, o, h, l, c, v, tv, i):
    """online_evaluator.compute_feats 중 이 규칙이 쓰는 열(ret5, ret30, vcontract)만 동일 정의로 계산."""
    i = np.asarray(i, dtype=np.int64)
    if len(i) == 0:
        return np.zeros((0, 18), np.float32)
    r1 = np.diff(np.log(np.maximum(c, 1e-12)))
    pv1 = np.concatenate([[0.0], np.cumsum(r1)])
    pv2 = np.concatenate([[0.0], np.cumsum(r1 * r1)])
    ret5 = c[i] / np.maximum(c[i - 5], 1e-12) - 1.0
    ret30 = c[i] / np.maximum(c[i - 30], 1e-12) - 1.0

    def stdw(w):
        a = np.maximum(i - w, 0)
        n = np.maximum(i - a, 1)
        m = (pv1[i] - pv1[a]) / n
        return np.sqrt(np.maximum((pv2[i] - pv2[a]) / n - m * m, 0.0))
    vcontract = stdw(15) / np.maximum(stdw(60), 1e-6)
    F = np.zeros((len(i), 18), np.float32)
    F[:, 0] = ret5
    F[:, 2] = ret30
    F[:, 9] = vcontract
    return F


def mask_of(F):
    m = np.ones(len(F), bool)
    for cnd in CONDS:
        x = F[:, cnd["idx"]]
        m &= (x >= cnd["thr"]) if cnd["op"] == ">=" else (x <= cnd["thr"])
    return m


def tick(state_dir, asof=None):
    t0 = time.monotonic()
    os.makedirs(state_dir, exist_ok=True)
    path = os.path.join(state_dir, "p91_up_shadow.json")
    L = load_ledger(path)
    now = int(asof) if asof else now_s()
    if asof and not L.get("last_bar_ts") and L.get("_asof_init") != int(asof):
        L["registered_epoch"] = int(asof) - 26 * 3600
        L["_asof_init"] = int(asof)
    scan_hi = now - 60                      # 마지막으로 완전히 닫힌 봉의 시작 시각
    last = L.get("last_bar_ts")
    if last:
        lo = int(last) + 60
    else:
        lo = max(int(L["registered_epoch"]) - 7200, scan_hi - 26 * 3600)
    if lo > scan_hi:
        lo = scan_hi - 60
    max_seen = 0
    res = dict(status="ok", scanned=0, new_signals=0, filled=0, settled=0, expired=0,
               lo=iso(lo), hi=iso(scan_hi), sec=0.0)

    con = sqlite3.connect(f"file:{UP_DB}?mode=ro", uri=True, timeout=8)
    con.execute("pragma busy_timeout=8000")
    try:
        # 1) 특징 계산용 창(60봉 이상 확보) — 풀 테이블 스캔을 피하기 위해 fetch_log(또는 인덱스 커버링)로 마켓 목록을 얻은 뒤
        #    종목별 인덱스 범위 조회로 신규 봉이 있는 종목만 집계한다.
        syms = [r[0] for r in con.execute("select market from fetch_log")]
        if not syms:
            syms = [r[0] for r in con.execute("select distinct market from candles_1m")]
        scanned_new = 0
        seen = {(s["symbol"], s["bar_ts"]) for s in L["signals"]}
        day_count = {}
        for s in L["signals"]:
            day_count[s["day"]] = day_count.get(s["day"], 0) + 1
        bucket_used = {(s["symbol"], s["bar_ts"] // COOLDOWN_SEC) for s in L["signals"]}
        cand = []
        new = []
        for sym_ in syms:
            rows = con.execute(
                "select ts_utc, open, high, low, close, volume from candles_1m where market=? and "
                "ts_utc >= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') and "
                "ts_utc <= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') order by ts_utc",
                (sym_, int(lo) - 5400, scan_hi)).fetchall()
            if len(rows) < 65:
                continue
            ts = np.array([int(dt.datetime.strptime(r[0][:19], "%Y-%m-%dT%H:%M:%S")
                               .replace(tzinfo=dt.timezone.utc).timestamp()) for r in rows], np.int64)
            if int(ts[-1]) < lo:
                continue
            scanned_new += 1
            o = np.array([r[1] for r in rows], float)
            h = np.array([r[2] for r in rows], float)
            l = np.array([r[3] for r in rows], float)
            c = np.array([r[4] for r in rows], float)
            v = np.array([r[5] for r in rows], float)
            tv = c * v
            for (s0, e0) in segments(ts):
                if e0 - s0 < 62:
                    continue
                lt = ts[s0:e0]
                if lt[-1] > max_seen:
                    max_seen = int(lt[-1])
                idx = np.arange(60, e0 - s0, dtype=np.int64)
                idx = idx[lt[idx] >= lo]
                if len(idx) == 0:
                    continue
                F = feats_at(lt, o[s0:e0], h[s0:e0], l[s0:e0], c[s0:e0], v[s0:e0], tv[s0:e0], idx)
                pl = np.concatenate([[0.0], np.cumsum(tv[s0:e0])])
                tv60 = pl[idx + 1] - pl[idx - 59]
                uni = (c[s0:e0][idx] >= PRICE_MIN) & (tv60 >= TV60_MIN)
                ok = mask_of(F) & uni
                for j in np.flatnonzero(ok):
                    bt = int(lt[idx[j]])
                    if (sym_, bt) in seen:
                        continue
                    cand.append(dict(symbol=sym_, bar_ts=bt, bar_close_at=bt + 60,
                                     ref_close=float(c[s0:e0][idx[j]]),
                                     feat=dict(ret30=round(float(F[j, 2]), 6), ret5=round(float(F[j, 0]), 6),
                                               vcontract=round(float(F[j, 9]), 4))))
        # 운영 선택과 동일하게 **시간순 FIFO** 로 예산·쿨다운을 적용한다(종목 순회 순서가 예산을 먹지 않게).
        res["scanned"] = scanned_new
        cand.sort(key=lambda x: x["bar_ts"])
        new = []
        for c_ in cand:
            sym_, bt = c_["symbol"], c_["bar_ts"]
            day = dt.datetime.fromtimestamp(bt, KST).strftime("%Y-%m-%d")
            if day_count.get(day, 0) >= BUDGET_PER_DAY:
                continue
            if (sym_, bt // COOLDOWN_SEC) in bucket_used:
                continue
            recv = con.execute("select received_at from bar_receipts where market=? and bar_ts=?",
                               (sym_, bt)).fetchone()
            recv_at = int(recv[0]) if recv else None
            # 진입 가능 시각 = 이 신호를 실제로 알 수 있게 된 시각(봉 마감과 수신 시각 중 늦은 쪽).
            #   수신 영수증이 없으면 시각을 추정하지 않는다(unknown).
            entry_possible_at = (max(bt + 60, recv_at) if recv_at else None)
            new.append(dict(symbol=sym_, bar_ts=bt, bar_close_at=bt + 60, day=day,
                            decision_at=now, ref_close=c_["ref_close"], feats=c_["feat"],
                            capture_class=("catch_up_window" if bt < int(L["registered_epoch"]) else "prospective"),
                            first_received_at=recv_at,
                            staleness_sec=(recv_at - (bt + 60)) if recv_at else None,
                            receipt_source=("bar_receipts" if recv else "null(수신 영수증 없음)"),
                            entry_possible_at=entry_possible_at,
                            entry_possible_state=("known(영수증)" if recv_at else "unknown(수신 영수증 없음)"),
                            tier=TIER,
                            mock_alert=dict(at=iso(now), channel="none(모의 · 외부 발송 0)",
                                            tier=TIER,
                                            text=("P91 관측 신호 %s %s — 전진검증 중·비거래(알림 아님)"
                                                  % (sym_, iso(bt)))),
                            expected_rise_pct=None,
                            expected_rise_state=EXPECTED_RISE["per_signal_model"],
                            reference_max_rise_pct=EXPECTED_RISE["reference_max_rise_pct"],
                            reference_version=EXPECTED_RISE["reference_version"],
                            realized_max_rise_pct=None, rise_gap_pct=None,
                            action_window_sec=None,
                            status="SIGNAL", entry_ts=None, entry_px=None, exit_ts=None,
                            exit_px=None, net_pct=None, fill_why=None, source="live"))
            day_count[day] = day_count.get(day, 0) + 1
            bucket_used.add((sym_, bt // COOLDOWN_SEC))
            seen.add((sym_, bt))
        L["signals"].extend(new)
        res["new_signals"] = len(new)

        # 2) 대기 신호 체결 — 신호봉 다음 1분봉 시가(그 봉이 존재할 때만)
        for s in L["signals"]:
            if s["status"] != "SIGNAL":
                continue
            want = s["bar_ts"] + 60
            row = con.execute("select open from candles_1m where market=? and ts_utc=strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch')",
                              (s["symbol"], want)).fetchone()
            if row:
                ep = s.get("entry_possible_at")
                s.update(status="OPEN", entry_ts=want, entry_px=float(row[0]), fill_why="다음 봉 시가",
                         # 음수 = 진입가를 실제로 알 수 있게 된 시각이 이미 지난 뒤(행동 불가)
                         action_window_sec=(int(want) - int(ep)) if ep else None)
                res["filled"] += 1
            elif now - (s["bar_ts"] + 60) > FILL_WINDOW_SEC:
                s.update(status="EXPIRED_NO_FILL", fill_why="다음 봉이 5분 안에 없음")
                res["expired"] += 1

        # 3) 청산 — 진입+60분 시점의 마지막 관측 종가
        for s in L["signals"]:
            if s["status"] != "OPEN" or s["entry_ts"] is None:
                continue
            target = s["entry_ts"] + HOLD_MIN * 60
            if now < target + 60:
                continue
            row = con.execute(
                "select ts_utc, close from candles_1m where market=? and ts_utc <= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') "
                "and ts_utc >= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') order by ts_utc desc limit 1",
                (s["symbol"], target, target - 600)).fetchone()
            if not row:
                continue
            exit_px = float(row[1])
            net = ((exit_px * (1 - FEE) * (1 - SLIP)) / (s["entry_px"] * (1 + FEE) * (1 + SLIP)) - 1) * 100
            # 실현 최고 상승폭(진입~60분 고가 최대) — 참조값(3.38%)과 건별 비교용. 결측이면 미측정.
            hi_row = con.execute(
                "select max(high) from candles_1m where market=? and ts_utc >= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch') "
                "and ts_utc <= strftime('%Y-%m-%dT%H:%M:%S', ?, 'unixepoch')",
                (s["symbol"], s["entry_ts"], target)).fetchone()
            realized = None
            if hi_row and hi_row[0] is not None and s["entry_px"]:
                realized = round((float(hi_row[0]) / float(s["entry_px"]) - 1.0) * 100.0, 4)
            s.update(status="CLOSED", exit_ts=target, exit_px=exit_px, net_pct=round(net, 4),
                     exit_why="60분 종가", realized_max_rise_pct=realized,
                     rise_gap_pct=(round(realized - EXPECTED_RISE["reference_max_rise_pct"], 4)
                                   if realized is not None else None))
            res["settled"] += 1
    finally:
        con.close()

    if syms:
        # 수집 지연·백필로 늦게 도착한 봉을 놓지 않도록 9분 겹쳐 다시 본다(seen 집합이 중복 신호를 막는다).
        L["last_bar_ts"] = int(scan_hi) - 540
    closed = [s for s in L["signals"] if s["status"] == "CLOSED"]
    nets = np.array([s["net_pct"] for s in closed], float) if closed else np.array([])
    by_day = {}
    for s in closed:
        by_day.setdefault(s["day"], []).append(s["net_pct"])
    tgt = [s.get("action_window_sec") for s in L["signals"] if s.get("action_window_sec") is not None]
    L["stats"] = dict(signals_total=len(L["signals"]), open=sum(1 for s in L["signals"] if s["status"] == "OPEN"),
                      expired=sum(1 for s in L["signals"] if s["status"] == "EXPIRED_NO_FILL"),
                      closed=len(closed),
                      receipt_known=sum(1 for s in L["signals"] if s.get("first_received_at")),
                      entry_after_receipt=sum(1 for x in tgt if x >= 0),
                      entry_before_receipt=sum(1 for x in tgt if x < 0),
                      action_window_median_sec=(sorted(tgt)[len(tgt) // 2] if tgt else None),
                      realized_rise_n=sum(1 for s in closed if s.get("realized_max_rise_pct") is not None),
                      realized_rise_median_pct=(round(float(np.median([s["realized_max_rise_pct"] for s in closed
                                                                      if s.get("realized_max_rise_pct") is not None])), 4)
                                                if any(s.get("realized_max_rise_pct") is not None for s in closed) else None),
                      expected_rise_reference=EXPECTED_RISE,
                      win_rate=(round(float((nets > 0).mean()) * 100, 2) if len(nets) else None),
                      mean_net_pct=(round(float(nets.mean()), 4) if len(nets) else None),
                      sum_net_pct=(round(float(nets.sum()), 3) if len(nets) else None),
                      days_with_closed=len(by_day),
                      pos_days=sum(1 for d_ in by_day if np.mean(by_day[d_]) > 0),
                      verify_plan=VERIFY_PLAN,
                      matured_enough=bool(len(nets) >= VERIFY_PLAN["min_labelled"] and len(by_day) >= VERIFY_PLAN["min_days"]))
    res["sec"] = round(time.monotonic() - t0, 2)
    today = dt.datetime.fromtimestamp(now, KST).strftime("%Y-%m-%d")
    res["unused_slots_today"] = max(0, BUDGET_PER_DAY - day_count.get(today, 0))
    if max_seen:
        res["last_db_bar_at"] = iso(int(max_seen))
        res["data_lag_sec"] = max(0, now - int(max_seen))
    L["last_tick_at"] = iso(now)
    L["last_status"] = res
    # 판정 표본이 성숙하면 **한 번만** AI 턴을 연다(그 뒤로는 다시 quiet).
    pend = os.path.join(state_dir, "verdict_pending.json")
    if L["stats"]["matured_enough"] and not os.path.exists(pend):
        with open(pend, "w", encoding="utf-8") as fh:
            json.dump(dict(at=iso(now), rule_id=RULE_ID, stats=L["stats"],
                           note="성숙 표본 도달 — 판정 검토가 필요하다. 검토 후 이 파일을 지우면 다시 quiet 로 돌아간다."),
                      fh, ensure_ascii=False, indent=1)
        res["verdict_due"] = True
    save_ledger(path, L)
    res["signals_total"] = L["stats"]["signals_total"]
    res["closed"] = L["stats"]["closed"]
    log_state(state_dir, f"{iso()} status=ok scanned={res['scanned']} new={res['new_signals']} filled={res['filled']} "
                         f"settled={res['settled']} expired={res['expired']} total={res['signals_total']} "
                         f"closed={res['closed']} unused_slots={res.get('unused_slots_today', '-')} sec={res['sec']}")
    return res


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["tick"])
    ap.add_argument("--state", default="state")
    ap.add_argument("--asof", type=int, default=None, help="과거 재생 검증용 기준 epoch(초)")
    a = ap.parse_args(argv)
    try:
        out = tick(a.state, asof=a.asof)
        print(json.dumps(out, ensure_ascii=False))
        return 0 if out.get("verdict_due") else 1
    except sqlite3.OperationalError as exc:
        # 원장/수집기 잠금은 고장이 아니다 — 이번 회차를 건너뛰고 다음 5분에 이어받는다(quiet).
        msg = f"lock_skip: {exc}"[:200]
        try:
            log_state(a.state, f"{iso()} status=skipped_lock {msg}")
        except OSError:
            pass
        print(json.dumps(dict(status="skipped_lock", note=msg), ensure_ascii=False))
        return 1
    except Exception as exc:  # 관측 실패 → 수리 턴
        err = dict(status="error", error=f"{type(exc).__name__}: {exc}"[:400])
        try:
            log_state(a.state, f"{iso()} status=error {err['error']}")
        except OSError:
            pass
        print(json.dumps(err, ensure_ascii=False), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
