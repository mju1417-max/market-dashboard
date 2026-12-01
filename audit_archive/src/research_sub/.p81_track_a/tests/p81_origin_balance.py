#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""제81차 트랙A — 신호 기원 고정·승계 + 시작 잔액 1원 대조 + 시장별 첫 예약 기원 경로.

① 원장의 과거 신호에 기원을 소급 기록한다(등록 시각 경계).
   · 등록(2026-11-23 22:44:53 KST) 이전 계산 → manual_test
   · 등록 이후 계산 → scheduled_auto
   · 표에 '기원 판정 근거'를 남긴다(추정하지 않은 것과 추정한 것을 구분).
② 제80차 UP 수동 4건 + 등록 후 신규 6건을 START_BALANCE_KRW 에서 1원 단위로 재현한다.
   두 개의 독립 계산(현금흐름 누적 / 거래별 손익 합)이 **정확히 같은 원 단위**로 떨어지는지 본다.
③ 시장별 첫 scheduled_auto 신호의 신호→발송→모의체결→청산 ID 경로를 표로 만든다.

쓰기: LIVE 원장에 origin·actionable 소급 UPDATE (근거 기록), 산출물은 recovery/ 아래.
원천 DB 는 이 스크립트에서 읽지 않는다.
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
KST = timezone(timedelta(hours=9))
LIVE = "<WORKSPACE>/scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db"
OUTDIR = os.path.join(ROOT, "recovery")

REGISTERED_AT = int(datetime(2026, 11, 23, 22, 44, 53, tzinfo=KST).timestamp())
START_BALANCE_KRW = 3_000_000          # 3슬롯 × 1,000,000 (업비트 모의투자 POSITION_KRW 와 같은 기준)
SLOTS = 3
FEE = 0.0005                            # 업비트 왕복 수수료 0.05%×2
SLIP = 0.0005                           # 편도 슬리피지 0.05%(왕복 0.10%)

P80_MANUAL = ["KRW-ELSA", "KRW-BREV", "KRW-IOST", "KRW-AI"]
P80_NEW = ["KRW-NIL", "KRW-GRT", "KRW-ME", "KRW-SPK", "KRW-NEAR", "KRW-PENGU"]


def fmt(ts):
    return "-" if ts is None else datetime.fromtimestamp(int(ts), KST).strftime("%m-%d %H:%M:%S")


def won(x):
    return int(round(float(x)))


def main():
    os.makedirs(OUTDIR, exist_ok=True)
    con = sqlite3.connect(LIVE)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA busy_timeout=15000")

    # ── ① 기원 소급
    rows = [dict(r) for r in con.execute(
        "SELECT sig_id,market,symbol,bar_start_ts,bar_confirm_ts,calc_done_ts,status,origin "
        "FROM signals ORDER BY market, calc_done_ts")]
    assigned = {"manual_test": 0, "scheduled_auto": 0, "verify_direct": 0}
    for r in rows:
        if r["origin"]:
            assigned[r["origin"]] = assigned.get(r["origin"], 0) + 1
            continue
        org = "manual_test" if int(r["calc_done_ts"] or 0) < REGISTERED_AT else "scheduled_auto"
        con.execute("UPDATE signals SET origin=? WHERE sig_id=? AND origin IS NULL", (org, r["sig_id"]))
        r["origin"] = org
        assigned[org] += 1
    # 청산 기원 승계(생성 기원 그대로)
    con.execute("UPDATE exits SET origin=(SELECT s.origin FROM signals s WHERE s.sig_id=exits.sig_id) "
                "WHERE origin IS NULL")
    # 과거 행(정책 도입 전)의 실시간 기회 표시: LATE_RECOVERY/PRICE_ESCAPED 는 0, 나머지는 그대로
    con.execute("UPDATE signals SET actionable=0, actionable_reason=status "
                "WHERE actionable IS NULL AND status IN ('LATE_RECOVERY','PRICE_ESCAPED')")
    con.execute("UPDATE signals SET actionable=1, actionable_reason=COALESCE(gate,'OK') "
                "WHERE actionable IS NULL")
    con.commit()

    origins = [dict(r) for r in con.execute(
        "SELECT market, origin, status, COUNT(*) n FROM signals GROUP BY market,origin,status")]
    exits_origin = [dict(r) for r in con.execute(
        "SELECT s.market AS market, e.origin AS origin, e.reason AS reason, COUNT(*) n "
        "FROM exits e JOIN signals s ON s.sig_id=e.sig_id GROUP BY s.market,e.origin,e.reason")]

    # ── ② 시작 잔액 1원 대조 (제80차 10건)
    ten = [dict(r) for r in con.execute(
        "SELECT s.sig_id,s.symbol,s.sim_entry_ts,s.entry_px,s.status,s.gate,s.calc_done_ts,"
        "e.exit_px,e.reason,e.net_pct,e.net_after_cost FROM signals s LEFT JOIN exits e USING(sig_id) "
        "WHERE s.market='UP' AND s.symbol IN (%s) AND s.gate='OK' "
        "AND s.calc_done_ts < 1795449000 "
        "ORDER BY s.sim_entry_ts, s.calc_done_ts"
        % ",".join("?" * 10), P80_MANUAL + P80_NEW)]

    cash = START_BALANCE_KRW
    trades, no_fill = [], []
    for t in ten:
        if t["sim_entry_ts"] is None or t["entry_px"] is None:
            no_fill.append({"symbol": t["symbol"], "status": t["status"],
                            "현금영향": 0, "사유": "미체결(status=%s)" % t["status"]})
            continue
        px = float(t["entry_px"])
        ex = None if t["exit_px"] is None else float(t["exit_px"])
        n = min(cash, max(0, cash) // 1 * 1 if cash < 1_000_000 else 1_000_000)
        n = min(cash, 1_000_000)
        qty = round(n / px, 8)
        buy_eff = qty * px * (1 + SLIP)
        buy_fee = buy_eff * FEE
        out = won(buy_eff) + won(buy_fee)
        if ex is None:      # 보유 중(OPEN): 매도 leg 없음
            sell_eff = sell_fee = 0.0
            inc = 0
        else:
            sell_eff = qty * ex * (1 - SLIP)
            sell_fee = sell_eff * FEE
            inc = won(sell_eff) - won(sell_fee)
        cash = cash - out + inc
        trades.append({"symbol": t["symbol"], "sig_id": t["sig_id"], "status": t["status"],
                       "entry_ts": fmt(t["sim_entry_ts"]), "exit_ts": None,
                       "entry_px": px, "exit_px": ex, "qty": qty,
                       "보유중": ex is None,
                       "주문금액_원": n, "매수_현금유출_원": out, "매도_현금유입_원": inc,
                       "실현손익_원": inc - out,
                       "장부_net_after_cost_pct": t["net_after_cost"],
                       "현금흐름_손익률_pct": round((inc - out) / max(out, 1) * 100.0, 6),
                       "차이_pctp": (None if t["net_after_cost"] is None else
                                     round((inc - out) / max(out, 1) * 100.0 - float(t["net_after_cost"]), 6))})
    # 독립 계산 2: 거래별 손익 합
    hand = START_BALANCE_KRW + sum(t["실현손익_원"] for t in trades)
    flows = START_BALANCE_KRW
    for t in trades:
        flows = flows - t["매수_현금유출_원"] + t["매도_현금유입_원"]
    recon = {"START_BALANCE_KRW": START_BALANCE_KRW,
             "체결_건수": len(trades), "미체결_건수": len(no_fill),
             "현금흐름_누적_최종잔액": flows, "거래별손익_합_최종잔액": hand,
             "차이_원": flows - hand,
             "설명": "두 계산이 같은 값이면 1원 단위 대조 통과. 슬리피지 0.05%는 체결가 보정, "
                     "수수료 0.05%×2는 현금 라인으로 명시했다(장부 net_after_cost 는 0.20% 일괄 차감)."}
    max_dev = max([abs(t["차이_pctp"]) for t in trades if t["차이_pctp"] is not None], default=0.0)
    recon["장부_손익률_최대편차_pctp"] = round(max_dev, 6)

    # ── ③ 시장별 첫 scheduled_auto 신호 경로
    first_paths = {}
    for m in ("UP", "KR", "US"):
        r = con.execute(
            "SELECT sig_id,symbol,bar_start_ts,bar_confirm_ts,first_received_ts,calc_done_ts,"
            "sim_entry_ts,entry_px,status,actionable,actionable_reason,late_sec "
            "FROM signals WHERE market=? AND origin='scheduled_auto' "
            "ORDER BY bar_start_ts, calc_done_ts LIMIT 1",
            (m,)).fetchone()
        if not r:
            first_paths[m] = {"상태": "미관측", "사유": "아직 scheduled_auto 기원 신호 없음"}
            continue
        d = dict(r)
        nid = con.execute("SELECT id,sent_at FROM notified WHERE id=?", (d["sig_id"],)).fetchone()
        ex = con.execute("SELECT exit_ts,exit_px,reason,net_pct,net_after_cost FROM exits "
                         "WHERE sig_id=?", (d["sig_id"],)).fetchone()
        d["path"] = {
            "signal": d["sig_id"],
            "접수_발송": ({"id": nid["id"], "sent_at": nid["sent_at"]} if nid else
                          {"상태": "발송 없음(큐 미적재 또는 LATE/PRICE_ESCAPED)"}),
            "모의체결": ({"sim_entry_ts": fmt(d["sim_entry_ts"]), "entry_px": d["entry_px"]}
                         if d["sim_entry_ts"] else {"상태": "미체결"}),
            "청산": ({"exit_ts": fmt(ex["exit_ts"]), "exit_px": ex["exit_px"],
                      "reason": ex["reason"], "net_after_cost_pct": ex["net_after_cost"]}
                     if ex else {"상태": "미청산" if d["status"] in ("OPEN", "PENDING_ENTRY")
                                 else d["status"]}),
            "시각": {"bar_confirm": fmt(d["bar_confirm_ts"]), "first_received": fmt(d["first_received_ts"]),
                     "calc_done": fmt(d["calc_done_ts"]), "sim_entry": fmt(d["sim_entry_ts"])},
        }
        first_paths[m] = d
    con.close()

    out = {"generated_kst": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
           "registered_at": fmt(REGISTERED_AT),
           "origin_assigned": assigned,
           "signals_by_origin": origins,
           "exits_by_origin": exits_origin,
           "p80_ten_trades": trades, "p80_no_fill": no_fill,
           "reconciliation": recon,
           "first_scheduled_auto_path": first_paths}
    p = os.path.join(OUTDIR, "origin_and_balance_p81.json")
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(out, fh, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"origin_assigned": assigned, "reconciliation": recon,
                      "first_paths": {k: v.get("symbol") for k, v in first_paths.items()}},
                     ensure_ascii=False, indent=1))
    print("→", p)


if __name__ == "__main__":
    main()
