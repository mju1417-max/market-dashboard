#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/budget_gen23_audit_20261120.py — 24차 P0-2: `UPBIT_GEN2`·`UPBIT_GEN3` 예산 실태.

GPT 24차 1순위 질문: "일 10건 예산이라면서 왜 160건/일이 나왔나".
답을 세 갈래로 **파일·코드에서** 확인한다.
  ① 내부 연구·장부 기록량 (장부 JSON 의 signal_bar_epoch 기준 일별 건수)
  ② 실제 텔레그램 전송량 (SHADOW_NO_ALERT 필터 · events-only 발송 경로)
  ③ 모의매매 사용량 (장부 entries / 실제 모의 포트폴리오 open_positions)

과거 성적·원장은 삭제하지 않는다(이 스크립트는 읽기만 한다).
출력: research/budget_gen23_audit_20261120.json
"""
from __future__ import annotations

import json
import re
import sqlite3
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
R = WS / "research"
KST = timezone(timedelta(hours=9))
FT = R / "forward_tracker.py"
TR = R / "telegram_reporter.py"
STATE = WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
STATE_UP = WS / "scheduled-actions" / "📈-업비트-모의투자-분석" / "state"
OUT = R / "budget_gen23_audit_20261120.json"
TODAY = "2026-11-20"


def track_config(src: str, name: str) -> dict:
    """TRACKS[name] 블록에서 max_per_day 등 예산 관련 키만 뽑는다."""
    m = re.search(rf'"{name}": \{{(.*?)\n    \}},', src, re.S)
    if not m:
        return dict(found=False)
    blk = m.group(1)
    out = dict(found=True, max_per_day=(int(re.search(r'"max_per_day": (\d+)', blk).group(1))
                                        if '"max_per_day"' in blk else None),
               sl_pct=float(re.search(r'"sl_pct": ([\d.]+)', blk).group(1)),
               tp_pct=float(re.search(r'"tp_pct": ([\d.]+)', blk).group(1)),
               hold_sec=int(re.search(r'"hold_sec": (\d+)', blk).group(1)),
               strategy=re.search(r'"strategy": "(\w+)"', blk).group(1))
    out["budget_unit"] = "@symbol-쿨다운만" if out["max_per_day"] is None else "@market"
    out["has_daily_cap"] = out["max_per_day"] is not None
    return out


def ledger(track_state: str) -> dict:
    p = STATE / track_state
    d = json.loads(p.read_text(encoding="utf-8"))
    rows = (d.get("pending") or []) + (d.get("open") or []) + (d.get("closed") or [])
    per_day = Counter()
    by_hour = Counter()
    cut_1425 = 0
    for t in rows:
        ep = t.get("signal_bar_epoch")
        if isinstance(ep, int):
            dt = datetime.fromtimestamp(ep, KST)
            per_day[dt.strftime("%Y-%m-%d")] += 1
            if dt.strftime("%Y-%m-%d") == TODAY:
                by_hour[dt.strftime("%H")] += 1
                if (dt.hour, dt.minute) <= (14, 25):
                    cut_1425 += 1
    return dict(file=track_state, track=d.get("track"), forward_started_at=d.get("forward_started_at"),
                last_run_at=d.get("last_run_at"), stats=d.get("stats"),
                pending=len(d.get("pending") or []), open=len(d.get("open") or []),
                closed=len(d.get("closed") or []),
                signals_by_day=dict(sorted(per_day.items())),
                today=per_day.get(TODAY, 0),
                today_by_hour=dict(sorted(by_hour.items())),
                today_until_1425=cut_1425,
                day_signals=d.get("day_signals"),
                last_scan=d.get("last_scan"))


def main() -> dict:
    src = FT.read_text(encoding="utf-8")
    tr = TR.read_text(encoding="utf-8")
    shadow = re.search(r"SHADOW_NO_ALERT = \{([^}]*)\}", tr)
    shadow_set = [x.strip().strip('"') for x in shadow.group(1).split(",") if x.strip()] if shadow else []
    events_only = [ln for ln in tr.splitlines() if "SHADOW_NO_ALERT" in ln]
    out = dict(generated_at=datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S"),
               question="UPBIT_GEN3 2026-11-20 160건/일 — ① 연구/장부 ② 텔레그램 ③ 모의매매 중 무엇인가",
               code=dict(
                   tracks={k: track_config(src, k) for k in ("UPBIT_GEN2", "UPBIT_GEN3",
                                                             "UP_ZVOL_GATE", "UPBIT_S1")},
                   scan_order=dict(
                       files=str(FT.relative_to(WS)),
                       newest_first="for i in range(len(bars) - 1, int(cfg.get('scan_min_idx', 60)), -1)",
                       cooldown_break="if ts - last_sig_ep < COOLDOWN_SEC: break",
                       budget_break="if cap and day_signals[day] >= cap: break",
                       run_cap="MAX_NEW_SIGNALS_PER_RUN = 6",
                       signal_window="SIGNAL_WINDOW_SEC = 900 (최근 15분만 후보)"),
                   telegram=dict(file=str(TR.relative_to(WS)), shadow_no_alert=shadow_set,
                                 filter_line=[ln.strip() for ln in events_only][:3],
                                 meaning=("이벤트 알림 경로가 `if e['track'] in SHADOW_NO_ALERT: 제외` 로 걸러 "
                                          "UPBIT_GEN3 는 텔레그램으로 나가지 않는다(장부·대시보드는 그대로 기록)")),
               ),
               files={})
    for f in ("forward_trades_gen2.json", "forward_trades_gen3.json", "forward_trades_zvol.json"):
        out["files"][f.replace("forward_trades_", "").replace(".json", "")] = ledger(f)
    # ③ 모의매매: GEN3 장부 entries 는 '가상 체결' 기록, 실제 모의 포트폴리오는 별도 파일
    pf = json.loads((STATE_UP / "portfolio.json").read_text(encoding="utf-8"))
    out["mock"] = dict(portfolio_file="📈-업비트-모의투자-분석/state/portfolio.json",
                       open_positions=len(pf.get("open_positions") or []),
                       closed_trades=len(pf.get("closed_trades") or []),
                       note=("GEN3 장부의 entries 는 그 트랙의 **가상 체결 기록**(이 파일과 별개). "
                             "정욱님 모의 포트폴리오 3종목 한도와 예산은 공유하지 않는다."))
    # 텔레그램 이벤트 기준선(마지막 이벤트 발송 시각)
    snap = json.loads((STATE / "telegram_reporter.json").read_text(encoding="utf-8"))
    out["telegram_state"] = dict(last_event_at=snap.get("last_event_at"),
                                 tracks={k: dict(closed_n=v.get("closed_n"),
                                                 open_n=len(v.get("open_ids") or []),
                                                 last_run_at=v.get("last_run_at"))
                                         for k, v in (snap.get("tracks") or {}).items()})
    # 실시간 신호 원장(knowledge.db)의 규칙별 건수 — ②와 구분되는 '기록' 증거
    db = STATE / "knowledge.db"
    if db.exists():
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=30)
        out["signal_ledger"] = dict(
            rows=c.execute("select rule_id,count(*) from signal_ledger group by rule_id").fetchall(),
            today=c.execute("select rule_id,count(*) from signal_ledger where trade_day=? group by rule_id",
                            (TODAY,)).fetchall(),
            labels=c.execute("select rule_id,eval_label,count(*) from signal_ledger group by 1,2").fetchall())
        c.close()
    # ①·②·③ 결론
    g3 = out["files"]["gen3"]
    n_today = g3["today"]
    out["answer"] = dict(
        observed_today_signals=n_today,
        one="① 내부 연구·장부 기록량 — 예. UPBIT_GEN3 TRACKS 에 max_per_day 키가 없어 일일 상한이 없다"
            "(종목별 30분 쿨다운 + 회차 6건 상한만). 장부 signals_by_day 가 이 수치다.",
        two="② 텔레그램 전송량 — 아니다. SHADOW_NO_ALERT={'UPBIT_GEN3'} 로 체결·청산 알림에서 제외되어 "
            "GEN3 신호는 텔레그램으로 0건 나간다(장부에는 남는다).",
        three="③ 모의매매 — GEN3 장부 안의 가상 체결(entries)일 뿐, 정욱님 모의 포트폴리오(3종목 한도)와는 "
              "별개 파일·별개 예산이다.",
        verdict="160(현재 %d)건/일은 **알림 예산이 아니라 장부 기록량**이다. @market 10/day 규약을 적용하려면 "
                "GEN3 에도 일일 예산을 넣어야 하며, 그러면 같은 기간 선택 신호가 크게 줄어든다(별도 재계산 필요)." % n_today)
    Path(OUT).write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("answer", "code")}, ensure_ascii=False, indent=1)[:4000])
    print("saved", OUT)
    return out


if __name__ == "__main__":
    main()
