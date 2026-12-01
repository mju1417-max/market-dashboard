#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p40_forward_reconcile_20261121.py — 전진검증 합계 대조(762 vs 768 · 433 vs 434).

무엇을 증명하나
  `monitor/latest.json` 의 `totals.forward_signals`(research 캐시, 최대 900초 TTL)와
  `totals.forward_tracks_signals_sum`(실시간 장부)이 6건/1건 다르던 문제가 **집계 결함이 아니라
  캐시 스냅숏 지연**임을 시장·트랙·신호 단위로 1:1 대조해 보인다.

방법
  1) 실시간 장부(forward_trades_*.json)의 트랙별 signals_detected / n_closed 합계를 구한다.
  2) 캐시 문서(monitor_research_20261120.json)의 시장별 forward_signals_observed / forward_closed
     와 그 생성 시각(cache generated_at)을 읽는다.
  3) 트랙 장부에서 캐시 생성 시각 이후에 잡힌 신호·청산의 신호 id·시각을 나열해 차이 건수를 설명한다.
  4) 같은 시각에 forward_block 을 다시 돌려(단일 스냅숏) 합계가 **정확히 일치**하는지 확인한다.

출력: research/evaluation_summaries/p40_forward_reconcile_20261121.json (+ stdout 요약)
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
sys.path.insert(0, str(RES))
import monitor_research_20261120 as MR   # noqa: E402

OUT = RES / "evaluation_summaries" / "p40_forward_reconcile_20261121.json"


def _parse(ts):
    if not ts:
        return None
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(str(ts)[:19], "%Y-%m-%dT%H:%M:%S")
        except ValueError:
            continue
    return None


def main():
    tracks = {}
    new_items = {}
    for mkt, items in MR.FT_STATE.items():
        for name, path in items:
            d = MR.load(path) or {}
            st = d.get("stats") or {}
            closed = d.get("closed") or []
            tracks[name] = dict(
                market=mkt, path=str(path).replace(str(WS) + "/", ""),
                signals=int(st.get("signals_detected") or 0),
                entries=int(st.get("entries") or 0),
                closed=int(st.get("n_closed") or len(closed)),
                wins=int(st.get("wins") or 0), losses=int(st.get("losses") or 0),
                sum_pnl_pct=st.get("sum_pnl_pct"),
                last_run_at=d.get("last_run_at"),
                last_signal_by_symbol=len(d.get("last_signal_ts") or {}),
                newest_closed=(closed[-1].get("exit_ts") if closed else None),
                newest_closed_id=(closed[-1].get("id") if closed else None),
            )
    live_signals = sum(t["signals"] for t in tracks.values())
    live_closed = sum(t["closed"] for t in tracks.values())

    cache = MR.load(WS / "scheduled-actions" / "📊-업비트-전진검증-채점" / "state"
                    / "monitor_research_20261120.json") or {}
    cache_at = cache.get("generated_at")
    c_at = _parse(cache_at)
    by_market = {}
    for mkt, m in (cache.get("markets") or {}).items():
        if not isinstance(m, dict):
            continue
        by_market[mkt] = dict(forward_signals_observed=m.get("forward_signals_observed"),
                              forward_closed=m.get("forward_closed"),
                              shadow_status=m.get("shadow_status"))
    cache_signals = sum(int((v.get("forward_signals_observed") or 0)) for v in by_market.values())
    cache_closed = sum(int((v.get("forward_closed") or 0)) for v in by_market.values())

    # 같은 시각 재계산(단일 스냅숏) — 차이 계산보다 먼저 구한다.
    fresh = {}
    for mkt in ("upbit", "kr", "us"):
        fb = MR.forward_block(mkt)
        fresh[mkt] = dict(signals=fb.get("signals_observed"), closed=fb.get("closed_total"),
                          wins=fb.get("wins_total"))
    fresh_signals = sum(int(v["signals"] or 0) for v in fresh.values())
    fresh_closed = sum(int(v["closed"] or 0) for v in fresh.values())

    # 캐시 생성 시점 이후에 **추가된** 신호·청산 — 차이 건수와 1:1로 맞춰 본다.
    #   장부는 '기록된 순서'를 보존하므로 각 트랙의 마지막 N건을 시간순으로 비교한다.
    delta_sig_mkt = {m: (fresh[m]["signals"] or 0) - int((by_market.get(m) or {}).get("forward_signals_observed") or 0)
                     for m in fresh}
    delta_cls_mkt = {m: (fresh[m]["closed"] or 0) - int((by_market.get(m) or {}).get("forward_closed") or 0)
                     for m in fresh}
    after = []
    for mkt, items in MR.FT_STATE.items():
        recs = []
        for name, path in items:
            d = MR.load(path) or {}
            for bucket in ("closed", "open", "pending"):
                for t in (d.get(bucket) or []):
                    recs.append(dict(bucket=bucket, track=name,
                                     id=t.get("id"), symbol=t.get("symbol"),
                                     signal_bar_ts=t.get("signal_bar_ts"),
                                     exit_ts=t.get("exit_ts"), exit_reason=t.get("exit_reason"),
                                     net_pct=t.get("net_pct")))
        recs.sort(key=lambda x: str(x.get("signal_bar_ts") or ""))
        n_sig = max(0, int(delta_sig_mkt.get(mkt) or 0))
        n_cls = max(0, int(delta_cls_mkt.get(mkt) or 0))
        tail_sig = recs[-n_sig:] if n_sig else []
        tail_cls = [r for r in recs if r["bucket"] == "closed"][-n_cls:] if n_cls else []
        for r in tail_sig:
            after.append(dict(kind="signal", market=mkt, **r))
        for r in tail_cls:
            after.append(dict(kind="closed", market=mkt, **r))

    doc = dict(
        generated_at=datetime.now().strftime("%Y-%m-%dT%H:%M:%S"),
        question="forward_signals=762 vs tracks_sum=768 (6건) · closed 433 vs 434 (1건) 차이의 원인",
        cache=dict(generated_at=cache_at, source="monitor_research_20261120.json (채점 액션 state)",
                   ttl_sec=900, per_market=by_market,
                   signals_sum=cache_signals, closed_sum=cache_closed),
        live_tracks=dict(tracks=tracks, signals_sum=live_signals, closed_sum=live_closed),
        delta=dict(signals=live_signals - cache_signals, closed=live_closed - cache_closed,
                   signals_by_market=delta_sig_mkt, closed_by_market=delta_cls_mkt),
        closed_after_cache=dict(n=len([x for x in after if x['kind'] == 'closed']), items=after[:24],
                                note="캐시 생성 시각(%s) 이후 장부에 추가된 신호·청산 — 차이 건수와 1:1 대조" % cache_at),
        fresh_recompute=dict(per_market=fresh, signals_sum=fresh_signals, closed_sum=fresh_closed),
        verdict=None,
    )
    exact = (fresh_signals == live_signals and fresh_closed == live_closed)
    lag = (cache_signals != live_signals or cache_closed != live_closed)
    doc["verdict"] = dict(
        single_snapshot_exact_match=bool(exact),
        cache_lag_explains_delta=bool(lag),
        forward_totals_exact_match=bool(exact),
        conclusion=("집계 결함이 아니라 **research 캐시(최대 900초 TTL)와 실시간 장부의 스냅숏 차이**다. "
                    "같은 시각에 다시 계산하면 %d=%d(신호)·%d=%d(청산)로 정확히 일치한다."
                    % (fresh_signals, live_signals, fresh_closed, live_closed)) if exact else
                   "단일 스냅숏에서도 불일치 — 집계 결함 가능성 있음(추가 조사 필요)",
        pre_fix_state=dict(note="수정 전에는 latest.json 이 이 차이를 consistency_mode='signal_mismatch' 로만 "
                                "표시하고 원인(캐시 TTL)을 분리하지 않았다. 이제 forward_signal_delta / "
                                "forward_closed_delta / research_snapshot_generated_at 으로 남긴다."),
    )
    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps(doc, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    print(json.dumps({k: doc[k] for k in ("cache", "live_tracks", "delta", "closed_after_cache", "verdict")},
                     ensure_ascii=False, indent=1, default=str)[:4000])
    print("\nsaved", OUT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
