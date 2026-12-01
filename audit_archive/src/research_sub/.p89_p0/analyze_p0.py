#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""89차 P0-1/P0-2 실측: 장부 차분(16·74) vs 개별 원장 1건 단위 대조, TTL·4+4 불일치 원인.

읽기 전용. 입력: .p89_p0/snap/* (2026-11-26 18:44 KST 스냅숏) + tmp/p89/snaps (GitHub 커밋별 latest.json).
출력: .p89_p0/p0_evidence.json
"""
import json
import statistics
from datetime import datetime, timezone, timedelta
from pathlib import Path

KST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
SNAP = HERE / "snap"
GH = HERE.parent.parent / "tmp" / "p89"


def parse(s):
    if not s:
        return None
    s = s.replace("+09:00", "")
    return datetime.fromisoformat(s)


def load_rows():
    rows = {}
    for f in ("forward_trades_gen3.json", "forward_trades_zvol.json", "forward_trades_gen2.json"):
        d = json.loads((SNAP / f).read_text())
        for k in ("pending", "open", "closed", "expired"):
            for r in d.get(k) or []:
                cur = rows.get(r["id"])
                # 같은 id가 open·closed 양쪽에 있으면 closed(청산 확정)를 남긴다
                if cur is None or r.get("pnl_pct") is not None:
                    rows[r["id"]] = dict(r, _store=f)
    allrec = {k: v for k, v in rows.items()}
    for line in (SNAP / "forward_trades_closed_archive.jsonl").read_text().splitlines():
        if not line.strip():
            continue
        r = json.loads(line)
        rows.setdefault(r["id"], dict(r, _store="archive"))
    return rows


def agg(rows):
    n = len(rows)
    w = sum(1 for r in rows if r["pnl_pct"] > 0)
    return dict(n=n, wins=w, losses=n - w,
                sum_pnl=round(sum(r["pnl_pct"] for r in rows), 3))


def window(rows, lo, hi):
    sel = [r for r in rows.values() if lo <= (r.get("settled_at") or "") <= hi]
    sel.sort(key=lambda r: (r["settled_at"], r["id"]))
    return sel


def trade_row(r):
    e = parse(r.get("exit_ts"))
    s = parse(r.get("settled_at"))
    lag = round((s - e).total_seconds() / 60, 1) if e and s else None
    return dict(id=r["id"], symbol=r.get("symbol"), exit_ts=r.get("exit_ts"),
                settled_at=r.get("settled_at"), settle_lag_min=lag,
                pnl_pct=r.get("pnl_pct"), exit_reason=r.get("exit_reason"),
                signal_bar_ts=r.get("signal_bar_ts"), entry_ts=r.get("entry_ts"),
                store=r["_store"])


def main():
    rows = load_rows()
    all_gen3 = [r for r in rows.values() if r.get("pnl_pct") is not None and r["id"].startswith("UPBIT_GEN3")]

    # ── 74건: 11:00 KST 스냅숏 → 17:15 KST 스냅숏 차분
    w74 = window(rows, "2026-11-26T11:10:07", "2026-11-26T17:15:10")
    # ── 16건: 15:50 KST 스냅숏 → 17:15 KST 스냅숏 차분
    w16 = window(rows, "2026-11-26T15:55:13", "2026-11-26T17:15:10")

    # 74건 안의 지연 반영: exit가 기준 스냅숏(11:00) 이전인 건
    cut_ref = parse("2026-11-26T11:00:00")
    early = [r for r in w74 if parse(r["exit_ts"]) < cut_ref]
    lags = [round((parse(r["settled_at"]) - parse(r["exit_ts"])).total_seconds() / 60, 1) for r in w74]

    ids74 = [int(r["id"].split("-")[1]) for r in w74]
    id_gaps = [i for i in range(min(ids74), max(ids74) + 1) if i not in set(ids74)]

    # 전체 원장 회계 정합(중복·누락)
    stores = {}
    for r in all_gen3:
        stores.setdefault(r["id"], []).append(r["_store"])
    dup = {k: v for k, v in stores.items() if len(v) > 1}
    gen3_stats = json.loads((SNAP / "forward_trades_gen3.json").read_text())["stats"]
    with_pnl = [r for r in all_gen3]
    zvol = [r for r in rows.values() if r.get("pnl_pct") is not None and not r["id"].startswith("UPBIT_GEN3")]

    # ── P0-2: 17:45 스냅숏의 research 캐시 나이와 tracks-research 차분
    snap1745 = None
    for p in (GH / "snaps").glob("*.json"):
        d = json.loads(p.read_text())
        if str(d.get("generated_at", "")).startswith("2026-11-26T17:45"):
            snap1745 = d
            break
    t = snap1745["totals"]
    doc_at = parse(t["document_generated_at"])
    cache_at = parse(t["research_snapshot_generated_at"])
    sig_ids = [r for r in rows.values()
               if "2026-11-26T17:25:20" < (r.get("signal_confirmed_at") or "") <= "2026-11-26T17:45:23"]
    close_ids = [r for r in rows.values()
                 if "2026-11-26T17:25:20" < (r.get("settled_at") or "") <= "2026-11-26T17:45:23"]
    sig_ids.sort(key=lambda r: r["signal_confirmed_at"])
    close_ids.sort(key=lambda r: r["settled_at"])

    out = dict(
        generated_at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        ledger_snapshot="2026-11-26 18:44 KST (scheduled-actions/📊-업비트-전진검증-채점/state)",
        p0_1=dict(
            windows=dict(
                w74=dict(definition="GEN3 청산 settled_at 11:10:07~17:15:10 (= GitHub 커밋 600a4a0586 11:00 KST → 4f7968c0e8 17:15 KST 차분)",
                         agg=agg(w74), first=w74[0]["id"], last=w74[-1]["id"],
                         id_range=[min(ids74), max(ids74)], id_gaps=id_gaps,
                         exits_before_ref=len(early),
                         exits_before_ref_ids=[r["id"] for r in early],
                         settle_lag_min=dict(min=min(lags), median=round(statistics.median(lags), 1), max=max(lags),
                                             gt10=sum(1 for x in lags if x > 10), gt30=sum(1 for x in lags if x > 30))),
                w16=dict(definition="GEN3 청산 settled_at 15:55:13~17:15:10 (= GitHub 커밋 411116af74 15:50 KST → 4f7968c0e8 17:15 KST 차분)",
                         agg=agg(w16), ids=[r["id"] for r in w16]),
                overlap="16건은 74건의 마지막 16건(부분집합)",
            ),
            snapshot_aggregates=dict(
                c1100=dict(sha="600a4a0586", gen3_closed=1232, gen3_wins=542, gen3_sum=-14.36),
                c1550=dict(sha="411116af74", gen3_closed=1290, gen3_wins=561, gen3_sum=-67.626),
                c1715=dict(sha="4f7968c0e8", gen3_closed=1306, gen3_wins=568, gen3_sum=-75.504),
            ),
            rounding=dict(note="스냅숏 합계는 미반올림 누적, 개별 행 pnl_pct는 소수 3자리 반올림 → 74건 합 -61.139 vs 차분 -61.144(0.005), 전체 1,322행 -74.048 vs stats -74.0389(0.009)",
                          w74_rows_sum=agg(w74)["sum_pnl"], w74_snapshot_diff=round(-75.504 - (-14.36), 3)),
            ledger_integrity=dict(
                gen3_rows=len(all_gen3), gen3_rows_with_pnl=len(with_pnl),
                gen3_stats_n_closed=gen3_stats["n_closed"], gen3_stats_wins=gen3_stats["wins"],
                gen3_stats_sum=gen3_stats["sum_pnl_pct"],
                rows_sum=round(sum(r["pnl_pct"] for r in with_pnl), 4),
                duplicate_ids_across_stores=len(dup),
                zvol_rows=len(zvol),
                id_contiguous="00001~01398 (no_fill 76건은 id만 있고 청산행 없음)",
            ),
            trades74=[trade_row(r) for r in w74],
        ),
        p0_2=dict(
            snapshot=dict(github_commit="56a52e9613", generated_at=t["document_generated_at"],
                          research_cache_generated_at=t["research_snapshot_generated_at"],
                          cache_age_sec=round((doc_at - cache_at).total_seconds(), 1),
                          tracks_signals=t["forward_tracks_signals_sum"], research_signals=t["forward_signals_observed"],
                          tracks_closed=t["forward_tracks_closed_sum"], research_closed=t["forward_closed"],
                          signal_delta=t["forward_signal_delta"], closed_delta=t["forward_closed_delta"],
                          consistency_mode=t["consistency_mode"]),
            signals_4=[trade_row(r) for r in sig_ids],
            closes_4=[trade_row(r) for r in close_ids],
            closes_4_sum=round(sum(r["pnl_pct"] for r in close_ids), 3),
        ),
    )
    (HERE / "p0_evidence.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print(json.dumps(dict(
        w74=out["p0_1"]["windows"]["w74"]["agg"], w16=out["p0_1"]["windows"]["w16"]["agg"],
        gaps=id_gaps, early=len(early), lags=out["p0_1"]["windows"]["w74"]["settle_lag_min"],
        integrity=out["p0_1"]["ledger_integrity"],
        cache_age=out["p0_2"]["snapshot"]["cache_age_sec"],
        sig4=[r["id"] for r in sig_ids], close4=[r["id"] for r in close_ids],
        close4_sum=out["p0_2"]["closes_4_sum"],
    ), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
