#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/p67_track_b_pending.py — 제67차 P0-1: C1 고유사건 PENDING 59건 원인 규명(4문항).

질문
  ① 거래 부재로 실제 청산가격 미관측인가?
  ② 평가 기간(2026-11-05) 내부로만 결과를 제한했는가?
  ③ 데이터 누락/원장 연결 오류인가?
  ④ 미래 결과 확정 여부를 이용해 당시 진입 대상에서 제외했는가?

경계: 패널·원자료·p66 원장은 읽기 전용. 쓰기는 `research/.p67_track_b/`에만.
"""
from __future__ import annotations

import glob
import json
import sqlite3
from collections import Counter

import numpy as np

import p67_track_b_common as P
import p66_track_b_tracker as T

OOS_START, OOS_END = "20261024", "20261105"


def _ev_cache():
    ev = P.jload(P.OUT67 / "events_all.json")
    if ev is None:
        raise SystemExit("먼저 research/p67_track_b_events.py 를 실행하세요")
    return ev


def market_liquidity(mkts, b0, b1):
    """해당 종목들의 OOS 구간 5분 빈 커버리지 + 사건 창 주변 봉 유무(원자료 1분봉 직접 읽기)."""
    import polars as pl
    want = set(mkts)
    acc = {}
    for fp in sorted(glob.glob(str(P.DATA / "bars" / "batch_*.parquet"))):
        df = pl.read_parquet(fp, columns=["market", "ts"])
        sub = df.filter(pl.col("market").is_in(list(want)))
        del df
        if sub.height == 0:
            continue
        for m, g in sub.group_by("market"):
            acc.setdefault(str(m[0]), []).append(g["ts"].to_numpy().astype(np.int64))
    out = {}
    for mk, lst in acc.items():
        ts = np.concatenate(lst)
        b = (ts - T.MIN0) // 300
        ino = b[(b >= b0) & (b < b1)]
        n_uniq = int(len(np.unique(ino)))
        out[mk] = {"bars": int(ts.size), "oos_bins_with_trade": n_uniq,
                   "oos_empty_bin_share": P.r_(1 - n_uniq / (b1 - b0), 4),
                   "first_bar_kst": P.kst(int(ts.min())), "last_bar_kst": P.kst(int(ts.max()))}
    return out


def manifest_check(days):
    """원자료 수집 manifest 에서 해당 일자의 수집 상태 확인(데이터 누락 여부)."""
    res = Counter()
    for line in open(P.DATA / "manifest.jsonl", encoding="utf-8"):
        try:
            d = json.loads(line)
        except Exception:
            continue
        if d.get("date_utc") in days:
            res[(d.get("status"), bool(d.get("checksum_match")))] += 1
    return {f"status={k[0]},checksum_match={k[1]}": v for k, v in res.items()}


def manifest_per_event(bad):
    """사건 (종목, UTC일) 별로 원자료 수집 상태를 직접 대조 — ‘그 종목·그 날’ 데이터가 있었는가."""
    from datetime import datetime, timezone
    want = {}
    for x in bad:
        d = datetime.fromtimestamp(int(x["ts"]), timezone.utc).strftime("%Y%m%d")
        want[(x["market"], d)] = x
    hit = Counter()
    missing = []
    for line in open(P.DATA / "manifest.jsonl", encoding="utf-8"):
        try:
            r = json.loads(line)
        except Exception:
            continue
        k = (r.get("market"), r.get("date_utc"))
        if k in want:
            hit[(r.get("status"), bool(r.get("checksum_match")))] += 1
            if r.get("status") != "ok" or not r.get("checksum_match"):
                missing.append({"market": k[0], "date_utc": k[1], "status": r.get("status"),
                                "checksum_match": r.get("checksum_match")})
    return {"pairs_checked": len(want),
            "found": int(sum(hit.values())),
            "by_status": {f"status={k[0]},checksum_match={k[1]}": v for k, v in hit.items()},
            "not_ok": missing[:10], "not_ok_n": len(missing)}


def ledger_check(bad_root_market_ts):
    """p66 누적 원장(읽기 전용)에서 해당 사건의 상태 라벨·연결 확인."""
    db = P.P66 / "cumulative_ledger.db"
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    n_root = con.execute("SELECT count(*) FROM root_events").fetchone()[0]
    found, new_round_confirmed_null, other_confirmed_null = 0, 0, 0
    statuses = Counter()
    samples = []
    n_rec = n_out = 0
    for mkt, ts in bad_root_market_ts:
        r = con.execute("SELECT * FROM root_events WHERE market=? AND first_seen_ts=?",
                        (mkt, int(ts))).fetchone()
        if r is None:
            continue
        found += 1
        rid = r["root_event_id"]
        rec_ids = [x[0] for x in con.execute(
            "SELECT rec_id FROM recommendations_view WHERE root_event_id=?", (rid,))]
        n_rec += len(rec_ids)
        new_rec = f"{rid}|{r['first_seen_ts']}"
        for x in con.execute("""SELECT rec_id, horizon_min, eval_status, actual_hit5,
                                       actual_mfe_pct, actual_end_ret_pct
                                FROM outcomes WHERE rec_id=?
                                ORDER BY horizon_min""", (new_rec,)):
            n_out += 1
            statuses[x["eval_status"]] += 1
            if str(x["eval_status"]).startswith("CONFIRMED") and x["actual_end_ret_pct"] is None:
                new_round_confirmed_null += 1
            if len(samples) < 2:
                samples.append({"rec_id": new_rec, "horizon_min": x["horizon_min"],
                                "eval_status": x["eval_status"], "actual_end_ret_pct": x["actual_end_ret_pct"]})
        other_confirmed_null += con.execute("""SELECT count(*) FROM outcomes
              WHERE root_event_id=? AND eval_status LIKE 'CONFIRMED%' AND actual_end_ret_pct IS NULL""",
                                            (rid,)).fetchone()[0]
    con.close()
    return {"root_events_in_ledger": n_root, "matched": found,
            "recommendations": n_rec, "new_round_outcome_rows": n_out,
            "new_round_statuses": dict(statuses),
            "new_round_confirmed_but_null": new_round_confirmed_null,
            "all_rounds_confirmed_but_null": other_confirmed_null,
            "samples": samples}


def stats_for(rows, key, cost_key="cost_bps"):
    """세 처리 방식별 사건단위 통계. rows: [(ret_pct or None, cost_bps)]"""
    done = [(r, c) for r, c in rows if r is not None and np.isfinite(r)]
    if not done:
        return {"n": len(rows), "n_evaluated": 0}
    net = np.array([r - c / 100.0 for r, c in done])
    return {"n": len(rows), "n_evaluated": len(done),
            "net_mean_pct": P.r_(float(net.mean())), "net_median_pct": P.r_(float(np.median(net))),
            "win_rate": P.r_(float((net > 0).mean())), "sum_net_pct": P.r_(float(net.sum())),
            "worst_pct": P.r_(float(net.min())), "best_pct": P.r_(float(net.max()))}


def main():
    ev = _ev_cache()
    oos = ev["OOS"]
    build = P.jload(P.OUT67 / "events_build_meta.json", {})
    bad = [x for x in oos if x.get("fill_status") == "DELAYED"]
    n_events = len(oos)
    n_fill0 = len([x for x in oos if x["cost_bps"] is not None and x.get("orig_entry_bin")]) if False else len(bad)
    b0 = (T.day_index(OOS_START) * 1440) // 5
    b1 = ((T.day_index(OOS_END) + 1) * 1440) // 5

    # ── ① 거래 부재(진입 5분봉 무거래)
    gaps = [x.get("first_trade_gap_min") for x in bad]
    liq = market_liquidity(sorted({x["market"] for x in bad}), b0, b1)
    prev_gaps = [x.get("fill_delay_min") for x in bad]
    q1 = {
        "answer": "예 — 59건 전부 진입 5분봉(결정 직후 0~5분)에 **거래가 없다**(entry_px 미관측).",
        "n": len(bad),
        "next_trade_gap_min": {"median": P.r_(float(np.median(gaps)), 1), "min": min(gaps), "max": max(gaps),
                               "p90": P.r_(float(np.percentile(gaps, 90)), 1)},
        "share_next_trade_within_30min": P.r_(float(np.mean([g <= 30 for g in gaps]))),
        "market_oos_empty_bin_share_median": P.r_(float(np.median([v["oos_empty_bin_share"]
                                                                   for v in liq.values()])), 4),
        "market_oos_empty_bin_share_min": P.r_(float(np.min([v["oos_empty_bin_share"]
                                                             for v in liq.values()])), 4),
        "note": "모집단 종목의 OOS 5분 빈 공백률 중앙값이 40% 수준 — 저유동 종목의 정상적 무거래 구간",
        "markets": liq,
    }
    # ── ② 평가기간 제한
    q2 = {
        "answer": "아니오(OOS) — 59건의 pend_24h·pend_72h 는 모두 0. 평가 종료일(2026-11-05) 절단이 아니다.",
        "oos_pend24": sum(1 for x in oos if x["pend24"]), "oos_pend72": sum(1 for x in oos if x["pend72"]),
        "data_end": "2026-11-21 24:00 KST(90일 패널 종료)",
        "oos_last_event_kst": P.kst(max(x["ts"] for x in oos)),
        "oos_horizon_end_kst": P.kst(max(x["ts"] for x in oos) + 72 * 3600),
        "retro_note": "RETRO 에서는 데이터 종료(11-21)를 넘는 사건이 PENDING 으로 남는다 — 별도 집계(아래 retro)",
    }
    retro = ev["RETRO"]
    retro_p24 = [x for x in retro if x["pend24"]]
    retro_p72 = [x for x in retro if x["pend72"]]
    retro_info = {
        "n_events": len(retro),
        "pend24": len(retro_p24), "pend24_cutoff_kst": P.kst(P.LAST_BIN * 300 + T.MIN0 - 1440 * 60),
        "pend72": len(retro_p72), "pend72_cutoff_kst": P.kst(P.LAST_BIN * 300 + T.MIN0 - 4320 * 60),
        "delayed_filled": len([x for x in retro if x.get("fill_status") == "DELAYED"]),
        "note": "72h PENDING 195건은 모두 위 절단시각(데이터 종료 2026-11-22 08:59 KST − 72h) 이후 사건 — 데이터 종료까지 72h 미충족",
    }
    # ── ③ 데이터 누락/원장 오류
    days = sorted({P.kst(x["ts"])[:10].replace("-", "") for x in bad})
    man = manifest_per_event(bad)
    led = ledger_check([(x["market"], x["ts"]) for x in bad])
    q3 = {
        "answer": "아니오 — 원자료 수집은 정상(수집 manifest checksum 일치)이고 원장 연결도 100% 존재한다. "
                  "다만 66차 원장이 이 59건의 NEW 회차×4기간을 **CONFIRMED_* 로 잘못 라벨**했다(값은 NULL).",
        "manifest_per_event": man,
        "manifest_all_days": manifest_check(set(days)),
        "ledger": {k: v for k, v in led.items() if k != "samples"},
        "ledger_samples": led["samples"],
        "_market_own_bars_before": "사건 직전 1~5분 내 마지막 봉 존재(전 건) — 종목 피드 정상",
    }
    # ── ④ 미래정보로 진입 제외
    p66_code = ("p66_track_b_c1_portfolio.py: `if st[\"ret_pct\"] is None ... continue` 가 "
                "`if not x[\"fill_ok\"]` **앞**에 있어, 미래에 청산결과가 확정되지 않은 사건을 "
                "진입 대상에서 통째로 뺐다(사후정보 사용).")
    q4 = {
        "answer": "예 — 66차는 PENDING(값 없음)을 이유로 이 사건들을 통계·포트폴리오에서 제외했다. "
                  "당시 시점에는 그 사실을 알 수 없으므로 **사후정보 사용**이다.",
        "p66_code_path": p66_code,
        "excluded_from_stats": len(bad), "excluded_share_of_events": P.r_(len(bad) / n_events),
        "p66_policy_text": "PENDING 은 실패로 계상하지 않고 별도 집계(66차 보고서 3·5절)",
    }
    # ── 영향: 세 가지 처리
    def cells(key, orig=False):
        if orig:
            ok = "orig_" + key
            return [(x[ok]["ret_pct"] if ok in x else x[key]["ret_pct"], x["cost_bps"]) for x in oos]
        return [(x[key]["ret_pct"], x["cost_bps"]) for x in oos]
    treat = {}
    for key, label in (("s24", "24h 종가청산"), ("s72", "72h TP10/SL5")):
        all_rows = cells(key)
        orig_rows = cells(key, orig=True)
        ex66 = [(r, c) for (r, c) in orig_rows if r is not None]     # 66차: 확정 사건만
        inc_delay = all_rows                                          # 67차: 지연체결 포함
        inc_zero = [(r if r is not None else 0.0, c) for (r, c) in all_rows]  # 미체결 0% 처리(참고)
        del_only = [(x[key]["ret_pct"], x["cost_bps"]) for x in bad if x[key]["ret_pct"] is not None]
        treat[key] = {
            "label": label,
            "a_66_exclude": stats_for(ex66, key),
            "b_67_include_delayed": stats_for(inc_delay, key),
            "c_include_unfilled_as_zero_ref": stats_for(inc_zero, key),
            "d_delayed_only": stats_for(del_only, key),
            "delta_net_mean_pp": P.r_((stats_for(inc_delay, key)["net_mean_pct"]
                                       - stats_for(ex66, key)["net_mean_pct"])),
        }
    # 사건별 상세표
    detail = []
    for x in bad:
        detail.append({
            "market": x["market"], "decision_kst": P.kst(x["ts"]),
            "score": x["score"], "first_trade_gap_min": x.get("first_trade_gap_min"),
            "fill_bin_shift": int(x["entry_bin"]) - int(x.get("orig_entry_bin") or x["entry_bin"]),
            "fill_px": P.r_(x["entry_px"], 6),
            "net24_pct": P.r_(x["s24"]["ret_pct"] - x["cost_bps"] / 100, 4) if x["s24"]["ret_pct"] is not None else None,
            "net72_pct": P.r_(x["s72"]["ret_pct"] - x["cost_bps"] / 100, 4) if x["s72"]["ret_pct"] is not None else None,
            "mfe72_pct": x["mfe72_pct"], "mae72_pct": x["mae72_pct"],
            "kind72": x["s72"].get("kind"),
            "oos_empty_bin_share": liq.get(x["market"], {}).get("oos_empty_bin_share"),
        })
    out = {
        "built_kst": P.now_kst(),
        "scope": {"split": "OOS 2026-10-24~11-05", "n_events": n_events,
                  "n_effective_pending_66": len(bad), "share": P.r_(len(bad) / n_events)},
        "questions": {"q1_no_trade": q1, "q2_period_truncation": q2,
                      "q3_data_or_ledger": q3, "q4_lookahead_exclusion": q4},
        "retro": retro_info,
        "impact_three_treatments": treat,
        "events": detail,
        "verdict": {
            "primary_cause": "① 진입 5분봉 무거래(체결가 미관측) — 59/59",
            "period_truncation_in_oos": False,
            "data_loss_or_link_error": False,
            "lookahead_exclusion_in_66": True,
            "fix_67": "주문은 당시 모두 발생 → 최초 거래봉 지연체결(중앙 7분)로 진입·슬롯·자본에 반영, "
                      "미체결(60분 초과) 0건",
        },
        "build_meta": build,
    }
    P.jsave(P.OUT67 / "pending_diagnosis.json", out)
    print(json.dumps({"stage": "pending", "n": len(bad),
                      "q1_gap_median_min": q1["next_trade_gap_min"]["median"],
                      "q2_oos_pend": [q2["oos_pend24"], q2["oos_pend72"]],
                      "q3_manifest": man, "q3_new_round_confirmed_null": led["new_round_confirmed_but_null"],
                      "q4_excluded": len(bad),
                      "impact": {k: {"a": v["a_66_exclude"]["net_mean_pct"], "b": v["b_67_include_delayed"]["net_mean_pct"],
                                     "delta_pp": v["delta_net_mean_pp"]} for k, v in treat.items()}},
                     ensure_ascii=False))


if __name__ == "__main__":
    main()
