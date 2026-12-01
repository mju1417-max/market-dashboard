#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""85차 트랙C 1항 — 원장 고정(5 시점) · 거래 ID별 대조 · 청산 회계 검증 · TRUMP 사례 · KR S16 대조.

원장 스냅숏은 research/.p85_track_c/frozen/ 에 동결한 사본을 쓴다(운영 파일은 계속 갱신됨).
GitHub 공개 스냅숏(data/status.json, monitor/latest.json)의 track별 카운터와 대조한다.
산출물: artifacts/freeze_reconcile.json, liquidation_audit.json, trump_case.json, kr_s16_reconcile.json
"""
import json, os, sqlite3, statistics, subprocess, hashlib, collections, datetime as dt, glob

W = "<WORKSPACE>"
RES = W + "/research"
FROZ = RES + "/.p85_track_c/frozen"
UPDB = W + "/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
KRST = W + "/scheduled-actions/🇰🇷-한국주식-패턴-분석/state"
REPO = W + "/tmp/md_repo"
OUT = RES + "/.p85_track_c/artifacts"
os.makedirs(OUT, exist_ok=True)
KST = dt.timezone(dt.timedelta(hours=9))


def ep(s):
    if s is None:
        return None
    s = s.replace("T", " ")[:19]
    if len(s) == 16:
        s += ":00"
    return int(dt.datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=KST).timestamp())


def iso(e):
    return dt.datetime.fromtimestamp(e, KST).strftime("%Y-%m-%d %H:%M:%S")


def utc(e):
    return dt.datetime.fromtimestamp(e, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


FREEZES = [
    ("F1", "2026-11-24 13:25:00", "2026-11-24 13:25:00", "5215fc7"),
    ("F2", "2026-11-24 14:15:00", "2026-11-24 14:15:00", "45ceffb"),
    ("F3", "2026-11-24 15:50:00", "2026-11-24 15:50:00", "df33ec1"),
    ("F4", "2026-11-25 04:00:00", "2026-11-25 04:01:00", "32ef64c"),
    ("F5", "2026-11-25 06:55:00", "2026-11-25 06:55:00", "e9bce8a"),
]


def load_frozen():
    g = sorted(glob.glob(FROZ + "/gen3_*.json"))[-1]
    a = sorted(glob.glob(FROZ + "/archive_*.jsonl"))[-1]
    d = json.load(open(g))
    arc = [json.loads(l) for l in open(a)]
    rows = {}
    for r in arc:
        r = dict(r); r["_src"] = "archive"; rows[r["id"]] = r
    for r in d["closed"]:
        r = dict(r); r["_src"] = "live"; rows[r["id"]] = r
    return d, rows, g, a


def gh_track(commit, track):
    blob = subprocess.run(["git", "show", commit + ":data/status.json"], cwd=REPO, capture_output=True, text=True).stdout
    d = json.loads(blob)
    for t in d.get("forward_tracks", []):
        if t.get("track") == track:
            return {"generated_at": d["generated_at"], "commit": commit, **{k: t.get(k) for k in
                    ("signals", "entries", "open", "closed", "wins", "sum_pnl_pct", "no_fill")}}
    return {"generated_at": d.get("generated_at"), "commit": commit}


def main():
    d, rows, gpath, apath = load_frozen()
    P = lambda r: float(r.get("pnl_pct") or 0.0)
    stats = d["stats"]
    settled_with = [r for r in rows.values() if r.get("settled_at")]
    recovered = [r for r in rows.values() if not r.get("settled_at") and r.get("recovered_from")]
    nofill = [r for r in rows.values() if not r.get("settled_at") and not r.get("recovered_from")]
    rec_sum = sum(P(r) for r in recovered)

    freezes = []
    for name, cuttxt, cuttxt_inc, commit in FREEZES:
        cut = ep(cuttxt_inc)
        a = [r for r in settled_with if ep(r["settled_at"]) <= cut]
        ids = {r["id"] for r in a} | {r["id"] for r in recovered}
        pnl = {r["id"]: P(r) for r in a}
        pnl.update({r["id"]: P(r) for r in recovered})
        gh = gh_track(commit, "UPBIT_GEN3")
        freezes.append({"freeze": name, "cutoff_kst": cuttxt, "cutoff_used": cuttxt_inc, "commit": commit,
                        "reconstructed_n": len(ids), "reconstructed_sum_pnl_pct": round(sum(pnl.values()), 4),
                        "gh_closed": gh.get("closed"), "gh_sum_pnl_pct": gh.get("sum_pnl_pct"),
                        "gh_signals": gh.get("signals"), "gh_open": gh.get("open"), "gh_no_fill": gh.get("no_fill"),
                        "gh_generated_at": gh.get("generated_at"),
                        "d_n": (gh.get("closed") or 0) - len(ids),
                        "d_sum": round((gh.get("sum_pnl_pct") or 0) - sum(pnl.values()), 4),
                        "ids": ids, "pnl": pnl})

    intervals = []
    for A, B in zip(freezes, freezes[1:]):
        new_ids = B["ids"] - A["ids"]
        new = [rows[i] for i in new_ids]
        delayed = [r for r in new if r.get("exit_ts_epoch") and r["exit_ts_epoch"] <= ep(A["cutoff_used"])]
        real_new = [r for r in new if r not in delayed]
        corr = [(i, A["pnl"][i], B["pnl"][i]) for i in (A["ids"] & B["ids"]) if abs(A["pnl"][i] - B["pnl"][i]) > 1e-6]
        intervals.append({
            "from": A["freeze"], "to": B["freeze"],
            "new_ids": len(new_ids), "new_exit_after_prev_cutoff": len(real_new),
            "delayed_settlement": len(delayed), "corrections": len(corr),
            "correction_detail": [{"id": i, "before": round(x, 4), "after": round(y, 4)} for i, x, y in corr],
            "sum_pnl_new": round(sum(P(r) for r in new), 4),
            "gh_closed_delta": (B["gh_closed"] or 0) - (A["gh_closed"] or 0),
            "gh_sum_delta": round((B["gh_sum_pnl_pct"] or 0) - (A["gh_sum_pnl_pct"] or 0), 4),
            "recon_delta_n": B["reconstructed_n"] - A["reconstructed_n"],
            "recon_delta_sum": round(B["reconstructed_sum_pnl_pct"] - A["reconstructed_sum_pnl_pct"], 4),
            "delayed_detail": [{"id": r["id"], "symbol": r["symbol"], "exit_kst": r.get("exit_ts"),
                                "settled_kst": r.get("settled_at"), "pnl": P(r)} for r in delayed],
            "new_trades": [{"id": r["id"], "symbol": r["symbol"], "entry_kst": r.get("entry_ts"),
                            "exit_kst": r.get("exit_ts"), "settled_kst": r.get("settled_at"),
                            "pnl": P(r), "reason": r.get("exit_reason"), "hold_sec": r.get("hold_sec"),
                            "mfe": r.get("mfe_pct"), "mae": r.get("mae_pct")}
                           for r in sorted(new, key=lambda x: int(x["id"].split("-")[1]))],
        })

    # 04:00 report per-ID pnl vs now (correction detection after 04:00)
    rep = json.load(open(RES + "/evaluation_summaries/daily_review_20261125.json"))
    rep_ids = {}
    for t in rep["markets"]["UP"]["tracks"]:
        for x in t.get("liquidation_timeline") or []:
            rep_ids[x["id"]] = x["pnl"]
    after = [{"id": i, "symbol": rows[i]["symbol"], "pnl_at_0400": p, "pnl_now": P(rows[i]),
              "delta": round(P(rows[i]) - p, 4)} for i, p in rep_ids.items()
             if i in rows and abs(P(rows[i]) - p) > 1e-6]
    after.sort(key=lambda x: abs(x["delta"]), reverse=True)

    # 04:00 batch timing
    batches = collections.Counter(r["settled_at"] for r in settled_with
                                  if ep(r["settled_at"]) >= ep("2026-11-25 03:50:00") and ep(r["settled_at"]) <= ep("2026-11-25 04:10:00"))

    freeze_doc = {
        "generated_at": dt.datetime.now(KST).isoformat(),
        "frozen_files": {"gen3": gpath, "archive": apath,
                         "gen3_sha256": hashlib.sha256(open(gpath, "rb").read()).hexdigest(),
                         "archive_sha256": hashlib.sha256(open(apath, "rb").read()).hexdigest(),
                         "stats": stats, "trade_seq": d["trade_seq"],
                         "counts": {"live_closed": len(d["closed"]), "archive": len(rows) - len(d["closed"]),
                                    "settled_with_settled_at": len(settled_with),
                                    "recovered_no_settled_at": len(recovered),
                                    "no_fill": len(nofill), "open": len(d["open"]), "pending": len(d["pending"])},
                         "sum_check": {"settled": round(sum(P(r) for r in settled_with), 4),
                                       "recovered": round(rec_sum, 4),
                                       "total": round(sum(P(r) for r in settled_with) + rec_sum, 4),
                                       "ledger_stats_sum": stats["sum_pnl_pct"],
                                       "ledger_stats_n_closed": stats["n_closed"],
                                       "n_check": len(settled_with) + len(recovered)}},
        "freezes": [{k: v for k, v in f.items() if k not in ("ids", "pnl")} for f in freezes],
        "intervals": intervals,
        "settle_batches_0350_0410": dict(sorted(batches.items())),
        "corrections_after_0400": after,
        "note": "F4는 04:00:31 GitHub 스냅숏과 맞추기 위해 cutoff 04:01:00을 썼다(정산 배치가 04:00:10~04:00:22에 찍힘). "
                "recovered 96건은 11-24 07:30 마이그레이션이 이전 보고 스냅숏에서 복원한 확정 거래로 settled_at이 없어 전 시점 공통 포함했다.",
    }
    json.dump(freeze_doc, open(OUT + "/freeze_reconcile.json", "w"), ensure_ascii=False, indent=1)

    # ================= liquidation audit =================
    con = sqlite3.connect("file:" + UPDB + "?mode=ro", uri=True)

    def bar_at(sym, e):
        return con.execute("select open,close,high,low,volume from candles_1m where market=? and ts_utc=?",
                           (sym, utc(e))).fetchone()

    def bars_between(sym, e0, e1):
        return con.execute("select ts_utc,open,high,low,close,volume from candles_1m where market=? and ts_utc between ? and ? order by ts_utc",
                           (sym, utc(e0), utc(e1))).fetchall()

    audit, cls_counter = [], collections.Counter()
    for r in sorted(rows.values(), key=lambda x: int(x["id"].split("-")[1])):
        t = {"id": r["id"], "symbol": r["symbol"], "src": r["_src"]}
        if not r.get("entry_ts_epoch") or not r.get("exit_ts_epoch"):
            t["class"] = "no_entry_or_exit_ts"
            cls_counter[t["class"]] += 1
            audit.append(t)
            continue
        ent, ext = r["entry_ts_epoch"], r["exit_ts_epoch"]
        win_end = ent + 7200
        b = bar_at(r["symbol"], ext)
        rec_xp = r.get("exit_price")
        t.update({"entry_kst": r["entry_ts"], "exit_kst": r["exit_ts"], "window_end_kst": iso(win_end),
                  "hold_sec": ext - ent, "window_minus_exit_sec": win_end - ext,
                  "exit_reason": r.get("exit_reason"), "pnl_pct": P(r),
                  "settled_at": r.get("settled_at"),
                  "settled_lag_sec": (ep(r["settled_at"]) - ext) if r.get("settled_at") else None,
                  "exit_price_recorded": rec_xp, "exit_bar_close": b[1] if b else None,
                  "exit_bar_exists": b is not None,
                  "exit_price_match": (b is not None and abs((b[1] or 0) - (rec_xp or 0)) <= max(1e-6, 1e-9 * abs(b[1]))) if rec_xp else None,
                  "entry_delay_after_decision": r.get("entry_after_decision_sec"),
                  "entry_causal_ok": r.get("entry_causal_ok"),
                  "mfe": r.get("mfe_pct"), "mae": r.get("mae_pct")})
        if r.get("exit_reason") in ("TP", "SL", "TP(갭)", "SL(갭)"):
            cls = "trigger_" + r["exit_reason"]
        elif abs(t["window_minus_exit_sec"]) <= 60:
            cls = "expiry_exact"
        elif t["window_minus_exit_sec"] > 60:
            cls = "expiry_stale_lastbar"
        else:
            cls = "expiry_after_window"
        t["class"] = cls
        ne, xp = r.get("net_entry_price"), rec_xp
        if ne and xp:
            t["pnl_recomputed"] = round((xp * (1 - 0.0005) * (1 - 0.0005) / ne - 1) * 100, 4)
            t["pnl_recompute_diff"] = round(t["pnl_recomputed"] - P(r), 4)
        cls_counter[cls] += 1
        audit.append(t)

    stale = [a["window_minus_exit_sec"] for a in audit if a.get("class") == "expiry_stale_lastbar"]
    mismatch = [a for a in audit if a.get("exit_price_match") is False]
    pnl_bad = [a for a in audit if a.get("pnl_recompute_diff") is not None and abs(a["pnl_recompute_diff"]) > 0.005]
    no_bar = [a for a in audit if a.get("exit_bar_exists") is False]
    # stale가 큰 것: 만기 대비 10분 이상 이른 봉으로 청산
    big_stale = sorted([a for a in audit if (a.get("window_minus_exit_sec") or 0) > 600], key=lambda x: -x["window_minus_exit_sec"])
    lag = sorted([a["settled_lag_sec"] for a in audit if a.get("settled_lag_sec") is not None])
    evidence = {
        "generated_at": dt.datetime.now(KST).isoformat(),
        "n_audited": len(audit), "class_counts": dict(cls_counter),
        "expiry_stale": {"n": len(stale), "p50_sec": statistics.median(stale) if stale else None,
                         "p90_sec": sorted(stale)[int(0.9 * len(stale))] if stale else None,
                         "max_sec": max(stale) if stale else None,
                         "gt600_sec": sum(1 for x in stale if x > 600)},
        "expiry_after_window": sum(1 for a in audit if a.get("class") == "expiry_after_window"),
        "exit_bar_missing": {"n": len(no_bar), "sample": no_bar[:10]},
        "exit_price_mismatch": {"n": len(mismatch), "sample": mismatch[:10]},
        "pnl_recompute_mismatch": {"n": len(pnl_bad), "sample": pnl_bad[:10]},
        "entry_causal_violations": sum(1 for a in audit if a.get("entry_causal_ok") is False),
        "entry_delay_after_decision_p50": statistics.median([a["entry_delay_after_decision"] for a in audit if a.get("entry_delay_after_decision") is not None]) if any(a.get("entry_delay_after_decision") is not None for a in audit) else None,
        "settle_lag_p50_sec": statistics.median(lag) if lag else None,
        "settle_lag_p90_sec": lag[int(0.9 * len(lag))] if lag else None,
        "big_stale_sample": [{"id": a["id"], "symbol": a["symbol"], "entry": a["entry_kst"], "exit": a["exit_kst"],
                              "stale_sec": a["window_minus_exit_sec"], "pnl": a["pnl_pct"]} for a in big_stale[:30]],
        "rows": audit,
    }
    json.dump(evidence, open(OUT + "/liquidation_audit.json", "w"), ensure_ascii=False, indent=1)

    # ================= TRUMP case =================
    tr = rows["UPBIT_GEN3-01085"]
    ent = ep(tr["entry_ts"])
    tb = bars_between("KRW-TRUMP", ent - 900, ent + 4 * 3600)
    rec = con.execute("select bar_ts, received_at from bar_receipts where market='KRW-TRUMP' and bar_ts between ? and ? order by bar_ts",
                      (ent - 900, ent + 4 * 3600)).fetchall()
    prev = bars_between("KRW-TRUMP", ent - 600, ent)
    trump = {
        "id": tr["id"], "symbol": tr["symbol"], "status": tr.get("status"),
        "signal_bar_ts": tr.get("signal_bar_ts"), "bar_close_at": tr.get("bar_close_at"),
        "decision_at": tr.get("decision_at"), "entry_ts": tr.get("entry_ts"), "entry_price": tr.get("entry_price"),
        "exit_ts": tr.get("exit_ts"), "exit_price": tr.get("exit_price"), "exit_reason": tr.get("exit_reason"),
        "hold_sec": tr.get("hold_sec"), "pnl_pct": tr.get("pnl_pct"), "settled_at": tr.get("settled_at"),
        "window_end_expected": iso(ent + 7200),
        "bars_after_entry": [{"kst": iso(ep(x[0].replace('T', ' ')) + 9 * 3600), "o": x[1], "h": x[2], "l": x[3], "c": x[4]} for x in tb],
        "bars_before_entry": [{"kst": iso(ep(x[0].replace('T', ' ')) + 9 * 3600), "c": x[4]} for x in prev],
        "receipts_after_entry": [{"bar_kst": iso(b + 9 * 3600), "received_kst": iso(r + 9 * 3600), "lag_sec": r - b} for b, r in rec],
        "classification": {
            "verdict": "세 가지가 겹쳤다 — (a) 시장 조기 청산 아님, (b) 만기 시각이 아닌 '마지막 가용봉' 시각 표기, (c) 3시간3분 지연 정산",
            "actual_early_exit": False,
            "reason": "TP/SL 트리거가 없고 120분 만기 규칙인데 exit_ts=22:02(진입 1분 뒤)다. 22:03 이후 1분봉 수신이 끊겨 "
                      "settle_open 의 'bars[-1] 종가' 경로가 마지막 봉(22:02)을 청산가로 썼고, 라벨은 plain '120분 만기'로 남았다.",
            "timestamp_artifact": "exit_ts 22:02 는 만기(00:01)도 실제 청산 시각도 아니다 — '정산 시점에 존재하던 마지막 봉' 시각",
            "delayed_settlement": "settled_at 2026-11-25 04:05:03 (수집 재개 후 첫 정산 배치)",
            "impact": "이 거래의 -0.462%는 22:02 가격 기준이며 00:01 실제 만기 가격이 아니다. 데이터 공백 구간 청산 9건 전체가 같은 경로다.",
        },
    }
    json.dump(trump, open(OUT + "/trump_case.json", "w"), ensure_ascii=False, indent=1)

    # 같은 경로(공백 구간) 청산 목록: exit_ts <= 22:02 and entry 21:5x
    gap_closed = [a for a in audit if a.get("exit_kst") and str(a["exit_kst"]).startswith("2026-11-24T22:0")
                  and (a.get("window_minus_exit_sec") or 0) > 600]
    json.dump({"gap_window_closed": gap_closed}, open(OUT + "/gap_window_closed.json", "w"), ensure_ascii=False, indent=1)

    # ================= KR S16 =================
    ks = json.load(open(KRST + "/forward_trades_kr_s16.json"))
    st = ks["stats"]
    kr = {"stats": st, "open": [{k: o.get(k) for k in ("id", "symbol", "name", "entry_date", "entry_ts", "entry_price", "decision_at", "signal_date", "executed_at", "resolved_at")} for o in ks["open"]],
          "pending_n": len(ks["pending"]),
          "pending_dates": dict(collections.Counter(p.get("signal_date") for p in ks["pending"])),
          "pending_sample": [{k: p.get(k) for k in ("id", "name", "signal_date", "entry_target_date", "status", "created_at")} for p in ks["pending"][:8]],
          "last_status": ks.get("last_status"),
          "data_gaps": ks.get("data_gaps"),
          "arithmetic": {"signals": st["signals_detected"], "entries": st["entries"], "no_fill": st["no_fill"],
                         "pending": st.get("pending_entries"), "open": st.get("open_positions"),
                         "entries_plus_nofill_plus_pending": st["entries"] + st["no_fill"] + st.get("pending_entries", 0),
                         "diff_vs_signals": st["entries"] + st["no_fill"] + st.get("pending_entries", 0) - st["signals_detected"]},
          "entries_on_1124": [o for o in ks["open"] if str(o.get("entry_date")) == "2026-11-24"],
          "entry_dates": dict(collections.Counter(o.get("entry_date") for o in ks["open"])),
          "report_claim": "04시 보고 KR_S16: 이 창 신규 진입 0, 미확정 6, 대기 38",
          "mismatch": "장부에는 entry_date=2026-11-24 (15:30, 창 안) 3건이 있어 '신규 진입 0'과 어긋난다. "
                      "또 신호 370 ≠ 진입 6 + 미체결 355 + 대기 38 = 399 (29건 차). 대기 38건은 11-24 신호이며 "
                      "entry_target_date(11-25 15:30) 전이라 아직 진입/미체결 어느 쪽으로도 확정되지 않은 후보다.",
          }
    json.dump(kr, open(OUT + "/kr_s16_reconcile.json", "w"), ensure_ascii=False, indent=1)

    print(json.dumps({
        "sum_check": freeze_doc["frozen_files"]["sum_check"],
        "freezes": [{k: f[k] for k in ("freeze", "reconstructed_n", "reconstructed_sum_pnl_pct", "gh_closed", "gh_sum_pnl_pct", "d_n", "d_sum")} for f in freeze_doc["freezes"]],
        "intervals": [{k: i[k] for k in ("from", "to", "new_ids", "delayed_settlement", "corrections", "new_exit_after_prev_cutoff", "sum_pnl_new", "gh_closed_delta", "gh_sum_delta")} for i in intervals],
        "batches": freeze_doc["settle_batches_0350_0410"],
        "audit": {k: v for k, v in evidence.items() if k not in ("rows", "big_stale_sample", "exit_bar_missing", "exit_price_mismatch", "pnl_recompute_mismatch")},
        "audit_counts": {k: (v["n"] if isinstance(v, dict) else v) for k, v in evidence.items() if k in ("exit_bar_missing", "exit_price_mismatch", "pnl_recompute_mismatch")},
        "trump": {"hold": trump["hold_sec"], "exit": trump["exit_ts"], "settled": trump["settled_at"],
                  "bars_after": len(trump["bars_after_entry"]), "bars_before": len(trump["bars_before_entry"]),
                  "receipts": len(trump["receipts_after_entry"]),
                  "window_end": trump["window_end_expected"]},
        "gap_closed_n": len(gap_closed),
        "kr": kr["arithmetic"], "kr_entries_24": len(kr["entries_on_1124"]), "kr_entry_dates": kr["entry_dates"],
    }, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
