#!/usr/bin/env python3
"""제85차 트랙A 1항 — 04시 보고(390 확정 기준) 재계산 + 발송 증거 수집.

· 창: 2026-11-24 04:00 ~ 2026-11-25 04:00 KST (exit_ts 기준)
· 04:00 확정 = settled_at <= 04:00
· 이벤트 시각 재구성 = 창 내 청산 전체(432)
"""
import json, sys, hashlib, sqlite3, os
from pathlib import Path
from datetime import datetime, timezone, timedelta

sys.path.insert(0, "<WORKSPACE>/research")
import daily_report_generator as G

KST = timezone(timedelta(hours=9))
WS = Path("<WORKSPACE>")
OUT = WS / "research/.p85_track_a/p1_facts.json"
LO = int(datetime(2026, 11, 24, 4, 0, tzinfo=KST).timestamp())
HI = int(datetime(2026, 11, 25, 4, 0, tzinfo=KST).timestamp())


def blocks():
    out = {}
    for mk, tracks in G.TRACKS.items():
        for name, path in tracks:
            out[name] = G.track_block(name, path, LO, HI)
    out["PORTFOLIO"] = G.portfolio_block(LO, HI)
    return out


def summarize(rows, key="pnl"):
    pn = [r[key] for r in rows if r.get(key) is not None]
    slot = G.capital_curve(rows)
    return {"n": len(pn), "sum": round(sum(pn), 4) if pn else None,
            "mean": round(sum(pn) / len(pn), 6) if pn else None,
            "wins": sum(1 for x in pn if x > 0),
            "ci95": G.ci95(pn), "slot3_return": slot[0], "slot3_mdd": slot[1], "slot3_skipped": slot[2]}


def main():
    b = blocks()
    g3, zv, pf = b["UPBIT_GEN3"], b["UP_ZVOL_GATE"], b["PORTFOLIO"]

    def confirmed(blk):
        ids = set(blk["confirmed_ids"])
        # confirmed_ids 는 60건까지만 담기므로 trades_window 에서 직접 거른다(최대 432건).
        rows = []
        for r in blk["trades_window"]:
            if r["id"] in ids:
                rows.append(r)
        return rows

    # trades_window 에는 confirm_ep 가 없으므로 liquidation_timeline 으로 04:00 확정 여부를 판정
    def split(blk):
        tl = {t["id"]: t for t in blk["liquidation_timeline"]}
        conf, after, unk = [], [], []
        for r in blk["trades_window"]:
            t = tl.get(r["id"], {})
            st = t.get("status")
            (conf if st == "4시 확정 포함" else after if st == "4시 이후 확정" else unk).append(r)
        return conf, after, unk

    res = {}
    for name, blk in (("UPBIT_GEN3", g3), ("UP_ZVOL_GATE", zv)):
        c, a, u = split(blk)
        res[name] = {"event": summarize(blk["trades_window"]),
                     "confirmed_0400": summarize(c),
                     "after_0400": summarize(a),
                     "unknown": summarize(u),
                     "counts": {"event": len(blk["trades_window"]), "confirmed": len(c),
                                "after": len(a), "unknown": len(u),
                                "block_confirmed": blk["confirmed_by_cutoff"]}}
    pc, pa, pu = [], [], []
    for r in pf["trades_window"]:
        tl = {x["symbol"]: x for x in pf["liquidation_timeline"]}
        st = tl.get(r["symbol"], {}).get("status")
        (pc if st == "4시 확정 포함" else pa if st == "4시 이후 확정" else pu).append(r)
    res["PORTFOLIO"] = {"event": summarize(pf["trades_window"]),
                        "confirmed_0400": summarize(pc), "after_0400": summarize(pa),
                        "unknown": summarize(pu),
                        "counts": {"event": len(pf["trades_window"]), "confirmed": len(pc),
                                   "after": len(pa), "unknown": len(pu),
                                   "block_unknown": pf["confirm_unknown"]}}
    # UP 전체(390) = GEN3 381 + ZVOL 9
    allc = res["UPBIT_GEN3"]["confirmed_0400"], res["UP_ZVOL_GATE"]["confirmed_0400"]
    up = {"n": allc[0]["n"] + allc[1]["n"],
          "sum": round((allc[0]["sum"] or 0) + (allc[1]["sum"] or 0), 4),
          "wins": allc[0]["wins"] + allc[1]["wins"]}
    up["mean"] = round(up["sum"] / up["n"], 6) if up["n"] else None
    # UP 전체 3슬롯: 두 트랙 확정분을 합쳐 하나의 곡선으로
    cg3, _, _ = split(g3)
    czv, _, _ = split(zv)
    slot_all = G.capital_curve(cg3 + czv)
    up["slot3_return"], up["slot3_mdd"], up["slot3_skipped"] = slot_all
    res["UP_ALL"] = up
    res["UP_ALL_EVENT"] = {"n": g3["event_in_window"] + zv["event_in_window"],
                           "sum": round((g3["sum_pnl_window"] or 0) + (zv["sum_pnl_window"] or 0), 4)}
    res["UP_ALL_EVENT"]["mean"] = round(res["UP_ALL_EVENT"]["sum"] / res["UP_ALL_EVENT"]["n"], 6)
    ev = g3["trades_window"] + zv["trades_window"]
    s_ev = G.capital_curve(ev)
    res["UP_ALL_EVENT"]["slot3_return"], res["UP_ALL_EVENT"]["slot3_mdd"] = s_ev[0], s_ev[1]
    res["UP_ALL_EVENT"]["wins"] = sum(1 for r in ev if (r["pnl"] or 0) > 0)

    # ── 실발송 증명: rec_id 10건의 메시지 종류·자격
    recs = []
    for mk, sa in (("UP", G.SA_UP), ("KR", G.SA_KR)):
        p = sa / "state" / "telegram_delivery.jsonl"
        for line in p.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            r = json.loads(line)
            refs = r.get("refs") or []
            if not refs:
                continue
            tag = r.get("tag") or ""
            kind = ("점검(probe)" if "점검" in tag else
                    "모의 체결·청산 속보" if "체결·청산" in tag else
                    "정기보고" if tag.startswith("[정기") else
                    "일일결산" if "일일결산" in tag else
                    "아침 브리핑" if "아침 브리핑" in tag else "기타")
            for ref in refs:
                recs.append({"market": mk, "rec_id": ref.get("rec_id"), "track": ref.get("track"),
                             "symbol": ref.get("symbol"), "trade_id": ref.get("trade_id"),
                             "message_id": r.get("message_id"), "sent_at": r.get("sent_at"),
                             "ok": r.get("ok"), "http_status": r.get("http_status"),
                             "tag": tag, "message_kind": kind,
                             "server_accepted": bool(r.get("ok") and r.get("message_id")),
                             "terminal_received": (r.get("stages") or {}).get("terminal_received"),
                             "user_read": (r.get("stages") or {}).get("user_read")})
    res["rec_proof"] = recs
    res["rec_proof_counts"] = {"total": len(recs),
                               "UP": sum(1 for x in recs if x["market"] == "UP"),
                               "KR": sum(1 for x in recs if x["market"] == "KR"),
                               "probe": sum(1 for x in recs if x["message_kind"].startswith("점검")),
                               "mock_fill_exit": sum(1 for x in recs if x["message_kind"].startswith("모의")),
                               "live_recommendation": sum(1 for x in recs if x["message_kind"] == "실전 추천")}

    # ── 825 발송 증거
    marker = G.RESEARCH / ".daily" / "auto_report_sent_20261125.json"
    dlog = G.RESEARCH / ".daily" / "auto_report_delivery.jsonl"
    ev825 = {"marker_path": str(marker.relative_to(WS)), "marker": G.jload(marker, {})}
    lines = [json.loads(l) for l in dlog.read_text(encoding="utf-8").splitlines() if l.strip()]
    ev825["delivery_lines"] = lines
    ln = [l for l in lines if l.get("message_id") == "825"][-1]
    ev825["accepted_at"] = ln["sent_at"]
    ev825["api"] = ln["api"]
    ev825["http_status"] = ln["http_status"]
    ev825["text_sha256_recorded"] = ln["text_sha256"]
    ev825["text_len"] = ln["text_len"]
    ev825["tag"] = ln["tag"]
    md = G.RESEARCH / "reports" / "daily_review_20261125.md"
    ev825["md_path"] = str(md.relative_to(WS))
    ev825["md_sha256"] = hashlib.sha256(md.read_bytes()).hexdigest()
    # 본문 지문 재계산: 발송 본문 = tag + "\n" + md_to_tg_html(head 46줄, 각주 포함)
    text_md = md.read_text(encoding="utf-8")
    head = "\n".join(text_md.splitlines()[:46])
    head += ("\n\n📎 전체 보고서: `%s`\n<i>04시 자동 종합 보고 · %s · AI 사용량 0</i>"
             % (str(md.relative_to(WS)), "2026-11-25"))
    body = ev825["tag"] + "\n" + G.md_to_tg_html(head)
    ev825["recomputed_sha256"] = hashlib.sha256(body.encode("utf-8")).hexdigest()
    ev825["recomputed_len"] = len(body)
    ev825["fingerprint_match"] = (ev825["recomputed_sha256"][:16] == ev825["text_sha256_recorded"])
    ev825["scheduled_run"] = {"run_dir": "scheduled-actions/🌅-매일-04시-종합-성과-리뷰-보고서/runs/20261124T190011Z",
                              "scheduled_at_utc": "2026-11-24T19:00:00Z",
                              "scheduled_at_kst": "2026-11-25T04:00:00+09:00",
                              "finished_at_kst": "2026-11-25T04:00:48+09:00"}
    ev825["dedupe"] = {"marker": "research/.daily/auto_report_sent_20261125.json",
                       "guard": "daily_report_generator.py: 같은 날짜·같은 기준시각이면 --force-send 없이는 재발송 금지",
                       "tg_sent_flag_file": "없음(이 생성기는 flag 파일을 쓰지 않는다 — 마커 JSON이 중복 방지 기록)"}
    res["m825"] = ev825

    OUT.write_text(json.dumps(res, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({k: res[k] for k in ("UPBIT_GEN3", "UP_ZVOL_GATE", "UP_ALL", "UP_ALL_EVENT")},
                     ensure_ascii=False, indent=1))
    print(json.dumps(res["rec_proof_counts"], ensure_ascii=False))
    print("825", json.dumps({k: ev825[k] for k in ("accepted_at", "text_sha256_recorded", "recomputed_sha256",
                                                   "recomputed_len", "text_len", "fingerprint_match")},
                            ensure_ascii=False))


if __name__ == "__main__":
    main()
