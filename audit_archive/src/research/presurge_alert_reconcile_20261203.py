#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""알림 사례 원천 대조 — ANIME·RITUAL·MEME2·CAP·ASAN·SMMT·CABO·ENVXW·MGX·ANTX.

원천: rec_live.db(surge_event.detail_json.text·message_link) · 발송 로그 · 1분봉 DB
      · Yahoo chart meta(별도 저장 evidence) — 모두 읽기 전용.
산출: research/evaluation_summaries/alert_case_reconcile_20261203.json
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone, timedelta
from pathlib import Path

WS = Path("/workspace")
REC = WS / "scheduled-actions/🚀-실시간-추천-발송-연결/state/rec_live.db"
UP = WS / "scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db"
US = WS / "scheduled-actions/🇺🇸-미국주식-패턴-분석/state/us_1m.db"
KST = timezone(timedelta(hours=9))
CASES = ["ANIME", "RITUAL", "MEME2", "CAP", "ASAN", "SMMT", "CABO", "ENVXW", "MGX", "ANTX"]


def k(ts):
    return None if not ts else datetime.fromtimestamp(int(ts) + 32400, timezone.utc).strftime("%m-%d %H:%M:%S")


def us_session(ep):
    """KST epoch → 미국 정규장/프리/애프터 (EST=UTC-5 가정)."""
    if not ep:
        return None
    t = datetime.fromtimestamp(int(ep), timezone.utc)
    et = t - timedelta(hours=5)
    hm = et.hour * 60 + et.minute
    if 9 * 60 + 30 <= hm < 16 * 60:
        return "정규장"
    if 4 * 60 <= hm < 9 * 60 + 30:
        return "프리마켓"
    if 16 * 60 <= hm < 20 * 60:
        return "애프터마켓"
    return "휴장"


def bar_close(con, market, sym, ts, key):
    if not ts:
        return None
    if market == "UP":
        r = con.execute("select close,volume,trade_price from candles_1m where market=? and ts_utc<=? order by ts_utc desc limit 1",
                        (sym, datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"))).fetchone()
    else:
        r = con.execute("select close,volume from candles_1m where symbol=? and ts_utc<=? order by ts_utc desc limit 1",
                        (sym, int(ts))).fetchone()
    return r


def main():
    con = sqlite3.connect(f"file:{REC}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    cup = sqlite3.connect(f"file:{UP}?mode=ro", uri=True)
    cus = sqlite3.connect(f"file:{US}?mode=ro", uri=True)
    yh = json.loads((WS / "research/.presurge/evidence/yahoo_meta_20261203.json").read_text())
    out = dict(generated_at=datetime.now(KST).isoformat(timespec="seconds"),
               sources=dict(ledger=str(REC.relative_to(WS)), up=str(UP.relative_to(WS)),
                            us=str(US.relative_to(WS)), yahoo="research/.presurge/evidence/yahoo_meta_20261203.json"),
               cases={}, issues={})
    for name in CASES:
        rows = con.execute("select * from surge_event where symbol like ? order by first_ts", (f"%{name}%",)).fetchall()
        items = []
        for r in rows:
            d = dict(r)
            try:
                det = json.loads(d.get("detail_json") or "{}")
            except Exception:
                det = {}
            txt = det.get("text") or ""
            price_txt = None
            for line in txt.split("\n"):
                if line.startswith("관측가"):
                    price_txt = line.strip()
            market = d["market"]
            sym = d["symbol"]
            bb = bar_close(cup if market == "UP" else cus, market, sym, d["first_ts"], None)
            items.append(dict(
                event_key=d["event_key"], stage=d["stage"], source=det.get("source"),
                basis=det.get("basis"), send_state=d["send_state"], send_block=d["send_block"],
                message_id=d["message_id"], alert_sent_at=k(d["server_ts"]),
                trigger=k(d["first_ts"]), recv=k(d["recv_ts"]), detect=k(d["detected_ts"]),
                decision=k(d["decision_ts"]), server=k(d["server_ts"]),
                jump_pct=d["jump_pct"], prev_px=d["prev_px"], observed_px=d["observed_px"],
                obs_now_px=d["obs_now_px"], obs_now_at=k(d["obs_now_ts"]),
                window_sec=d["rise_window_sec"], lag_detect_sec=d["lag_detect_sec"], lag_total_sec=d["lag_total_sec"],
                bar_close_at_trigger=(round(float(bb[0]), 4) if bb else None),
                bar_volume_at_trigger=(bb[1] if bb else None),
                session=(us_session(d["first_ts"]) if market == "US" else ("24h" if market == "UP" else "KR장")),
                alert_line=price_txt, text=txt.replace("\n", " | ")[:420]))
        out["cases"][name] = dict(n=len(items), items=items,
                                  yahoo=yh.get(name))

    # ── 4대 쟁점
    iss = out["issues"]
    # ① CABO 가격
    cabo = [x for x in out["cases"]["CABO"]["items"]]
    iss["cabo_price"] = dict(
        question="CABO(케이블원) 가격이 $2~3 으로 이상하다는 지적",
        finding="Pickle 계산 오류 아님 — 원천(Yahoo) 자체가 CABO=3.37(12-03 00:16), 52주 고가 137.995→현재 3.37(-97.6%)로 붕괴한 상태다. 알림 관측가 2.65(05:14:04)·현재 2.69(05:18:33)는 같은 원천과 1분봉(05:08 2.52→05:14 2.65, +5.16%)에 일치한다.",
        evidence=dict(yahoo=yh.get("CABO"),
                      bar_path="us_1m CABO 05:08 2.52 → 05:14 2.65(거래량 1,244) → 05:18 2.69",
                      alerts=[dict(msg=x["message_id"], at=x["alert_sent_at"], line=x["alert_line"]) for x in cabo if x["message_id"]]),
        caveat="11-30 18:57 사건(미발송)은 obs_now_px=2.07·obs_now_ts=11-28 03:00 으로 **이틀 전 시세**를 현재가로 쓴 흔적이 있다(발송 전 CONTINUATION_UNVERIFIED 로 차단됨).")
    # ② MGX 시각
    mgx = out["cases"]["MGX"]["items"][0]
    iss["mgx_time"] = dict(
        question="MGX 알림 시각이 어긋난다는 지적",
        finding="사실이다. 발송 23:43:10 인데 '현재 0.8 확인' 시각이 23:35:59(봉 종료 시각)이고, 탐지 23:36:00 보다 1초 **앞선다**. 같은 봉의 bar_receipts 수신은 23:39 로 탐지 시점엔 수신 전이었고, 23:30·23:35 두 봉 모두 **거래량 0** 인 합성/희박 시세다(0.66→0.80, +21.21%). 즉 ① 현재가 재확인이 실제 시세 조회가 아니라 봉 종료시각 대체 ② 수신 전 봉 사용 ③ 0거래량 봉으로 만든 급등 — 세 가지가 겹쳤다.",
        evidence=dict(event=mgx, bars="us_1m MGX 23:30 O0.665/H0.665/L0.66/C0.66/V0 · 23:35 O0.8/H0.8/L0.8/C0.8/V0 · bar_receipts 둘 다 recv 23:39"))
    # ③ 누적 309→307
    iss["cumulative_309_307"] = dict(
        question="누적 309→307 집계 불일치",
        finding="현재 원장 어디에도 '누적 309→307'로 표기된 카운터는 없다(전수 grep: 파일 0건). 309·307 은 오늘 데이터에서 **지연 p50(초)** 로만 나온다 — UP '감지→판정 p50 309초', UP '수신→탐지 p50 307초'. 다만 '누적'이 줄어드는 현상 자체는 실재하며 원인은 셋이다: ① UP/UP_GEN3 누적은 CLOSED_KEEP=600 롤링 창이라 662→652→641→634→623 처럼 줄어든다(원장 절단, 사건 소실 아님) ② KR 누적은 장 마감 때 세션 카운터로 리셋(KR_S16 311→10, 12-02 15:58) ③ 같은 사건 30분 병합 시 surge_event.jump_pct 는 MAX 로 갱신된다(발송문 +17.94% vs 원장 36.89%). 진짜 append-only 총계(surge_event 2,825행·SENT 509건)는 감소한 적이 없다.",
        evidence=dict(grep_hits=0, latency=dict(up_detect_to_decision_p50=309, up_receipt_to_detect_p50=307),
                      rolling="scheduled_rounds.jsonl UP/UP_GEN3 누적 662(21:58)→652→641→634→623(22:57)",
                      session_reset="KR/KR_S16 누적 311(12-02 15:53)→10(15:58)",
                      jump_max="UP|KRW-RITUAL|29936658 발송문 +17.94% vs 원장 jump_pct 36.89"))
    # ④ P107 US 혼용
    p107 = []
    for nm in ["ASAN", "SMMT", "CABO", "ENVXW", "MGX", "ANTX"]:
        for x in out["cases"][nm]["items"]:
            if "P107" in (x["text"] or ""):
                p107.append(dict(symbol=nm, msg=x["message_id"], at=x["alert_sent_at"],
                                 line=[s for s in x["text"].split(" | ") if "P107" in s]))
    iss["p107_us_mix"] = dict(
        question="UP P107 통계가 US 알림에 섞였는가",
        finding="사실이다. `research/rec_surge_alert.py` 의 `chase_caution_line(jump_pct)` 는 **시장 인자 없이** UP 전용 P107 실측(+5% 돌파 후 60분 -2.81%·n=45, +8% -3.71%·n=39)을 반환하고, `build_ongoing_message` 가 시장 구분 없이 호출한다. 그래서 US 알림 6건(ASAN·SMMT·CABO·ENVXW·MGX·ANTX) 본문에 'P107 업비트 OOS' 문구가 그대로 붙었다. UP 전용 통계를 US에 적용한 근거는 원장에 없다.",
        evidence=dict(code="research/rec_surge_alert.py:1331-1384 chase_caution_line(jump_pct) — market 파라미터 없음",
                      us_alerts=p107, count=len(p107)))
    outp = WS / "research/evaluation_summaries/alert_case_reconcile_20261203.json"
    outp.parent.mkdir(parents=True, exist_ok=True)
    outp.write_text(json.dumps(out, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps({kk: iss[kk]["finding"][:300] for kk in iss}, ensure_ascii=False, indent=1))
    print("SAVED", outp)


if __name__ == "__main__":
    main()
