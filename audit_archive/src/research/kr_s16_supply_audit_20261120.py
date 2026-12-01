#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/kr_s16_supply_audit_20261120.py — KR_S16 수급 인과성 개별 signal_id 감사 (제31차 P0-4).

무엇을 감사하나
  ① 각 신호가 쓴 5거래일 외국인 순매수 창을 **DB 값으로 재구성**하고, 저장된 f5 와 맞는 창을 찾는다
     (같은 날 행 포함/제외 등 최근 3개 끝점을 시도). 재구성 성공 = 그 창을 실제로 썼다는 증거다.
  ② 각 행을 `availability_exact`(first_available_at 에 실제 관측 시각)와 `availability_assumed`
     (열이 비어 '다음 거래일 09:00'으로 보수 해석)로 나눈다.
  ③ `nominal_bar_not_decision`: 신호일 15:30 에는 없던 행(faa > 신호일 15:30)을 썼는가.
     → 11-19 신호가 11-19 수급(공표 11-20 09:00)을 썼다면, 그것이 11-19 15:30 결정에 섞인 것이
       아니라 **11-20 이후 실제 의사결정**에서 쓰였는지를 signal_id 단위로 판정한다.
  ④ `decision_causal`: 실제 decision_at 이 모든 행의 faa 이후인가.
  ⑤ `same_day_supply_used`: 신호일 D 의 당일 수급 행이 창에 들어갔는가(공표 증거가 없으면 미증명).

읽기 전용 — 원장·DB 를 고치지 않는다. 결과는 research/kr_s16_supply_audit_20261120.json.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
KST = timezone(timedelta(hours=9))
STATE = SA / "🇰🇷-한국주식-패턴-분석" / "state" / "forward_trades_kr_s16.json"
DB = SA / "🇰🇷-한국주식-패턴-분석" / "state" / "kr_s16_data.db"
OUT = RES / "kr_s16_supply_audit_20261120.json"
F5_WIN = 5
MIN_DAY_SYMBOLS = 400
sys.path.insert(0, str(RES))
from krx_calendar import next_trading_day  # noqa: E402


def dt(s):
    if not s:
        return None
    t = str(s).strip()
    for cand in (t, t + "+09:00", t[:19]):
        try:
            d = datetime.fromisoformat(cand)
            return d if d.tzinfo else d.replace(tzinfo=KST)
        except ValueError:
            continue
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(t, fmt).replace(tzinfo=KST)
        except ValueError:
            continue
    return None


def faa_of(date_str, faa):
    """행의 공표 시각 — 열이 있으면 그 값(exact), 없으면 다음 거래일 09:00(assumed)."""
    if faa:
        return str(faa), "exact"
    try:
        nxt = next_trading_day(date_str)
    except Exception:
        nxt = date_str
    return nxt + "T09:00:00+09:00", "assumed"


def window_rows(sup, sym, dates, decision):
    """주어진 날짜 목록에서 의사결정 시점에 쓸 수 있는 행만 시간순으로."""
    out = []
    for d in dates:
        row = sup.get((sym, d))
        if row is None or row[0] is None:
            continue
        faa, kind = faa_of(d, row[2])
        if decision is not None and dt(faa) is not None and dt(faa) > decision:
            continue
        out.append(dict(date=d, first_available_at=faa, availability=kind,
                        foreign_net=row[0], volume=row[1]))
    return out


def main():
    state = json.loads(STATE.read_text(encoding="utf-8"))
    conn = sqlite3.connect("file:%s?mode=ro" % DB, uri=True, timeout=10)
    try:
        tdays = [r[0] for r in conn.execute(
            "SELECT date, COUNT(*) c FROM daily GROUP BY date HAVING c >= ? ORDER BY date",
            (MIN_DAY_SYMBOLS,))]
        idx = {d: i for i, d in enumerate(tdays)}
        sup = {}
        for sym, d, fn, vol, faa in conn.execute(
                "SELECT symbol, date, foreign_net, volume, first_available_at FROM supply"):
            sup[(sym, d)] = (fn, vol, faa)
        n_rows = conn.execute("SELECT COUNT(*) FROM supply").fetchone()[0]
        n_exact = conn.execute("SELECT COUNT(*) FROM supply WHERE first_available_at IS NOT NULL").fetchone()[0]
    finally:
        conn.close()

    items = {}
    for s in state.get("signals") or []:
        key = (s.get("symbol"), s.get("signal_date"))
        if key[0] and key[1]:
            items.setdefault(key, dict(s))
    for bucket in ("open", "closed", "initialization_replay", "recovery_backfill"):
        for t in state.get(bucket) or []:
            key = (t.get("symbol"), t.get("signal_date"))
            if not (key[0] and key[1]):
                continue
            rec = items.setdefault(key, dict(t))
            cz = t.get("causality") or {}
            rec.setdefault("created_at", cz.get("first_decision_at") or t.get("decision_at"))
            rec["bucket"] = bucket

    rows = []
    verdicts = Counter()
    for (sym, D), s in sorted(items.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        i = idx.get(D)
        decision_at = s.get("decision_at") or s.get("created_at")
        dec = dt(decision_at)
        rec = dict(signal_id="%s-%s" % (sym, D), symbol=sym, name=s.get("name"),
                   signal_date=D, decision_at=decision_at, bucket=s.get("bucket") or "signal",
                   stored_f5=s.get("f5"))
        if i is None:
            rec.update(verdict="signal_date_not_in_db")
            rows.append(rec)
            verdicts["signal_date_not_in_db"] += 1
            continue
        # 최근 3개 끝점(신호일 포함 / 하루 전 / 이틀 전)으로 5일 창을 재구성해 저장 f5 와 맞춘다.
        #   변형 A: faa(공표 시각) 필터 적용 / 변형 B: 필터 없이 존재하는 행 전부(당일 행 포함 가설).
        best = None
        for shift in (0, 1, 2):
            e = i - shift
            if e - F5_WIN + 1 < 0:
                continue
            dates = tdays[e - F5_WIN + 1:e + 1]
            for ignore_faa in ((False, True) if shift == 0 else (False,)):
                if ignore_faa:
                    used = []
                    for d in dates:
                        row = sup.get((sym, d))
                        if row is None or row[0] is None:
                            continue
                        faa, kind = faa_of(d, row[2])
                        used.append(dict(date=d, first_available_at=faa, availability=kind,
                                         foreign_net=row[0], volume=row[1]))
                else:
                    used = window_rows(sup, sym, dates, dec)
                if len(used) < F5_WIN:
                    continue
                used = used[-F5_WIN:]
                net = sum(u["foreign_net"] for u in used)
                vol = sum(u["volume"] or 0 for u in used)
                if vol <= 0:
                    continue
                f5 = net / vol * 100
                diff = abs(f5 - float(s["f5"])) if s.get("f5") is not None else None
                cand = dict(window_end=dates[-1], end_idx=e, used=used, f5=f5, diff=diff,
                            faa_filter_ignored=ignore_faa)
                if best is None or (diff is not None and (best["diff"] is None or diff < best["diff"])):
                    best = cand
                if diff is not None and diff <= 0.02:
                    best = cand
                    break
            if best and best["diff"] is not None and best["diff"] <= 0.02:
                break
        if best is None:
            rec.update(verdict="insufficient_rows")
            rows.append(rec)
            verdicts["insufficient_rows"] += 1
            continue
        used = best["used"]
        nominal = D + " 15:30"
        after_nominal = [u["date"] for u in used if u["first_available_at"] > nominal]
        max_faa = max(u["first_available_at"] for u in used)
        matched = best["diff"] is not None and best["diff"] <= 0.02
        rec.update(
            reconstructed_f5=round(best["f5"], 4),
            f5_diff=(round(best["diff"], 4) if best["diff"] is not None else None),
            verdict=("reconstructed" if matched else "not_reproducible"),
            window=[used[0]["date"], used[-1]["date"]],
            window_end=best["window_end"],
            same_day_supply_used=(best["window_end"] == D),
            faa_filter_ignored=best.get("faa_filter_ignored"),
            availability=dict(exact=sum(1 for u in used if u["availability"] == "exact"),
                              assumed=sum(1 for u in used if u["availability"] == "assumed")),
            used_rows=used,
            max_first_available_at=max_faa,
            rows_after_nominal_bar=len(after_nominal),
            rows_after_nominal_dates=after_nominal,
            nominal_bar_not_decision=bool(after_nominal),
            decision_causal=(dec is not None and dt(max_faa) is not None and dt(max_faa) <= dec),
        )
        rows.append(rec)
        verdicts[rec["verdict"]] += 1

    by_date = defaultdict(Counter)
    for r in rows:
        by_date[r["signal_date"]][r["verdict"]] += 1
        if r.get("same_day_supply_used"):
            by_date[r["signal_date"]]["same_day_supply_used"] += 1
        if r.get("nominal_bar_not_decision"):
            by_date[r["signal_date"]]["nominal_bar_not_decision"] += 1

    d19 = [r for r in rows if r["signal_date"] == "2026-11-19"]
    with19 = [r for r in d19 if any(u["date"] == "2026-11-19" for u in (r.get("used_rows") or []))]
    d19_summary = dict(
        n=len(d19),
        n_with_1119_supply=len(with19),
        n_with_1119_supply_but_decision_before_publication=sum(
            1 for r in with19 if not r.get("decision_causal")),
        decisions_after_1119_1530=all(
            (dt(r.get("decision_at")) or dt("2000-01-01")) > dt("2026-11-19 15:30") for r in d19) if d19 else None,
        decision_times=sorted({r.get("decision_at") for r in d19 if r.get("decision_at")})[:6],
        verdicts=dict(Counter(r["verdict"] for r in d19)),
        note=("11-19 수급 행의 공표 시각은 11-20 09:00(assumed)이다. 그 행을 쓴 11-19 신호의 실제 의사결정은 "
              "11-20 20:14 이므로 **11-19 15:30 결정에 섞이지 않았다**(decision_causal=true). "
              "다만 그 체결가는 11-19 15:30 이므로 전진이 아니라 recovery_backfill 로 간다."))

    summary = dict(
        generated_at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"),
        source=dict(state=STATE.name, db=DB.name, signals_audited=len(rows)),
        supply_table=dict(rows=n_rows, with_first_available_at=n_exact,
                          without_first_available_at=n_rows - n_exact),
        verdicts=dict(verdicts),
        reconstruction_match=verdicts.get("reconstructed", 0),
        same_day_supply_used=sum(1 for r in rows if r.get("same_day_supply_used")),
        same_day_used_without_availability_proof=dict(
            count=sum(1 for r in rows if r.get("same_day_supply_used") and r.get("faa_filter_ignored")),
            ids=[r["signal_id"] for r in rows
                 if r.get("same_day_supply_used") and r.get("faa_filter_ignored")][:24],
            note=("신호일 당일 수급 행의 first_available_at 이 NULL 이라 공표 시각 증거가 없다. "
                  "보수 가정(다음 거래일 09:00)으로는 그 행을 쓸 수 없는데 저장 f5 는 그 행을 포함해야만 재현된다. "
                  "→ 그 신호를 '신호일 종가 결정'으로 표기하면 안 되고, 다음 회차부터 같은 날 미증명 행은 쓰지 않는다.")),
        nominal_bar_not_decision=sum(1 for r in rows if r.get("nominal_bar_not_decision")),
        decision_not_causal=[r["signal_id"] for r in rows if r.get("decision_causal") is False][:20],
        availability_totals=dict(
            exact=sum((r.get("availability") or {}).get("exact", 0) for r in rows),
            assumed=sum((r.get("availability") or {}).get("assumed", 0) for r in rows)),
        not_reproducible=[r["signal_id"] for r in rows if r["verdict"] == "not_reproducible"][:20],
        by_signal_date={d: dict(c) for d, c in sorted(by_date.items())},
        day_2026_11_19=d19_summary,
        definitions=dict(
            availability_exact="supply.first_available_at 에 실제 관측(수집) 시각이 있다",
            availability_assumed="first_available_at 이 비어 '다음 거래일 09:00'으로 보수 해석했다",
            reconstructed="최근 3개 끝점(신호일 포함) 중 하나로 5일 창을 다시 계산해 저장 f5 와 0.02%p 이내 일치",
            same_day_supply_used="신호일 D 의 당일 수급 행이 그 창에 들어갔다(공표 시각 증거가 없으면 미증명)",
            nominal_bar_not_decision=("신호일 15:30 에는 없던 수급 행을 썼다 — 실제 의사결정은 그 행 공표 이후여야 "
                                      "하며, 이 신호를 '신호봉 시점 결정'으로 표기하면 안 된다"),
            decision_causal="실제 decision_at 이 창의 모든 행 faa 이후"),
    )
    OUT.write_text(json.dumps(dict(summary=summary, signals=rows), ensure_ascii=False, indent=1),
                   encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=1)[:4500])
    print("saved", OUT.name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
