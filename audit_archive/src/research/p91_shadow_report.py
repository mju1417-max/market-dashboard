#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P91_UP_DIPRESUME_R1 — 전진 Shadow 집계·게시기 (94차 #20171 1항).

읽기 전용(원천 `upbit_1m.db` 는 mode=ro)으로 아래를 만든다.

  · 신호 1건마다 **최초 수신(first_received_at) · 판단(decision_at) · 진입 가능(entry_possible_at) ·
    행동 가능 창(action_window_sec)** 을 한 표에 세운다.
  · 규칙 원장(사전 고정 규칙, '신호봉 다음 봉 시가' 체결)의 손익과 **별도로**,
    그 가격을 실제로 알 수 있게 된 시각 이후 첫 봉 시가로 진입했을 때의 손익(`achievable_arm`)을
    계산한다. 이 팔은 **분석용 대조**이며 규칙·엔진을 바꾸지 않는다(런너는 건드리지 않는다).
  · 91차 사전 고정 승격 기준(성숙 200건 · 일 블록 10개 · 비용 차감 95% CI 하한 > 0 · PF > 1.05 ·
    상위 3건 제외 평균 > 0)을 **그대로** 적용해 판정 문구를 정한다.
  · 기존 +5% 집계(전진검증 장부·일반 Shadow)와 **합산하지 않는다** — 이 문서는 P91 전용이다.
  · 과거 재생(`research/.p91/shadow_replay_20261124.json`)은 실측값만 인용하고 전진 표본과 섞지 않는다.

산출물: `research/p91_shadow_latest.json` (전체 신호 포함 · 비공개 저장소용)
        `monitor/latest.json` → `p91_shadow` (집계만 · 공개용, collab_ledger 가 읽는다)

사용:
  python3 research/p91_shadow_report.py --write
  python3 research/p91_shadow_report.py --json      # 표준출력
  python3 research/p91_shadow_report.py --write --out <경로>   # 예약 샌드박스용 사본

예약 실행(check 샌드박스)은 자기 state/ 밖이 읽기전용이다(2026-11-27 실측: research/ 쓰기 불가).
그래서 5분 게시 경로(📊-업비트-전진검증-채점/check.sh ⓪-1)는 `--out` 으로 **자기 state/ 사본**을
만들고, `collab_ledger._p91_public_section` 이 그 사본을 먼저 읽는다(96차 D1 — 호출자 0건으로
13:02 값이 4시간 게시됐다). research/ 원본은 AI 턴·04시 보고에서 `--write` 로 갱신한다.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sqlite3
import sys
from pathlib import Path

WS = Path("<WORKSPACE>")
RES = WS / "research"
SA = WS / "scheduled-actions"
KST = dt.timezone(dt.timedelta(hours=9))
P91_STATE = SA / "🔬-p91-up-상승지속-shadow" / "state"
P91_LEDGER = P91_STATE / "p91_up_shadow.json"
P91_TICKLOG = P91_STATE / "tick.log"
P91_META = SA / "🔬-p91-up-상승지속-shadow" / "meta.json"
P91_REPLAY = RES / ".p91" / "shadow_replay_20261124.json"
UP_DB = SA / "📈-업비트-모의투자-분석" / "state" / "upbit_1m.db"
OUT = RES / "p91_shadow_latest.json"
FEE = 0.0005
SLIP = 0.0005
FILL_WINDOW_SEC = 300          # 런너와 같은 '5분 안 다음 봉' 규약(대조 팔에도 같은 규약)
BOOT_N = 5000
BOOT_SEED = 20261127


def iso(ts):
    try:
        return dt.datetime.fromtimestamp(int(ts), KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")
    except Exception:
        return None


def _load(p, default=None):
    try:
        return json.loads(Path(p).read_text(encoding="utf-8"))
    except Exception:
        return default


def _utc_str(ts):
    return dt.datetime.fromtimestamp(int(ts), dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")


def _net(entry_px, exit_px):
    return ((float(exit_px) * (1 - FEE) * (1 - SLIP)) / (float(entry_px) * (1 + FEE) * (1 + SLIP)) - 1) * 100


def _pf(vals):
    pos = sum(v for v in vals if v > 0)
    neg = -sum(v for v in vals if v < 0)
    if neg == 0:
        return None
    return round(pos / neg, 3)


def _boot_ci(vals, n=BOOT_N, seed=BOOT_SEED):
    """비용 차감 건당 손익의 95% CI(백분위 부트스트랩, 고정 시드 — 재현 가능)."""
    if len(vals) < 2:
        return [None, None]
    import random
    rnd = random.Random(seed)
    k = len(vals)
    means = []
    for _ in range(n):
        means.append(sum(vals[rnd.randrange(k)] for _ in range(k)) / k)
    means.sort()
    return [round(means[int(0.025 * n)], 4), round(means[int(0.975 * n) - 1], 4)]


def _med(vals):
    if not vals:
        return None
    v = sorted(vals)
    n = len(v)
    return round(v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0, 1)


def _pct(vals, q):
    if not vals:
        return None
    v = sorted(vals)
    i = max(0, min(len(v) - 1, int(round(q * (len(v) - 1)))))
    return round(v[i], 1)


def _arm(vals):
    if not vals:
        return dict(n=0)
    wins = sum(1 for v in vals if v > 0)
    v2 = sorted(vals, reverse=True)
    excl3 = v2[3:] if len(v2) > 3 else []
    return dict(n=len(vals), wins=wins, win_rate_pct=round(100.0 * wins / len(vals), 2),
                mean_net_pct=round(sum(vals) / len(vals), 4), sum_net_pct=round(sum(vals), 3),
                pf=_pf(vals), ci95=_boot_ci(vals),
                excl_top3_mean_pct=(round(sum(excl3) / len(excl3), 4) if excl3 else None),
                excl_top3_n=len(excl3))


def _con(ro=True):
    return sqlite3.connect("file:%s?mode=%s" % (UP_DB, "ro" if ro else "rw"), uri=True, timeout=8)


def _bars_after(con, sym, from_ts, limit=1):
    return con.execute(
        "select ts_utc, open, high, low, close from candles_1m where market=? and ts_utc>=? "
        "order by ts_utc limit ?", (sym, _utc_str(from_ts), int(limit))).fetchall()


def _first_bar_at_or_after(con, sym, from_ts):
    r = _bars_after(con, sym, from_ts, 1)
    if not r:
        return None
    ts = int(dt.datetime.strptime(r[0][0][:19], "%Y-%m-%dT%H:%M:%S")
             .replace(tzinfo=dt.timezone.utc).timestamp())
    return dict(bar_ts=ts, open=float(r[0][1]))


def _exit_60m(con, sym, entry_ts):
    target = int(entry_ts) + 3600
    r = con.execute(
        "select ts_utc, close from candles_1m where market=? and ts_utc<=? and ts_utc>=? "
        "order by ts_utc desc limit 1", (sym, _utc_str(target), _utc_str(target - 600))).fetchone()
    if not r:
        return None
    return dict(exit_ts=target, exit_px=float(r[1]), last_bar=r[0])


def build(now_ts=None):
    led = _load(P91_LEDGER, {}) or {}
    meta = _load(P91_META, {}) or {}
    sigs = led.get("signals") or []
    con = _con(True)
    rows = []
    try:
        for s in sigs:
            sym = s.get("symbol")
            bar_ts = s.get("bar_ts")
            ep_at = s.get("entry_possible_at")
            rec = s.get("first_received_at")
            aw = s.get("action_window_sec")
            entry_ts = s.get("entry_ts")
            # ── 대조 팔: '실제로 알 수 있게 된 시각' 이후 첫 봉 시가로 진입
            ach = dict(state="unknown", entry_ts=None, entry_px=None, exit_ts=None, exit_px=None,
                       net_pct=None, delay_sec=None, expired=None)
            if ep_at:
                fb = _first_bar_at_or_after(con, sym, ep_at)
                if fb:
                    delay = fb["bar_ts"] - int(ep_at)
                    if delay > FILL_WINDOW_SEC:
                        ach.update(state="expired_window", delay_sec=delay,
                                   note="진입 가능 시각 이후 %d초에야 다음 봉 — 5분 규약 밖" % delay)
                    else:
                        ex = _exit_60m(con, sym, fb["bar_ts"])
                        ach.update(state="measured" if ex else "exit_pending", entry_ts=fb["bar_ts"],
                                   entry_px=fb["open"], delay_sec=delay)
                        if ex:
                            ach.update(exit_ts=ex["exit_ts"], exit_px=ex["exit_px"],
                                       net_pct=round(_net(fb["open"], ex["exit_px"]), 4))
                else:
                    ach.update(state="no_bar")
            rows.append(dict(
                symbol=sym, bar_ts=bar_ts, bar_kst=iso(bar_ts),
                day=s.get("day"), capture_class=s.get("capture_class"),
                first_received_at=rec, first_received_at_kst=iso(rec) if rec else None,
                staleness_sec=s.get("staleness_sec"),
                decision_at=s.get("decision_at"),
                decision_lag_after_receipt_sec=(int(s["decision_at"]) - int(rec))
                if (s.get("decision_at") and rec) else None,
                entry_possible_at=ep_at, entry_possible_at_kst=iso(ep_at) if ep_at else None,
                entry_possible_state=s.get("entry_possible_state"),
                action_window_sec=aw,
                action_window_note=("진입가 시각이 진입 가능 시각보다 %ds 앞섬 — 행동 불가" % (-aw)) if (aw is not None and aw < 0)
                else ("진입 가능 이후 %ds 에 체결 시각" % aw if aw is not None else "미측정"),
                status=s.get("status"), entry_ts=entry_ts, entry_ts_kst=iso(entry_ts) if entry_ts else None,
                entry_px=s.get("entry_px"), exit_ts=s.get("exit_ts"), exit_px=s.get("exit_px"),
                net_pct=s.get("net_pct"), realized_max_rise_pct=s.get("realized_max_rise_pct"),
                reference_max_rise_pct=s.get("reference_max_rise_pct"),
                rise_gap_pct=s.get("rise_gap_pct"),
                expected_rise_state=s.get("expected_rise_state"),
                fill_why=s.get("fill_why"), source=s.get("source"),
                tier=s.get("tier"),
                achievable_arm=ach))
    finally:
        con.close()

    closed = [r for r in rows if r.get("status") == "CLOSED" and r.get("net_pct") is not None]
    rule_vals = [float(r["net_pct"]) for r in closed]
    # 대조 팔은 **같은 표본**(원장에서 청산된 건)으로 센다 — 분모가 다르면 비교가 아니다.
    ach_vals = [float(r["achievable_arm"]["net_pct"]) for r in closed
                if r["achievable_arm"].get("net_pct") is not None]
    ach_extra = [r for r in rows if r.get("status") != "CLOSED"
                 and r["achievable_arm"].get("net_pct") is not None]
    aw = [int(r["action_window_sec"]) for r in rows if r.get("action_window_sec") is not None]
    stale = [int(r["staleness_sec"]) for r in rows if r.get("staleness_sec") is not None]
    dec_lag = [int(r["decision_lag_after_receipt_sec"]) for r in rows
               if r.get("decision_lag_after_receipt_sec") is not None]
    days = sorted({r["day"] for r in closed if r.get("day")})
    by_day = {}
    for r in closed:
        by_day.setdefault(r["day"], []).append(float(r["net_pct"]))

    vp = led.get("verify_plan") or {}
    rule_arm = _arm(rule_vals)
    ach_arm = _arm(ach_vals)
    crit = dict(
        min_labelled=int(vp.get("min_labelled") or 200),
        min_days=int(vp.get("min_days") or 10),
        ci_lower_gt=float(vp.get("ci_lower_gt") or 0.0),
        pf_gt=float(vp.get("pf_gt") or 1.05),
        excl_top3_gt=float(vp.get("excl_top3_gt") or 0.0),
    )

    def _judge(a):
        ci = a.get("ci95") or [None, None]
        checks = dict(
            matured=(a.get("n") or 0) >= crit["min_labelled"],
            days=len(days) >= crit["min_days"],
            ci_lower=(ci[0] is not None and ci[0] > crit["ci_lower_gt"]),
            pf=(a.get("pf") is not None and a["pf"] > crit["pf_gt"]),
            excl_top3=(a.get("excl_top3_mean_pct") is not None and a["excl_top3_mean_pct"] > crit["excl_top3_gt"]),
        )
        return dict(checks=checks, all_pass=all(checks.values()),
                    verdict=("관측상 유효(사전 기준 전부 충족)" if all(checks.values())
                             else "전진검증 중 · 비거래(사전 기준 미충족)"))
    rule_judge = _judge(rule_arm)
    ach_judge = _judge(ach_arm)

    replay = None
    rp = _load(P91_REPLAY)
    if isinstance(rp, dict):
        rr = rp.get("stats") or {}
        replay = dict(path=P91_REPLAY.name, note="과거 재생(11-24 08:19~11-25 10:19) — 전진 표본과 합산하지 않는다",
                      signals=rr.get("signals_total") or rp.get("signals_total"),
                      closed=rr.get("closed") or rp.get("closed"),
                      mean_net_pct=rr.get("mean_net_pct") or rp.get("mean_net_pct"),
                      excl_top1_pct=rr.get("excl_top1_pct"), excl_top3_pct=rr.get("excl_top3_pct"))

    tick_lines = []
    try:
        tick_lines = P91_TICKLOG.read_text(encoding="utf-8").splitlines()[-3:]
    except Exception:
        pass

    doc = dict(
        schema="p91_shadow_latest/1.0",
        rule_id=led.get("rule_id") or "P91_UP_DIPRESUME_R1",
        generated_at=iso(now_ts or int(dt.datetime.now(KST).timestamp())),
        source=dict(ledger=str(P91_LEDGER.relative_to(WS)), ledger_version=led.get("version"),
                    last_tick_at=led.get("last_tick_at"),
                    registered_at=(meta.get("registered_at") or led.get("registered_at")),
                    tick_log_tail=tick_lines, db=str(UP_DB.relative_to(WS))),
        separation=dict(
            include="prospective(등록 2026-11-27 08:03 이후 판단 시점 전진 신호)만",
            exclude=["과거 재생 research/.p91/shadow_replay_20261124.json"],
            not_summed_with=["전진검증 +5% 장부(forward_tracks)", "연구 Shadow(research_shadow_*)"],
            note=("이 문서는 P91 단일 규칙이다. 기존 +5% 집계·다른 Shadow 와 분모가 달라 합산 금지.")),
        counts=dict(signals_total=len(rows),
                    prospective=sum(1 for r in rows if r.get("capture_class") == "prospective"),
                    catch_up_window=sum(1 for r in rows if r.get("capture_class") == "catch_up_window"),
                    closed=len(closed), open=sum(1 for r in rows if r.get("status") == "OPEN"),
                    expired_no_fill=sum(1 for r in rows if r.get("status") == "EXPIRED_NO_FILL"),
                    receipt_known=sum(1 for r in rows if r.get("first_received_at")),
                    days_with_closed=len(days)),
        timing=dict(
            first_received_minus_bar_close_sec=dict(median=_med(stale), p10=_pct(stale, 0.10),
                                                    p90=_pct(stale, 0.90), n=len(stale)),
            decision_minus_receipt_sec=dict(median=_med(dec_lag), p10=_pct(dec_lag, 0.10),
                                            p90=_pct(dec_lag, 0.90), n=len(dec_lag)),
            action_window_sec=dict(median=_med(aw), p10=_pct(aw, 0.10), p90=_pct(aw, 0.90),
                                   min=(min(aw) if aw else None), max=(max(aw) if aw else None), n=len(aw)),
            entry_before_receipt=sum(1 for v in aw if v < 0),
            entry_after_receipt=sum(1 for v in aw if v >= 0),
            note=("음수 action_window = 원장의 체결가(신호봉 다음 봉 시가)가 그 봉을 실제로 받은 시각보다 "
                  "앞선다는 뜻이다. 즉 그 가격은 신호를 알기 전의 가격이라 집행할 수 없다.")),
        rule_arm=dict(**rule_arm, label="사전 고정 규칙('신호봉 다음 봉 시가' 진입·60분 종가 청산·왕복 0.1999%)",
                      judge=rule_judge),
        achievable_arm=dict(**ach_arm,
                            label=("대조(분석용): 진입 가능 시각 이후 첫 1분봉 시가 진입·60분 종가 청산·"
                                   "왕복 0.1999% — 규칙 변경 아님, 런너는 그대로"),
                            judge=ach_judge,
                            measured_signals=sum(1 for r in rows if r["achievable_arm"].get("state") == "measured"),
                            exit_pending=sum(1 for r in rows if r["achievable_arm"].get("state") == "exit_pending"),
                            same_sample_note=("원장 청산 건과 같은 표본으로 센다(미청산 건의 대조값은 "
                                              "`extra_measured_not_closed` 로 따로 적는다)"),
                            extra_measured_not_closed=[dict(symbol=r["symbol"], status=r["status"],
                                                            net_pct=r["achievable_arm"].get("net_pct"))
                                                       for r in ach_extra],
                            delay_sec=dict(median=_med([r["achievable_arm"]["delay_sec"] for r in rows
                                                        if r["achievable_arm"].get("delay_sec") is not None]))),
        by_day={d: dict(n=len(v), mean_net_pct=round(sum(v) / len(v), 4), wins=sum(1 for x in v if x > 0))
                for d, v in sorted(by_day.items())},
        criteria=dict(verify_plan=vp, rule_arm=rule_judge, achievable_arm=ach_judge,
                      matured_enough=bool(rule_judge["checks"]["matured"] and rule_judge["checks"]["days"])),
        replay_reference=replay,
        limits=[
            "전진 표본 15건·일 1블록 — 사전 기준(200건·10블록)에 한참 못 미친다. 손익 수치를 성과로 읽지 않는다.",
            "두 팔 모두 같은 15건의 판단이다. 대조 팔은 '수신 뒤 첫 봉'만 바꾼 것이고 청산·비용·예산은 동일하다.",
            "모의 체결이다 — 호가·잔량·주문 지연·부분 체결을 반영하지 않았다.",
            "UP 수신 영수증은 부분 보존이다. 영수증이 없는 신호는 진입 가능 시각을 추정하지 않는다(이번 표본은 15/15 있음).",
        ],
        boundary=dict(live_enabled=False, live_orders=0, external_messages=0,
                      promotion=False,
                      note="관측·집계·게시만 한다. 실전 승격·추천 발송·주문은 하지 않는다."),
        rows=rows,
    )
    return doc


def public_section(doc):
    """`monitor/latest.json` 용 — 집계만(신호별 종목·가격 없음)."""
    return dict(
        schema=doc["schema"], rule_id=doc["rule_id"], generated_at=doc["generated_at"],
        source_ledger=doc["source"]["ledger"],
        separation=doc["separation"]["note"],
        counts=doc["counts"], timing=doc["timing"],
        rule_arm={k: v for k, v in doc["rule_arm"].items() if k != "label"},
        achievable_arm={k: v for k, v in doc["achievable_arm"].items() if k != "label"},
        criteria=doc["criteria"], by_day=doc["by_day"],
        note=("P91 단일 규칙의 전진 Shadow 집계(비거래). 전진검증 +5% 장부·연구 Shadow 와 합산하지 않는다. "
              "신호별 종목·가격은 비공개 연구 저장소(research/p91_shadow_latest.json)에만 있다."),
    )


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--write", action="store_true", help="집계 JSON 갱신(기본 research/p91_shadow_latest.json)")
    ap.add_argument("--json", action="store_true", help="표준출력으로 전체 문서")
    ap.add_argument("--out", default=None,
                    help="쓸 경로(기본 research/p91_shadow_latest.json). 예약 check 는 research/ 쓰기가 "
                         "막히므로 자기 state/ 경로를 준다 — 같은 문서, 게시 경로가 그 사본을 읽는다")
    a = ap.parse_args(argv)
    doc = build()
    if a.write:
        out = Path(a.out) if a.out else OUT
        try:
            out.parent.mkdir(parents=True, exist_ok=True)
        except OSError:
            pass
        tmp = out.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(tmp, out)
        print("wrote", out, "signals", doc["counts"]["signals_total"], "closed", doc["counts"]["closed"],
              "rule_mean", doc["rule_arm"].get("mean_net_pct"), "ach_mean", doc["achievable_arm"].get("mean_net_pct"),
              "generated_at", doc["generated_at"])
    if a.json:
        print(json.dumps(doc, ensure_ascii=False, indent=1))
    if not a.write and not a.json:
        print(json.dumps(dict(counts=doc["counts"], rule_arm=doc["rule_arm"], achievable_arm=doc["achievable_arm"],
                              timing=doc["timing"], criteria=doc["criteria"]), ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
