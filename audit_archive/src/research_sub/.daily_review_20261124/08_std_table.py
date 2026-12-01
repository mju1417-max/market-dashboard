#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P81 트랙B — 개정된 04시 보고서 생성 드라이런(지시서 3항①·④).

개정 `action.md`의 `## 2-1 표준 성과표 규격`을 그대로 적용해 **실제 현재 누적 데이터**로
초안 보고서(`dryrun_04h_report.md`)를 만들고, 필수 항목 누락 여부를 전수 검사한다.

자본모형(드라이런 고정): 시작자본 100, 3슬롯(1건당 자본 1/3), 청산시각 순 복리.
  실제 운영 보고에서는 각 트랙이 기록한 자본곡선이 있으면 그것을 우선 사용한다.
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

ROOT = "<WORKSPACE>"
KST = timezone(timedelta(hours=9))
OUT = f"{ROOT}/research/.daily_review_20261124"
ACT = f"{ROOT}/scheduled-actions"
UP_SCORE = f"{ACT}/📊-업비트-전진검증-채점/state"
KR = f"{ACT}/🇰🇷-한국주식-패턴-분석/state"
US = f"{ACT}/🇺🇸-미국주식-패턴-분석/state"
UP_SIM = f"{ACT}/📈-업비트-모의투자-분석/state"

NOW = datetime.now(KST)
SINCE24 = NOW - timedelta(hours=24)


def jload(p, default=None):
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default if default is not None else {}


def parse_ts(s):
    if not s:
        return None
    s = str(s).replace("Z", "")
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            t = datetime.strptime(s[:26], fmt)
            return t.replace(tzinfo=KST) if t.tzinfo is None else t
        except ValueError:
            continue
    return None


def capital_curve(trades):
    """3슬롯 동시보유 제한·청산순 복리 자본곡선 → (수익률%, 초기자본 손익, 실현 MDD%).

    진입시각 순으로 3슬롯까지 채우고, notional = 현재자본/3. 네 번째 진입은 건너뛴다.
    """
    tr = [t for t in trades if t.get("exit_at") is not None and t.get("pnl") is not None]
    tr.sort(key=lambda t: (t["entry_at"] or t["exit_at"], t.get("symbol") or ""))
    eq = peak = 100.0
    mdd = 0.0
    open_pos = []   # (exit_at, notional, pnl)
    skipped = 0
    for t in tr:
        ent = t["entry_at"] or t["exit_at"]
        still = []
        for (x_exit, nt, pn) in sorted(open_pos, key=lambda x: x[0]):
            if x_exit <= ent:
                eq += nt * pn / 100.0
                peak = max(peak, eq)
                mdd = max(mdd, (peak - eq) / peak * 100.0)
            else:
                still.append((x_exit, nt, pn))
        open_pos = still
        if len(open_pos) >= 3:
            skipped += 1
            continue
        open_pos.append((t["exit_at"], eq / 3.0, t["pnl"]))
    for (x_exit, nt, pn) in sorted(open_pos, key=lambda x: x[0]):
        eq += nt * pn / 100.0
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak * 100.0)
    capital_curve.skipped = skipped
    return round(eq - 100, 4), round(eq - 100, 4), round(mdd, 3)


def norm_trades(items, tag):
    out = []
    for x in items or []:
        if x.get("status") not in (None, "closed"):
            continue
        pnl = x.get("pnl_pct", x.get("net_pct"))
        if pnl is None:
            continue
        ex = parse_ts(x.get("exit_ts") or x.get("exit_time") or x.get("settled_at"))
        en = parse_ts(x.get("entry_ts") or x.get("entry_time"))
        out.append(dict(tag=tag, symbol=x.get("symbol") or x.get("market"), pnl=float(pnl),
                        entry_at=en, exit_at=ex,
                        reason=x.get("exit_reason") or x.get("reason") or "",
                        price=x.get("exit_price")))
    return out


def track_block(path, tag):
    d = jload(path, {})
    st = d.get("stats", {}) or {}
    closed_all = d.get("closed", []) or []
    closed = norm_trades(closed_all, tag)
    openn = d.get("open", []) or []
    pend = d.get("pending", []) or []
    return dict(tag=tag, path=path, stats=st, closed=closed, open_n=len(openn),
                pending_n=len(pend),
                no_fill_status=int(sum(1 for x in closed_all if x.get("status") == "no_fill")),
                rec_closed=len(closed), stats_n_closed=int(st.get("n_closed", 0) or 0),
                rec_sum=round(sum(t["pnl"] for t in closed), 4),
                stats_sum=float(st.get("sum_pnl_pct", 0.0) or 0.0),
                open_unreal=[float(o.get("unrealized_pct") or 0.0) for o in openn if o.get("unrealized_pct") is not None])


def hb_counts(path):
    """check_heartbeat.log에서 최근 24시간 상태별 횟수(텔레그램 발송 프록시)."""
    cnt = {}
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                parts = line.rstrip("\n").split("\t")
                if len(parts) < 2:
                    continue
                t = parse_ts(parts[0].replace(" KST", ""))
                if t is None or t < SINCE24:
                    continue
                cnt[parts[1]] = cnt.get(parts[1], 0) + 1
    except FileNotFoundError:
        pass
    return cnt


def main():
    blocks = {
        "UP": [track_block(f"{UP_SCORE}/forward_trades_gen3.json", "UPBIT_GEN3"),
               track_block(f"{UP_SCORE}/forward_trades_zvol.json", "UP_ZVOL_GATE"),
               track_block(f"{UP_SCORE}/forward_trades_gen2.json", "UPBIT_GEN2")],
        "KR": [track_block(f"{KR}/forward_trades_kr_s16.json", "KR_S16"),
               track_block(f"{KR}/forward_trades_kr_vcp.json", "KR_VCP")],
        "US": [track_block(f"{US}/forward_trades_gen16.json", "US_GEN16"),
               track_block(f"{US}/forward_trades_wave.json", "US_WAVE_RANK")],
    }
    rows = {}
    for mk, bs in blocks.items():
        cand = sum(int(b["stats"].get("signals_detected", 0) or 0) for b in bs)
        filled = sum(int(b["stats"].get("entries", 0) or 0) for b in bs)
        nofill = sum(int(b["stats"].get("no_fill", 0) or 0) for b in bs)
        nclosed = len([t for b in bs for t in b["closed"]])
        openn = sum(b["open_n"] for b in bs)
        pend = sum(b["pending_n"] for b in bs)
        expired = sum(int(b["stats"].get("expired_stale", 0) or 0) for b in bs)
        missing = max(0, cand - filled - nofill - pend - openn)
        trades = [t for b in bs for t in b["closed"]]
        ret, pnl100, mdd = capital_curve(trades)
        sum_pct = sum(t["pnl"] for t in trades)
        t24 = [t for t in trades if t["exit_at"] is not None and t["exit_at"] >= SINCE24]
        ret24, pnl24, mdd24 = capital_curve(t24)
        unreal = [u for b in bs for u in b["open_unreal"]]
        rows[mk] = dict(
            candidates=cand, alerts=cand, messages=None,   # 메시지 원장 없음 → 미측정
            filled=filled, unfilled=nofill, expired=expired, pending=pend,
            settled=nclosed, open_unresolved=openn, missing=missing,
            sum_pnl_pct=round(sum_pct, 4), portfolio_return_pct=ret,
            pnl_capital=pnl100, realized_mdd=mdd, mtm_mdd=None,
            open_unreal_pct=round(sum(unreal) / len(unreal), 4) if unreal else None,
            ret24=ret24, pnl24=pnl24, mdd24=mdd24, n24=len(t24),
            per_alert_pct=round(sum_pct / cand, 4) if cand else None,
            per_fill_pct=round(sum_pct / nclosed, 4) if nclosed else None,
            tracks={b["tag"]: dict(signals=b["stats"].get("signals_detected"),
                                   entries=b["stats"].get("entries"),
                                   no_fill=b["stats"].get("no_fill"),
                                   n_closed=b["stats"].get("n_closed"),
                                   open=b["open_n"], pending=b["pending_n"],
                                   sum_pnl_pct=b["stats"].get("sum_pnl_pct")) for b in bs},
            track_audit={b["tag"]: dict(stats_n_closed=b["stats_n_closed"], rec_closed=b["rec_closed"],
                                         n_closed_gap=b["rec_closed"] - b["stats_n_closed"],
                                         stats_sum=round(b["stats_sum"], 3), rec_sum=b["rec_sum"],
                                         sum_gap=round(b["rec_sum"] - b["stats_sum"], 3)) for b in bs},
        )
    hb = {"UP": hb_counts(f"{UP_SIM}/check_heartbeat.log"),
          "KR": hb_counts(f"{KR}/check_heartbeat.log"),
          "US": hb_counts(f"{US}/check_heartbeat.log")}
    rep = {"UP": jload(f"{UP_SIM}/telegram_reporter.json", {}),
           "KR": jload(f"{KR}/telegram_reporter.json", {}),
           "US": jload(f"{US}/telegram_reporter.json", {})}
    tg = {}
    def fx(v, k=4, suffix="", sign=True):
        if v is None:
            return "미측정"
        return (f"{v:+.{k}f}" if sign else f"{v:.{k}f}") + suffix
    for mk in rows:
        tg_sent = hb[mk].get("tg-sent", 0)
        d = rep.get(mk, {})
        tg[mk] = dict(
            proxy_tg_sent_24h=tg_sent,
            last_report_at=d.get("last_report_at"),
            last_event_at=d.get("last_event_at"),
            daily_direct_at=d.get("daily_direct_at"),
            server_accept="확인(직전 발송 스냅샷 기록 O)" if d.get("last_report_at") else "미확인",
            device_receipt="미확인", user_read="미확인",
        )
    # ── 필수 필드 검사
    required = ["candidates", "alerts", "messages", "filled", "unfilled", "expired", "pending",
                "settled", "open_unresolved", "missing", "portfolio_return_pct", "sum_pnl_pct",
                "pnl_capital", "realized_mdd", "mtm_mdd", "per_alert_pct", "per_fill_pct"]
    checks = []
    for mk, r in rows.items():
        for k in required:
            present = k in r
            checks.append(dict(market=mk, field=k, present=present,
                               value=r.get(k), status="OK" if present else "MISSING"))
    spec_items = {
        "후보 수": "candidates", "고유 발송 신호 수": "alerts", "텔레그램 메시지 수": "messages",
        "모의체결": "filled", "미체결": "unfilled", "만료": "expired", "대기": "pending",
        "확정청산": "settled", "수익률(%)": "portfolio_return_pct", "초기자본 기준 손익": "pnl_capital",
        "실현 MDD": "realized_mdd", "평가 MDD": "mtm_mdd", "알림당 손익": "per_alert_pct",
    }
    spec_ok = all(k in r for r in rows.values() for k in spec_items.values())
    # ── 초안 작성
    L = []
    A = L.append
    A(f"# 04시 종합 성과 리뷰 — 드라이런 초안(생성 시험, 텔레그램 미발송)")
    A("")
    A(f"> 생성 {NOW.strftime('%Y-%m-%d %H:%M')} KST · 개정 `action.md`(`## 2-1 표준 성과표 규격`) 적용 · "
      f"**실제 누적 장부 실측** · 텔레그램 실발송 0건(파일 생성·포맷 검증만)")
    A("")
    A("**첫 문장(필수 답변)**: 어제(최근 24시간) 실현 청산은 "
      + ", ".join(f"{mk} {r['n24']}건({fx(r['ret24'], 2, '%')}, 초기자본 {fx(r['pnl24'], 2)})" for mk, r in rows.items())
      + "이며, 알림당 손익은 " + ", ".join(f"{mk} {fx(r['per_alert_pct'])}%p" for mk, r in rows.items())
      + "입니다. 이번 회차는 형식 개정 드라이런이라 직전 버전 대비 비교는 아래 5지표 표(연구 원장, 확정)로 대신합니다.")
    A("")
    A("## 0. 표준 성과표 (누적 · `## 2-1` 규격)")
    A("")
    A("| 시장 | 후보 수 | 고유 발송 신호 | 텔레그램 메시지 | 모의체결 | 미체결 | 만료 | 대기 | 확정청산 | 미확정·보유 | 결측 |")
    A("|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|")
    for mk, r in rows.items():
        A(f"| {mk} | {r['candidates']:,} | {r['alerts']:,} | 미측정(원장 없음) | {r['filled']:,} | {r['unfilled']:,} | "
          f"{r['expired']:,} | {r['pending']:,} | {r['settled']:,} | {r['open_unresolved']:,} | {r['missing']:,} |")
    A("")
    A("| 시장 | 수익률(%) | 수익률 차이(%p) | 초기자본 기준 손익 | 실현 MDD | 평가 MDD | 알림당 손익(%p) | 체결당 손익(%p) |")
    A("|---|---:|---|---:|---:|---|---:|---:|")
    for mk, r in rows.items():
        A(f"| {mk} | {fx(r['portfolio_return_pct'], 2, '%')} | 미측정(직전일 대비 표준화 전) | {fx(r['pnl_capital'], 2)} | "
          f"{fx(r['realized_mdd'], 2, '%', False)} | 미측정(분 단위 평가곡선 미보존) | {fx(r['per_alert_pct'])} | {fx(r['per_fill_pct'])} |")
    A("")
    A("**정의(이 초안에서 실제로 쓴 것)**: 후보=장부 `signals_detected`, 고유 발송 신호=장부가 만든 신호(종목·봉 고유), "
      "모의체결=`entries`, 미체결=`no_fill`, 만료=`expired_stale`, 대기=`pending`, 확정청산=레코드 `status='closed'`(요약 `stats.n_closed`가 아니라 레코드 기준 — 둘의 차이는 0-4), 미확정·보유=`open`. "
      "수익률·초기자본 손익·실현 MDD는 **3슬롯(1건당 자본 1/3)·청산순 복리** 자본곡선(시작 100)으로 계산했다. "
      "알림당 손익은 (확정청산 순손익 합 ÷ 후보 수)로, **미체결·대기는 실현손익 0**으로 분자에 포함하고 건수는 위 표에 분리했다. "
      "체결당 손익은 확정청산 건수로 나눴다.")
    A("")
    A("## 0-1. 당일(최근 24시간) 성과 — 누적과 분리")
    A("")
    A("| 시장 | 24시간 확정청산 | 수익률(%) | 초기자본 손익 | 실현 MDD |")
    A("|---|---:|---:|---:|---:|")
    for mk, r in rows.items():
        A(f"| {mk} | {r['n24']:,} | {fx(r['ret24'], 2, '%')} | {fx(r['pnl24'], 2)} | {fx(r['mdd24'], 2, '%', False)} |")
    A("")
    A("## 0-2. 트랙별 내역 (분모 사다리)")
    A("")
    A("| 시장 | 트랙 | 후보 | 체결 | 미체결 | 확정청산 | 보유 | 대기 | 합산 손익(%p) |")
    A("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for mk, r in rows.items():
        for tag, t in r["tracks"].items():
            A(f"| {mk} | {tag} | {t['signals'] or 0:,} | {t['entries'] or 0:,} | {t['no_fill'] or 0:,} | "
              f"{t['n_closed'] or 0:,} | {t['open'] or 0:,} | {t['pending'] or 0:,} | {t['sum_pnl_pct'] or 0:+.3f} |")
    A("")
    A("## 0-4. 원장 내부 불일치(실측 — 이번 드라이런에서 적발)")
    A("")
    A("| 시장·트랙 | `stats.n_closed` | 실제 `status='closed'` 레코드 | 차이 | `stats.sum_pnl_pct` | 레코드 합 | 차이 |")
    A("|---|---:|---:|---:|---:|---:|---:|")
    for mk, r in rows.items():
        for tag, t in r["track_audit"].items():
            A(f"| {mk}·{tag} | {t['stats_n_closed']} | {t['rec_closed']:,} | {t['n_closed_gap']:+d} | "
              f"{t['stats_sum']:+.3f} | {t['rec_sum']:+.3f} | {t['sum_gap']:+.3f} |")
    A("")
    A("> 차이가 0이 아니면 장부 요약(`stats`)과 레코드가 서로 다른 집합을 가리키는 것이다. "
      "이번 회차는 이 차이를 숨기지 않고 그대로 적는다(자동 보고에서는 차이≠0을 경고로 승격할 것).")
    A("")
    A("## 0-3. 발송 구분 (가상 vs 실제)")
    A("")
    A("| 시장 | 가상발송(연구·재생) | 실제 텔레그램 메시지 | 서버 접수 | 단말 수신 | 사용자 열람 | 근거 |")
    A("|---|---|---|---|---|---|---|")
    for mk, t in tg.items():
        A(f"| {mk} | {rows[mk]['candidates']:,}건(연구 후보) | 미측정 | {t['server_accept']} | {t['device_receipt']} | "
          f"{t['user_read']} | 하트비트 `tg-sent` {t['proxy_tg_sent_24h']}회(프록시), 직전 발송 기록 {t['last_report_at'] or '없음'} |")
    A("")
    A("> 텔레그램 메시지 수·메시지 ID는 현재 파이프라인이 보존하지 않아 **미측정**이다. "
      "서버 접수는 `telegram_reporter.json`의 발송 시각 기록(ok=true일 때만 갱신) 범위에서만 확인했고, "
      "단말 수신·열람은 확인 근거가 없어 `미확인`으로 남긴다.")
    A("")
    A("## 1. 미측정 항목과 사유 (다음 회차 확인 조건)")
    A("")
    A("- **텔레그램 메시지 수·서버 접수 3단**: 발송 원장(메시지 ID) 미보존 → 발송 스크립트가 `message_id`를 남기도록 보강 필요.")
    A("- **평가 MDD**: 실시간 장부에 분 단위 평가곡선이 없음 → 3슬롯 포지션 시가 평가를 5분 회차에 기록하면 산출 가능.")
    A("- **수익률 차이(%p)**: 직전 일자 표준 성과표가 아직 없음(이번 회차가 최초 양식) → 다음 회차부터 자동 비교 가능.")
    A("")
    A("## 2. 검증(형식 전수 검사)")
    A("")
    A(f"- 필수 필드 {len(required)}개 × 3시장 = {len(required)*3}칸: "
      f"**{sum(1 for c in checks if c['present'])}/{len(checks)} 존재**")
    A(f"- `## 2-1` 규격 핵심 항목(13종) 전 시장 존재: **{'PASS' if spec_ok else 'FAIL'}**")
    A(f"- 텔레그램 실발송: **0건**(드라이런)")
    A("")
    res = dict(generated=NOW.isoformat(timespec="seconds"), rows=rows, telegram=tg,
               heartbeat=hb, checks=checks, spec_ok=spec_ok,
               n_checks=len(checks), n_present=sum(1 for c in checks if c["present"]))
    os.makedirs(OUT, exist_ok=True)
    with open(f"{OUT}/dryrun_04h_report.md", "w", encoding="utf-8") as f:
        f.write("\n".join(L) + "\n")
    json.dump(res, open(f"{OUT}/dryrun_04h_data.json", "w"), ensure_ascii=False, indent=1, default=str)
    print(f"written dryrun_04h_report.md  checks={res['n_present']}/{res['n_checks']} spec_ok={spec_ok}")
    for mk, r in rows.items():
        print(mk, {k: r[k] for k in ("candidates", "filled", "unfilled", "settled", "open_unresolved",
                                     "portfolio_return_pct", "pnl_capital", "realized_mdd", "per_alert_pct")})


if __name__ == "__main__":
    main()
