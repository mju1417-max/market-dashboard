#!/usr/bin/env python3
"""daily_rerun.py — 일일 결산용 재탐색 러너 (폭등공식 + 5대기법)

일일 결산(daily_due / postclose_due)이 열린 시장 하나에 대해
  1) research/surge_miner.py --{upbit|kr|us}  : 실제 급등 직전 반복 공식 재역추적
  2) research/strategy_lab.py --market {UP|KR|US} --chunk 1 : 5대 기법 OOS 재채점
을 실행하고, 직전 실행 결과와 비교한 요약을 research/.daily/{mkt}_latest.md 에 남긴다.

원칙
 · 시장 1분봉 DB는 읽기 전용(mode=ro)으로만 연다. check.sh 상태·장부는 건드리지 않는다.
 · 무거운 엔진이라 check.sh(5분·60초)에는 절대 넣지 않는다. 이 러너는 AI 보고 실행에서만 돈다.
 · 이 컨테이너 한도: 프로세스당 CPU 300초(ulimit -t), 파일 1개 512MB(ulimit -f). 시장별로
   순차 실행하고, 실패해도 나머지를 계속해 무엇이 왜 실패했는지 요약에 남긴다.

사용
    python3 research/daily_rerun.py --market up      # up / kr / us
    python3 research/daily_rerun.py --market kr --no-surge   # 랩만
    python3 research/daily_rerun.py --market us --skip-run   # 실행 없이 현재 산출물로 요약만

산출
    research/.daily/{mkt}_latest.md     ← 보고용 요약(이 파일만 읽으면 된다)
    research/.daily/{mkt}_prev_*.json   ← 직전 실행 스냅샷(비교 기준)
    research/.daily/{mkt}_{surge|lab}_{YYYY-MM-DD}.log
    research/.daily/history.jsonl       ← 일자별 한 줄 기록
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    KST = ZoneInfo("Asia/Seoul")
except Exception:                                    # pragma: no cover
    KST = None

ROOT = Path(__file__).resolve().parent.parent
RES = ROOT / "research"
# 예약 check 샌드박스는 자기 state/ 밖이 읽기전용 → 산출물·조회 경로를 env 로 돌릴 수 있게 한다.
OUT = Path(os.environ.get("DAILY_OUT") or (RES / ".daily"))
LAB_DIR = Path(os.environ.get("LAB_OUT_DIR") or RES)
SA = ROOT / "scheduled-actions"
EVOLVED = RES / "evolved_rules.json"

# 가동 중인 전진검증 트랙과 그 '백테스트 기대값'(고정값: 리포트에 적힌 그대로)
#   frozen = dict(n, win, ev)  · ev는 왕복비용 차감 후 순손익 %(30/60/120분 보유 기준)
#   lab_rule = strategy_lab 규칙 이름 접두사(같은 계열을 새 데이터로 다시 채점해 비교)
#   surge = True → surge_miner 가 고른 규칙을 그대로 비교 대상으로 쓴다
MARKETS = {
    "up": dict(label="업비트", surge="upbit", lab="UP", bt="upbit",
               ledgers=[
                   dict(track="UPBIT_S1", file="📊-업비트-전진검증-채점/state/forward_trades.json",
                        frozen=None, policy="f30", lab_rule=None,
                        note="초기 S1 트랙 — 기대값 비교 대상 아님(대조군)"),
                   dict(track="UPBIT_GEN2", file="📊-업비트-전진검증-채점/state/forward_trades_gen2.json",
                        frozen=dict(n=1025, win=57.0, ev=0.46), policy="f120",
                        lab_rule="급락 −2%(ret60)+저거래대금 소형",
                        note="낙폭 되돌림 매수(60분 −2%↓·거래대금 1천만~1억 → 120분)"),
                   dict(track="UPBIT_GEN3", file="📊-업비트-전진검증-채점/state/forward_trades_gen3.json",
                        frozen=dict(n=1251, win=54.9, ev=0.297), policy="f120",
                        lab_rule="장중 저점 매수(intraday_pos≤0.15",
                        note="UP_MR120(당일 저가권 15% 이내 & 60분 −1.5% → 120분)"),
               ]),
    "kr": dict(label="한국주식", surge="kr", lab="KR", bt="kr",
               ledgers=[
                   dict(track="KR_S3", file="🇰🇷-한국주식-패턴-분석/state/forward_trades.json",
                        frozen=None, policy="f30",
                        lab_rule="눌림 후 재돌파(60분 신고가 −1~0%",
                        bt=dict(key="S3_pullback_rebreak", hit5=15.4, base5=3.0),
                        note="S3 눌림 재돌파 — 백테스트상 기대값이 음수인 대조군"),
               ]),
    "us": dict(label="미국주식", surge="us", lab="US", bt="us",
               ledgers=[
                   dict(track="US_S3", file="🇺🇸-미국주식-패턴-분석/state/forward_trades.json",
                        frozen=None, policy="f30",
                        lab_rule="눌림 후 재돌파(60분 신고가 −1~0%",
                        bt=dict(key="S3_pullback_rebreak", hit5=26.9, base5=2.4),
                        note="S3 눌림 재돌파 — 대조군(+5% 도달률만 양호, 기대값 음수)"),
                   dict(track="US_GEN16", file="🇺🇸-미국주식-패턴-분석/state/forward_trades_gen16.json",
                        frozen=dict(n=60, win=63.3, ev=0.595), policy="tp5_sl3_60",
                        lab_rule=None, surge=True,
                        note="gen16 1단#1(ATR·거래대금 증가·시장 60분 중앙 −0.38%↓ → +5/−3/60분)"),
               ]),
}


# ── 작은 도구 ───────────────────────────────────────────────────────────────
def _load(path: Path, default=None):
    try:
        return json.loads(Path(path).read_text())
    except Exception:
        return default


def _rule_stats(v, pk):
    """전략랩 규칙의 IS/OOS 요약(비교용 최소 필드)."""
    r = (v or {}).get("res", {}).get(pk)
    if not r or not isinstance(r, dict):
        return None
    s, o = r.get("is_") or {}, r.get("oos") or {}
    return dict(
        is_n=s.get("n"), is_ev=s.get("ev"), is_alpha=s.get("alpha"),
        is_nb=s.get("n_buckets"), is_tb=s.get("t_bucket"),
        oos_n=o.get("n"), oos_ev=o.get("ev"), oos_win=(None if o.get("win") is None else round(o["win"] * 100, 1)),
        oos_alpha=o.get("alpha"), oos_nb=o.get("n_buckets"), oos_tb=o.get("t_bucket"),
        oos_days=o.get("by_day_n"), oos_day_alpha=o.get("day_alpha"),
    )


def _passes(st):
    """strategy_lab.passes() 와 같은 사전 고정 기준(요약용 재구현)."""
    if not st or st.get("is_n") is None or st.get("oos_n") is None:
        return False, "표본없음"
    why = []
    if st["is_n"] < 100:
        why.append("IS n<100")
    if (st.get("is_nb") or 0) < 15:
        why.append("IS 버킷<15")
    if (st.get("is_ev") or -9) <= 0:
        why.append("IS ev≤0")
    if (st.get("is_alpha") if st.get("is_alpha") is not None else -9) <= 0:
        why.append("IS α≤0")
    if (st.get("is_tb") or 0) < 1.5:
        why.append("IS tB<1.5")
    if st["oos_n"] < 50:
        why.append("OOS n<50")
    if (st.get("oos_nb") or 0) < 8:
        why.append("OOS 버킷<8")
    if (st.get("oos_ev") or -9) <= 0:
        why.append("OOS ev≤0")
    if (st.get("oos_alpha") if st.get("oos_alpha") is not None else -9) <= 0:
        why.append("OOS α≤0")
    if (st.get("oos_tb") or 0) < 1.0:
        why.append("OOS tB<1.0")
    da, dn = st.get("oos_day_alpha") or {}, st.get("oos_days") or {}
    valid = [d for d in da if (dn or {}).get(d, 0) >= 20]
    if valid:
        good = sum(1 for d in valid if da[d] > 0)
        if good < len(valid):
            why.append(f"OOS 일별 α 양수 {good}/{len(valid)}")
    return (len(why) == 0), ",".join(why)


def snap_surge(code):
    d = _load(EVOLVED, {}) or {}
    m = (d.get("markets") or {}).get(code)
    if not m:
        return None
    v2 = m.get("v2") or {}
    sel = v2.get("best_by_trainB") or {}
    t = (sel.get("test") or {})
    rules = []
    for r in (m.get("rules") or [])[:4]:
        tt = r.get("test") or {}
        rules.append(dict(name=None, conditions=r.get("conditions"),
                          n=tt.get("n"), win=(None if tt.get("win") is None else round(tt["win"] * 100, 1)),
                          ev=tt.get("ev")))
    return dict(generated_at=d.get("generated_at"), generation=d.get("generation"),
                data=m.get("data"), events=m.get("events"),
                selected=dict(name=sel.get("name"), exit=sel.get("exit"),
                              conditions=sel.get("conditions"),
                              n=t.get("n"),
                              win=(None if t.get("win") is None else round(t["win"] * 100, 1)),
                              ev=t.get("ev"), t=t.get("t")),
                robust=(v2.get("best_by_trainB_robust") or {}).get("name"),
                best_by_test=(v2.get("best_by_test") or {}).get("name"),
                rules=rules)


def snap_lab(mkt):
    d = _load(LAB_DIR / f"strategy_lab_{mkt}.json")
    if not d:
        return None
    rules = {}
    for r in d.get("rules") or []:
        name = r.get("name")
        for pk in (r.get("res") or {}).keys():
            st = _rule_stats(r, pk)
            if not st:
                continue
            ok, why = _passes(st)
            st["pass"] = ok
            st["why"] = why
            rules[f"{name}||{pk}"] = st
    base = {}
    for pk, b in (d.get("baseline") or {}).items():
        base[pk] = dict(is_ev=(b.get("is_") or {}).get("ev"), oos_ev=(b.get("oos") or {}).get("ev"),
                        is_n=(b.get("is_") or {}).get("n"), oos_n=(b.get("oos") or {}).get("n"))
    return dict(market=d.get("market"), meta=d.get("meta"), n_candidates=d.get("n_candidates"),
                is_days=d.get("is_days"), oos_days=d.get("oos_days"),
                baseline=base, rules=rules)


def snap_backtest(path):
    """backtest_strategies.py 결과(JSON) → 기준선·전략별 핵심 수치."""
    d = _load(path)
    if not d:
        return None
    m = next(iter(d.values()), {}) or {}
    b = m.get("baseline") or {}
    out = dict(symbols=m.get("symbols"),
               baseline=dict(n=b.get("n"), hit5=b.get("hit_5pct"), hit3=b.get("hit_3pct"),
                             mae=b.get("med_mae")), strategies={})
    for k, v in (m.get("strategies") or {}).items():
        if isinstance(v, dict):
            out["strategies"][k] = dict(n=v.get("n"), hit5=v.get("hit_5pct"),
                                        hit3=v.get("hit_3pct"), mae=v.get("med_mae"))
    return out


def snap_forward(path):
    d = _load(path)
    if not d:
        return None
    s = d.get("stats") or {}
    n_c = s.get("n_closed") or 0
    return dict(track=d.get("track"), n_closed=n_c, wins=s.get("wins"), losses=s.get("losses"),
                win_pct=(round(100.0 * s.get("wins", 0) / n_c, 1) if n_c else None),
                avg_pct=(round(s.get("sum_pnl_pct", 0) / n_c, 3) if n_c else None),
                sum_pct=s.get("sum_pnl_pct"), entries=s.get("entries"), no_fill=s.get("no_fill"),
                signals=s.get("signals_detected"), last_run_at=d.get("last_run_at"))


def run(cmd, log_path, timeout, cwd=None):
    t0 = time.time()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.setdefault("PYTHONUNBUFFERED", "1")
    with open(log_path, "wb") as f:
        try:
            p = subprocess.run(cmd, cwd=str(cwd or RES), stdout=f, stderr=subprocess.STDOUT,
                               timeout=timeout, env=env)
            rc = p.returncode
        except subprocess.TimeoutExpired:
            rc = -9
        except Exception as e:                        # pragma: no cover
            f.write(f"\n[runner] 실행 예외: {e}\n".encode())
            rc = -1
    return rc, round(time.time() - t0, 1)


def _f(x, p=2, sign=True, unit=""):
    if x is None:
        return "—"
    return (f"{x:+.{p}f}" if sign else f"{x:.{p}f}") + unit


def _delta(cur, prev, p=2):
    if cur is None or prev is None:
        return "—"
    return f"{cur - prev:+.{p}f}"


def build_summary(mk, code, run_info, prev_s, cur_s, prev_l, cur_l, fwd, prev_b=None, cur_b=None):
    L = []
    now = datetime.now(KST) if KST else datetime.now()
    label = MARKETS[mk]["label"]
    L.append(f"# {label} 일일 재탐색 — {now:%Y-%m-%d %H:%M} KST")
    L.append("")
    # ── 데이터·실행 상태 ──
    if cur_s and cur_s.get("data"):
        d, pd = cur_s["data"], (prev_s or {}).get("data") or {}
        L.append(f"- 데이터: 봉 {d.get('bars', 0):,} · 종목 {d.get('symbols', 0):,} · 후보봉 "
                 f"{d.get('candidates', 0):,} · 학습/검증 표본 {d.get('kept_rows', 0):,} "
                 f"(직전 {pd.get('bars', 0):,}봉 → {(d.get('bars', 0) - pd.get('bars', 0)):+,}봉)")
        e, pe = cur_s.get("events") or {}, (prev_s or {}).get("events") or {}
        L.append(f"- 급등 표본(중복제거): Train +5% {e.get('train_5')} / Test +5% {e.get('test_5')} "
                 f"(직전 Train {pe.get('train_5')} / Test {pe.get('test_5')})")
    if cur_l and cur_l.get("meta"):
        m = cur_l["meta"]
        L.append(f"- 5대기법 랩: 후보 {cur_l.get('n_candidates', 0):,} · 세션 {m.get('nd')}개 "
                 f"({(m.get('days') or [None])[0]}~{(m.get('days') or [None])[-1]}) · "
                 f"IS {len(cur_l.get('is_days') or [])}일 / OOS {len(cur_l.get('oos_days') or [])}일")
    _rc = lambda v: "-" if v is None else v
    L.append(f"- 실행: surge_miner rc={_rc(run_info['surge_rc'])} ({run_info['surge_s']}s) · "
             f"strategy_lab rc={_rc(run_info['lab_rc'])} ({run_info['lab_s']}s) · "
             f"backtest_strategies rc={_rc(run_info.get('bt_rc'))} ({run_info.get('bt_s')}s)")
    L.append("")
    # ── ① 새 공식/규칙 ──
    L.append("## ① 새 데이터에서 더 강한 반복 공식·규칙")
    cs = (cur_s or {}).get("selected") or {}
    ps = (prev_s or {}).get("selected") or {}
    if cs:
        same = (cs.get("name") == ps.get("name") and cs.get("exit") == ps.get("exit")
                and cs.get("conditions") == ps.get("conditions"))
        # 같은 규칙 골격(피처·부등호 동일)에서 임계값만 다시 적합된 경우를 구분
        def _skel(conds):
            return [(c.get("feature"), c.get("op")) for c in (conds or [])]

        skel_same = (cs.get("name") == ps.get("name") and cs.get("exit") == ps.get("exit")
                     and _skel(cs.get("conditions")) == _skel(ps.get("conditions"))
                     and bool(cs.get("conditions")))
        L.append(f"- 폭등공식 선택: **{cs.get('name')} / {cs.get('exit')}** → Test n={cs.get('n')} "
                 f"승{_f(cs.get('win'), 1, False, '%')} ev{_f(cs.get('ev'))}% t={cs.get('t')}")
        small = (cs.get("n") or 0) < 30
        L.append(f"  - 직전 선택: {ps.get('name')} / {ps.get('exit')} (n={ps.get('n')}, ev{_f(ps.get('ev'))}%) "
                 f"→ {'같은 규칙 유지(조건 동일)' if same else ('같은 규칙·임계값만 재적합' if skel_same else '규칙(골격) 변경')}"
                 f", Δev {_delta(cs.get('ev'), ps.get('ev'))}")
        if cs.get("conditions"):
            cond = " & ".join(f"{c.get('feature')}{c.get('op')}{c.get('thr')}" for c in cs["conditions"])
            L.append(f"  - 조건: {cond}")
        if small:
            L.append(f"  - 판정: Test 표본 {cs.get('n')}건뿐 — 공식 채택 금지(우연 가능). 표본이 쌓일 때까지 관찰만")
        elif cs.get("ev") is not None and cs["ev"] > 0 and (ps.get("ev") is None or cs["ev"] > ps["ev"] + 0.05):
            L.append("  - 판정: 새 데이터에서 더 강한 공식(직전보다 ev 개선, 표본 충분)")
        elif cs.get("ev") is not None and cs["ev"] <= 0:
            L.append("  - 판정: 이번 표본에서는 OOS 플러스 규칙 없음(과적합 경계)")
    elif run_info["surge_rc"] not in (0, None):
        L.append(f"- 폭등공식: 이번 실행 실패(rc={run_info['surge_rc']}, 로그 확인) — 직전 결과 유지")
    cl = cur_l or {}
    pl = prev_l or {}
    if cl.get("rules"):
        cur_pass = {k for k, v in cl["rules"].items() if v.get("pass")}
        prev_pass = {k for k, v in (pl.get("rules") or {}).items() if v.get("pass")}
        base30c = (cl.get("baseline") or {}).get("f30") or {}
        base30p = (pl.get("baseline") or {}).get("f30") or {}
        L.append(f"- 5대기법 OOS 통과: **{len(cur_pass)}개** (직전 {len(prev_pass)}개) · "
                 f"기준선 f30 OOS ev{_f(base30c.get('oos_ev'))}% (직전 {_f(base30p.get('oos_ev'))}%)")
        new = sorted(cur_pass - prev_pass)[:6]
        gone = sorted(prev_pass - cur_pass)[:6]
        if new:
            L.append("- 신규 통과: " + " · ".join(n.replace("||", " [") + "]" for n in new))
        if gone:
            L.append("- 탈락: " + " · ".join(n.replace("||", " [") + "]" for n in gone))
        if not new and not gone:
            L.append("- 통과 목록 변동 없음(새 데이터가 기존 결론을 바꾸지 않음)")
    L.append("")
    # ── ② 가동 트랙 기대값 ──
    L.append("## ② 가동 중 전진검증 백테스트 기대값 유지/깨짐")
    if cur_b:
        bb, pb = (cur_b.get("baseline") or {}), ((prev_b or {}).get("baseline") or {})
        s3k = next((ld["bt"].get("key") for ld in MARKETS[mk]["ledgers"] if ld.get("bt")), None)
        s3 = ((cur_b.get("strategies") or {}).get(s3k) or {}) if s3k else {}
        s3p = (((prev_b or {}).get("strategies") or {}).get(s3k) or {}) if s3k else {}
        L.append(f"- 백테스트(S1~S6, {cur_b.get('symbols')}종목): 기준선 +5% 도달률 {bb.get('hit5')}% "
                 f"(직전 {pb.get('hit5')}%)"
                 + (f" · S3 {s3.get('hit5')}% (직전 {s3p.get('hit5')}%, n={s3.get('n')}, MAE {s3.get('mae')}%)"
                    if s3 else ""))
    elif run_info.get("bt_rc") not in (0, None):
        L.append(f"- 백테스트(S1~S6): 실행 실패(rc={run_info.get('bt_rc')}, 로그 확인)")
    for ld in MARKETS[mk]["ledgers"]:
        tr = ld["track"]
        fw = fwd.get(tr) or {}
        frozen = ld.get("frozen")
        parts = [f"- **{tr}**"]
        if frozen:
            parts.append(f"백테스트 기대 n={frozen['n']} 승{frozen['win']}% ev{frozen['ev']:+}%")
        else:
            parts.append(f"기대값 없음({ld.get('note')})")
        # 재채점 비교
        if ld.get("surge"):
            csr = (cur_s or {}).get("selected") or {}
            if csr:
                parts.append(f"→ 이번 재탐색 {csr.get('name')}/{csr.get('exit')} n={csr.get('n')} "
                             f"승{_f(csr.get('win'), 1, False, '%')} ev{_f(csr.get('ev'))}%")
                ok = (csr.get("ev") is not None and frozen and csr["ev"] > 0
                      and (csr.get("n") or 0) >= 30)
                parts.append("⇒ 기대값 유지" if ok else "⇒ 기대값 확인 필요(부호/표본 부족)")
        elif ld.get("lab_rule"):
            key_hit = None
            for k in (cl.get("rules") or {}):
                nm, pk = k.split("||", 1)
                if nm.startswith(ld["lab_rule"]) and pk == ld["policy"]:
                    key_hit = (k, cl["rules"][k])
                    break
            if key_hit:
                k, st = key_hit
                pst = (pl.get("rules") or {}).get(k) or {}
                parts.append(f"→ 랩 재채점 [{ld['policy']}] OOS n={st.get('oos_n')} ev{_f(st.get('oos_ev'))}% "
                             f"(직전 ev{_f(pst.get('oos_ev'))}%, Δ{_delta(st.get('oos_ev'), pst.get('oos_ev'))})")
                if frozen:
                    ok = (st.get("oos_ev") is not None and st["oos_ev"] > 0)
                    parts.append("⇒ 같은 계열 플러스 유지(기대값 유지)" if ok
                                 else "⇒ 계열 기대값 깨짐(음수 전환)")
                else:
                    parts.append("⇒ 대조군: 여전히 음수면 정상(트랙 유지 근거)")
        if ld.get("bt") and cur_b:
            k_ = ld["bt"]["key"]
            cbt = ((cur_b.get("strategies") or {}).get(k_) or {})
            pbt = (((prev_b or {}).get("strategies") or {}).get(k_) or {})
            if cbt:
                ok = (cbt.get("hit5") or 0) >= (ld["bt"].get("hit5") or 0) * 0.7
                parts.append(f"→ 백테스트 S3 +5% 도달률 {cbt.get('hit5')}% (기준선 "
                             f"{(cur_b.get('baseline') or {}).get('hit5')}%, 직전 {pbt.get('hit5')}%) "
                             f"{'⇒ 유지' if ok else '⇒ 약화'}")
        if fw.get("n_closed"):
            if fw["n_closed"] >= 20:
                parts.append(f"| 전진 n={fw['n_closed']} 승{fw.get('win_pct')}% 평균{_f(fw.get('avg_pct'), 3)}% "
                             f"합{_f(fw.get('sum_pct'))}%")
            else:
                parts.append(f"| 전진 n={fw['n_closed']} (표본 20건 미만 → 판단 보류) "
                             f"승{fw.get('win_pct')}% 평균{_f(fw.get('avg_pct'), 3)}%")
        elif fw:
            parts.append(f"| 전진 신호 {fw.get('signals') or 0}·체결 {fw.get('entries') or 0}·청산 0 (판단 보류)")
        else:
            parts.append("| 전진 장부 없음")
        L.append(" ".join(parts))
    L.append("")
    L.append("## 판정 요약 (기계 계산 · 서술은 보고자가)")
    flags = []
    cs2 = (cur_s or {}).get("selected") or {}
    if cs2.get("ev") is not None:
        flags.append("폭등공식 OOS ev " + _f(cs2["ev"]) + "%")
    if cl.get("rules"):
        flags.append(f"랩 OOS 통과 {len([1 for v in cl['rules'].values() if v.get('pass')])}개")
    for ld in MARKETS[mk]["ledgers"]:
        fw = fwd.get(ld["track"]) or {}
        if fw and (fw.get("n_closed") or 0) >= 5:
            flags.append(f"{ld['track']} 전진 승{fw.get('win_pct')}%/평균{_f(fw.get('avg_pct'), 3)}%")
    L.append("- " + " · ".join(flags))
    if (run_info["surge_rc"] not in (0, None)) or (run_info["lab_rc"] not in (0, None)) \
            or (run_info.get("bt_rc") not in (0, None)):
        L.append("- ⚠ 실행 실패 포함 — 로그: " + ", ".join(run_info["logs"] or ["(로그 없음)"]))
    return "\n".join(L) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--market", required=True, choices=sorted(MARKETS))
    ap.add_argument("--no-surge", action="store_true")
    ap.add_argument("--no-lab", action="store_true")
    ap.add_argument("--skip-run", action="store_true", help="엔진 실행 없이 현재 산출물로 요약만")
    ap.add_argument("--timeout", type=int, default=600, help="엔진 1개당 wall-clock 상한(초)")
    ap.add_argument("--keep-grid", action="store_true",
                    help="전략랩 분 격자 캐시를 유지(기본은 삭제 후 재구축 → 새 봉 반영)")
    ap.add_argument("--force-snapshot", action="store_true", help="같은 날이라도 직전 스냅샷을 덮어씀")
    ap.add_argument("--once", action="store_true",
                    help="오늘(KST) 이 시장에 성공한 실행 기록이 있으면 엔진을 다시 돌리지 않는다")
    ap.add_argument("--no-backtest", action="store_true", help="backtest_strategies.py(S1~S6) 생략")
    ap.add_argument("--only", default="all",
                    help="all 또는 surge,lab,backtest 쉼표 조합 — 셸·프로세스 상한(300초)에 걸릴 때 나눠 돌린다")
    a = ap.parse_args()
    mk = a.market
    cfg = MARKETS[mk]
    OUT.mkdir(parents=True, exist_ok=True)
    today = (datetime.now(KST) if KST else datetime.now()).strftime("%Y-%m-%d")
    stamp = (datetime.now(KST) if KST else datetime.now()).strftime("%H:%M")

    # 1) 직전 스냅샷(같은 날 재실행이면 유지 → 전일 대비 비교가 오염되지 않게)
    prev_s_path, prev_l_path = OUT / f"{mk}_prev_evolved.json", OUT / f"{mk}_prev_lab.json"
    prev_s = _load(prev_s_path)
    prev_l = _load(prev_l_path)
    if a.force_snapshot or (prev_s or {}).get("date") != today:
        snap = snap_surge(cfg["surge"])
        if snap:
            prev_s_path.write_text(json.dumps(dict(date=today, taken_at=stamp, **snap), ensure_ascii=False))
        else:
            prev_s = None
    if a.force_snapshot or (prev_l or {}).get("date") != today:
        snap = snap_lab(cfg["lab"])
        if snap:
            prev_l_path.write_text(json.dumps(dict(date=today, taken_at=stamp, **snap), ensure_ascii=False), )
    prev_s = _load(prev_s_path) or {}
    prev_l = _load(prev_l_path) or {}

    prev_b_path = OUT / f"{mk}_prev_backtest.json"
    prev_b = _load(prev_b_path)
    cur_bt = OUT / f"{mk}_backtest_{today}.json"
    if a.force_snapshot or (prev_b or {}).get("date") != today:
        snap = snap_backtest(cur_bt)
        if snap:
            prev_b_path.write_text(json.dumps(dict(date=today, taken_at=stamp, **snap), ensure_ascii=False))
    prev_b = _load(prev_b_path) or {}

    # 2) 엔진 실행 — 한 번에 다 돌리면 300초 셸 상한을 넘는 시장(US·KR)은 --only로 나눈다
    only = {s.strip() for s in (a.only or "all").split(",") if s.strip()}
    do_surge = (not a.skip_run) and (not a.no_surge) and ("all" in only or "surge" in only)
    do_lab = (not a.skip_run) and (not a.no_lab) and ("all" in only or "lab" in only)
    do_bt = (not a.skip_run) and (not a.no_backtest) and ("all" in only or "backtest" in only)
    run_info = dict(surge_rc=None, surge_s=0.0, lab_rc=None, lab_s=0.0, bt_rc=None, bt_s=0.0, logs=[])
    already = False
    requested = {nm for nm, on in (("surge", do_surge), ("lab", do_lab), ("backtest", do_bt)) if on}
    hist_p = OUT / "history.jsonl"
    if a.once and requested and hist_p.exists():
        # 오늘 기록은 호출을 나눌 때 여러 줄로 쌓인다 → 단계별 성공을 모아서 판단한다.
        done = set()
        for line in hist_p.read_text().splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("date") != today or r.get("market") != mk:
                continue
            for nm, fld in (("surge", "surge_rc"), ("lab", "lab_rc"), ("backtest", "bt_rc")):
                if r.get(fld) == 0:
                    done.add(nm)
        already = requested <= done
    if already:
        print(f"[runner] 오늘({today}) {mk} 재탐색은 이미 성공 기록이 있어 건너뜁니다 — "
              f"research/.daily/{mk}_latest.md 를 그대로 읽으세요.")
        return 0
    if do_surge:
        log = OUT / f"{mk}_surge_{today}.log"
        run_info["surge_rc"], run_info["surge_s"] = run(
            [sys.executable, str(RES / "surge_miner.py"), cfg["surge"]], log, a.timeout)
        run_info["logs"].append(str(log.relative_to(ROOT)))
    if do_lab:
        # 전략랩은 .lab/{MKT}_grid.npy 캐시를 무조건 재사용한다(무효화 없음).
        # 그대로 두면 오늘 새로 쌓인 봉이 빠진다 → 삭제해 그날 데이터로 재구축한다.
        if not a.keep_grid:
            for suf in ("grid.npy", "obs.npy", "meta.json"):
                p = RES / ".lab" / f"{cfg['lab']}_{suf}"
                try:
                    p.unlink()
                except FileNotFoundError:
                    pass
        log = OUT / f"{mk}_lab_{today}.log"
        run_info["lab_rc"], run_info["lab_s"] = run(
            [sys.executable, str(RES / "strategy_lab.py"), "--market", cfg["lab"], "--chunk", "1"],
            log, a.timeout)
        run_info["logs"].append(str(log.relative_to(ROOT)))

    if do_bt:
        # backtest_strategies.py 는 DB 경로를 cwd 기준으로 풀기 때문에 작업 루트에서 돈다.
        log = OUT / f"{mk}_backtest_{today}.log"
        try:
            out_arg = str(cur_bt.relative_to(ROOT))
        except ValueError:
            out_arg = str(cur_bt)
        run_info["bt_rc"], run_info["bt_s"] = run(
            [sys.executable, "research/backtest_strategies.py", "--market", cfg["bt"],
             "--out", out_arg], log, a.timeout, cwd=ROOT)
        run_info["logs"].append(str(log.relative_to(ROOT)))

    # 3) 새 결과 + 전진 장부 → 요약
    #    호출을 나눠 돌렸으면(--only) 그날 기록에서 실행 상태를 메워 요약이 하루 전체를 반영하게 한다.
    if hist_p.exists():
        for line in hist_p.read_text().splitlines():
            try:
                r = json.loads(line)
            except Exception:
                continue
            if r.get("date") != today or r.get("market") != mk:
                continue
            for rc_f, s_f in (("surge_rc", "surge_s"), ("lab_rc", "lab_s"), ("bt_rc", "bt_s")):
                if run_info.get(rc_f) is None and r.get(rc_f) is not None:
                    run_info[rc_f] = r[rc_f]
                if not run_info.get(s_f) and r.get(s_f):
                    run_info[s_f] = r[s_f]
    cur_s = snap_surge(cfg["surge"]) or {}
    cur_l = snap_lab(cfg["lab"]) or {}
    cur_b = snap_backtest(cur_bt) or {}
    fwd = {ld["track"]: snap_forward(SA / ld["file"]) for ld in cfg["ledgers"]}
    md = build_summary(mk, cfg["surge"], run_info, prev_s, cur_s, prev_l, cur_l, fwd, prev_b, cur_b)
    (OUT / f"{mk}_latest.md").write_text(md)
    rec = dict(date=today, at=stamp, market=mk, surge_rc=run_info["surge_rc"], lab_rc=run_info["lab_rc"],
               bt_rc=run_info.get("bt_rc"),
               surge_s=run_info["surge_s"], lab_s=run_info["lab_s"], bt_s=run_info.get("bt_s"),
               bars=(cur_s.get("data") or {}).get("bars"),
               selected=(cur_s.get("selected") or {}).get("name"),
               selected_ev=(cur_s.get("selected") or {}).get("ev"),
               lab_pass=(len([1 for v in (cur_l.get("rules") or {}).values() if v.get("pass")])
                         if cur_l else None),
               forward={k: dict(n=v.get("n_closed"), win=v.get("win_pct"), avg=v.get("avg_pct"))
                        for k, v in fwd.items() if v})
    with open(OUT / "history.jsonl", "a") as f:
        if not a.skip_run:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(md)
    print(f"[runner] 요약 저장: {OUT / (mk + '_latest.md')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
