#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""research/notify_42nd_strategy.py — 42차 트랙2 결과 텔레그램 1건 발송([변경적용])."""
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "<WORKSPACE>/research")
import telegram_reporter as T   # noqa: E402

KST = timezone(timedelta(hours=9))
J = Path("<WORKSPACE>/research/evaluation_summaries/gpt_42nd_strategy_20261121.json")
V = Path("<WORKSPACE>/research/test_results/verify_42nd_strategy_20261121.json")
M = json.loads(J.read_text(encoding="utf-8"))
VJ = json.loads(V.read_text(encoding="utf-8"))
mk = M["markets"]


def f(v, d=3):
    return "—" if v is None else f"{v:+.{d}f}"


up, kr, us = mk["UP"], mk["KR"], mk["US"]
msg = "\n".join([
    "<b>[변경적용 · 42차 전략연구(진입방식·H5·자체가설) 완료]</b>",
    "",
    "<b>1) P1은 급등 선행 신호가 아니다</b>",
    f"· 사건 시작 기준 선행 비율 UP {up['e1']['all']['t0']['선행비율']*100:.1f}% · "
    f"KR {kr['e1']['all']['t0']['선행비율']*100:.1f}% · US {us['e1']['all']['t0']['선행비율']*100:.1f}%",
    f"· 무작위 배치 귀무분포 {up['e1']['null']['null_pre_share_mean']*100:.1f}% · "
    f"{kr['e1']['null']['null_pre_share_mean']*100:.1f}% · {us['e1']['null']['null_pre_share_mean']*100:.1f}% → 오히려 낮다",
    f"· 선행 리드 중앙 15~18분(선행이었던 소수 사례)",
    "",
    "<b>2) 눌림 지정가 — 손실은 줄지만 부호는 못 바꿈</b>",
    f"· DEV 기준선(시장가) UP {f(up['e2']['by_split']['DEV']['base']['mean'])}% · "
    f"KR {f(kr['e2']['by_split']['DEV']['base']['mean'])}% · US {f(us['e2']['by_split']['DEV']['base']['mean'])}%",
    f"· −0.5%/5분 눌림: 체결 {up['e2']['by_split']['DEV']['d0.005_w5']['fill_rate']*100:.0f}%/"
    f"{kr['e2']['by_split']['DEV']['d0.005_w5']['fill_rate']*100:.0f}%/"
    f"{us['e2']['by_split']['DEV']['d0.005_w5']['fill_rate']*100:.0f}%, "
    f"순기대 UP {f(up['e2']['by_split']['DEV']['d0.005_w5']['uncond_mean'])}% · "
    f"KR {f(kr['e2']['by_split']['DEV']['d0.005_w5']['uncond_mean'])}% · "
    f"US {f(us['e2']['by_split']['DEV']['d0.005_w5']['uncond_mean'])}%",
    f"· 한국은 9조합 모두 5/5일 개선(Δ{f(kr['e2']['by_split']['DEV']['d0.005_w3']['paired_vs_base']['delta'])})",
    "",
    "<b>3) H5 게이트 — 채택 0건</b>",
    "· 3기준(ACCEL·ZVOL·MOM15)×9게이트(시장P1비율·시장압축 포함) 27조합",
    "· DEV 유의 3건 중 VAL 유지 1건(한국, 신규 OOS 없음) → 전부 보류",
    "",
    "<b>4) Pickle 자체가설 12개 → 신규 OOS 통과 0</b>",
    f"· UP 「두꺼운유동성+거래대금대비가격반응」 DEV lift 9.8(p=0.0006) → VAL +1.17% → 신규OOS −0.35%",
    f"· 반대로 「고점근접+압축」은 lift 0.11(p=1.4e-5)로 급등과 반대 = 회피 필터 후보",
    "",
    "<b>데이터 경계</b>",
    f"· 신규 미사용 OOS: 업비트 11-20 22:32~11-21 08:00({up['panel']['fresh_rows']:,}행) · "
    f"미국 ET 11-20 정규장({us['panel']['fresh_rows']:,}행) · 한국 없음(1분봉 11-20 마감)",
    f"· 패널 {sum(mk[k]['panel']['rows'] for k in mk):,}행 · P1 {sum(mk[k]['panel']['p1_signals'] for k in mk):,}건",
    f"· 검증 {'ALL PASS' if VJ['ok'] else 'FAIL'} {VJ['passed']}/{VJ['total']}",
    "",
    "보고서 research/reports/gpt_42nd_strategy_report_20261121.md",
    "백데이터 research/evaluation_summaries/gpt_42nd_strategy_20261121.json",
    "· 실주문·승격 없음 · 운영 main/전진트랙/트랙1 파일 무수정",
])

tg = T.Telegram()
ok = tg.send(msg)
print(json.dumps(dict(ready=tg.ready, sent=ok, reason=tg.reason,
                      at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00")), ensure_ascii=False))
Path("<WORKSPACE>/research/.p42/telegram_42nd.json").write_text(
    json.dumps(dict(ready=tg.ready, sent=bool(ok), reason=tg.reason,
                    at=datetime.now(KST).strftime("%Y-%m-%dT%H:%M:%S+09:00"), text=msg),
               ensure_ascii=False, indent=1), encoding="utf-8")
sys.exit(0 if ok else 3)
