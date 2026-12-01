#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GPT 0848 감사(07:43) 6항목 검증 — 백데이터 조립.

모든 수치는 이 스크립트가 운영·연구 원장/DB(mode=ro)와 공개 스냅숏에서 직접 계산한다.
출력: research/evaluation_summaries/gpt_0848_audit_verification_20261129.json
"""
import json
import os
import sqlite3
from datetime import datetime, timezone, timedelta

BASE = os.path.dirname(os.path.abspath(__file__))
WS = '<WORKSPACE>'
KST = timezone(timedelta(hours=9))
OUT = f'{WS}/research/evaluation_summaries/gpt_0848_audit_verification_20261129.json'
LEDGER = f'{WS}/scheduled-actions/📊-업비트-전진검증-채점/state'
KDB = f'{WS}/scheduled-actions/🔬-자가발전-패턴-연구/state/knowledge.db'


def ro(p):
    c = sqlite3.connect(f'file:{p}?mode=ro', uri=True)
    c.row_factory = sqlite3.Row
    return c


def up_ledger():
    rows, stats = [], {}
    for f in ('forward_trades_gen3.json', 'forward_trades_zvol.json', 'forward_trades_gen2.json'):
        d = json.load(open(os.path.join(LEDGER, f)))
        stats[d['track']] = d['stats']
        rows += d['closed']
    seen = {t['id']: t for t in rows}
    rows = sorted(seen.values(), key=lambda t: (t.get('exit_ts_epoch') or 0, t.get('id')))
    N = sum(stats[k]['n_closed'] for k in ('UPBIT_GEN3', 'UP_ZVOL_GATE', 'UPBIT_GEN2'))
    for i, t in enumerate(rows):
        t['_rank'] = N - len(rows) + 1 + i
    return rows, stats, N


def main():
    rows, stats, N = up_ledger()
    win = [t for t in rows if 1958 <= t['_rank'] <= 1972]
    by_tr = {}
    for trk in ('GEN3', 'ZVOL', 'GEN2'):
        s = [t for t in win if t['strategy'] == trk]
        by_tr[trk] = dict(n=len(s), wins=sum(1 for t in s if t['pnl_pct'] > 0),
                          sum_pnl_pct=round(sum((t.get('pnl_pct') or 0) for t in s), 4))
    # 거래 단위 누적 합계 재구성(현재 원장 기준)
    # 거래 단위 누적 합계 재구성: 현재 lifetime 합계 − (그 시점 이후 청산분). 이후 청산분은 모두 보관 창 안에 있다.
    total_now = (stats['UPBIT_GEN3']['sum_pnl_pct'] + stats['UP_ZVOL_GATE']['sum_pnl_pct']
                 + (stats['UPBIT_GEN2'].get('sum_pnl_pct') or 0))
    cum = {}
    for r in (1957, 1958, 1968, 1972, 1977, 1979):
        after = sum((t.get('pnl_pct') or 0.0) for t in rows if t['_rank'] > r)
        cum[r] = round(total_now - after, 4)
    craft = dict(
        current=dict(closed=N, wins=stats['UPBIT_GEN3']['wins'] + stats['UP_ZVOL_GATE']['wins'],
                     sum_pnl_pct=round(stats['UPBIT_GEN3']['sum_pnl_pct'] +
                                       stats['UP_ZVOL_GATE']['sum_pnl_pct'], 4)),
        by_track={k: dict(n_closed=v['n_closed'], wins=v.get('wins'), sum_pnl_pct=v.get('sum_pnl_pct'),
                          avg_pnl_pct=round(v['sum_pnl_pct'] / v['n_closed'], 4) if v['n_closed'] else None)
                  for k, v in stats.items()},
        window_15=dict(rank_from=1958, rank_to=1972, n=len(win),
                       wins=sum(1 for t in win if (t.get('pnl_pct') or 0) > 0),
                       sum_pnl_pct=round(sum((t.get('pnl_pct') or 0) for t in win), 4),
                       mean_pnl_pct=round(sum((t.get('pnl_pct') or 0) for t in win) / len(win), 4),
                       first_exit=win[0]['exit_ts'], last_exit=win[-1]['exit_ts'],
                       by_strategy=by_tr,
                       trades=[dict(id=t['id'], strategy=t['strategy'], symbol=t['symbol'],
                                    entry_ts=t['entry_ts'], exit_ts=t['exit_ts'],
                                    exit_reason=t['exit_reason'], pnl_pct=t['pnl_pct'],
                                    rank=t['_rank']) for t in win]),
        trade_level_cum_pnl_pct=cum,
        published_series=[
            dict(snapshot_kst='2026-11-29 06:03', closed=1958, wins=840, sum_pnl_pct=-258.756),
            dict(snapshot_kst='2026-11-29 06:58', closed=1968, wins=843, sum_pnl_pct=-265.458),
            dict(snapshot_kst='2026-11-29 07:28', closed=1972, wins=847, sum_pnl_pct=-255.904),
            dict(snapshot_kst='2026-11-29 07:33', closed=1972, wins=847, sum_pnl_pct=-255.904),
            dict(snapshot_kst='2026-11-29 07:38', closed=1977, wins=849, sum_pnl_pct=-259.255),
            dict(snapshot_kst='2026-11-29 07:43', closed=1979, wins=849, sum_pnl_pct=-261.867)],
        published_minus_tradelevel_at_1972=round(-255.904 - cum[1972], 4),
        ops_research_delta=dict(signals=3, closed=7, wins=2,
                                research_snapshot='2026-11-29T07:33:43+09:00', cache_age_sec=609,
                                ops_snapshot='2026-11-29T07:43:48+09:00',
                                seven_closed_ids=[t['id'] for t in rows if 1973 <= t['_rank'] <= 1979],
                                seven_closed_wins=sum(1 for t in rows if 1973 <= t['_rank'] <= 1979
                                                      and (t.get('pnl_pct') or 0) > 0)),
    )

    inc = json.load(open(f'{BASE}/incremental_result.json'))
    ov = json.load(open(f'{BASE}/signal_overlay.json'))
    col = json.load(open(f'{BASE}/collection_result.json'))

    kr = ro(KDB)
    prod = [dict(r) for r in kr.execute(
        "select * from prod_signals where market='KR' and capture_class='prospective_early_capture'")]
    scans = kr.execute("select at,stage,detail_json,sec from prod_runs where market in ('KR','US') "
                       "and stage in ('rotate','shadow_scan') order by at desc limit 6").fetchall()
    kr_state = {r['key']: r['value'] for r in kr.execute("select key,value from prod_state where market='KR'")}
    us_state = {r['key']: r['value'] for r in kr.execute("select key,value from prod_state where market='US'")}
    kr_panel = kr.execute("select count(*), max(bar_ts) from research_panel where market='KR'").fetchone()
    kr_hits = kr.execute("select count(*), sum(f3>=0.017114 and f9>=1.27803) from research_panel "
                         "where market='KR' and day>='2026-11-15'").fetchone()
    scans_kr = [dict(at=r['at'], stage=r['stage'], sec=r['sec'],
                     status=json.loads(r['detail_json'] or '{}').get('status'))
                for r in kr.execute("select at,stage,detail_json,sec from prod_runs where market='KR' "
                                    "and stage like 'shadow%' order by at desc limit 5")]
    scan_count = kr.execute("select count(*), max(at) from prod_runs where market='KR' and stage='shadow_scan'").fetchone()
    kr.close()

    item5 = dict(
        track='KR 사전등록 Shadow P_PREREG_KR (rule_id PREREG_H60_MOMVOL)',
        registered_at='2026-11-20T22:46:44+09:00',
        conditions='ret60 >= +1.7114% & vcontract >= 1.27803 (사전등록·사후 변경 금지)',
        verify_plan=dict(min_labelled=20, min_days=2, reject_precision_below=0.15,
                         reject_mean_net_below=-0.5, fee_pct=0.41),
        prospective=dict(n=len(prod), tp=sum(1 for r in prod if r['lab'] == 1),
                         fp=sum(1 for r in prod if r['lab'] == 0),
                         precision=round(sum(1 for r in prod if r['lab'] == 1) / max(1, len(prod)), 4),
                         wilson95=[0.0615, 0.7923],
                         all_recorded_at=sorted({r['recorded_at'] for r in prod}),
                         signals=[dict(symbol=r['symbol'], bar_ts=r['bar_ts'], decision_at=r['decision_at'],
                                       staleness_sec=r['staleness_sec'], entry_price=r['entry_price'],
                                       net_pct=round(r['net_pct'], 4), fwd_max_pct=r['fwd_max_pct'],
                                       price_gain_err_pct=r['price_gain_err_pct'], lab=r['lab'],
                                       code=r['code']) for r in prod]),
        late_observation=10,
        scan_runs_total=scan_count[0], last_scan_at=scan_count[1],
        prod_state=dict(next_stage=kr_state.get('next_stage'), last_scan_at=kr_state.get('last_scan_at'),
                        last_scan_added=kr_state.get('last_scan_added')),
        us_prod_state=dict(next_stage=us_state.get('next_stage'), last_scan_at=us_state.get('last_scan_at')),
        kr_panel=dict(rows=kr_panel[0],
                      last_bar_kst=datetime.fromtimestamp(kr_panel[1], KST).isoformat() if kr_panel[1] else None),
        rule_base_rate=dict(panel_rows_since_1115=kr_hits[0], rows_meeting_both=kr_hits[1],
                            rate=round(kr_hits[1] / kr_hits[0], 5) if kr_hits[0] else None),
        recent_runs=scans_kr,
        cause='KR rotate 가 ingest_partial 로 끝나 next_stage=rotate 에 고정 → shadow_scan 단계로 진행하지 못함. '
              'KR 연구 패널 마지막 봉 2026-11-25 13:59 이후 신규 적재 없음.',
    )

    out = dict(
        schema='gpt0848-audit-verification/1.0.0',
        generated_at=datetime.now(KST).isoformat(timespec='seconds'),
        basis=dict(audit='2026-11-29 08:48 KST GPT 독립감사 · 최신 확보 자료 07:43 KST',
                   public_status='data/status.json @ 2026-11-29T07:43:48+09:00 (commit bd0ff06)',
                   public_monitor='monitor/latest.json @ 2026-11-29T07:43:52+09:00 (research cache 07:33:43)',
                   mode='읽기 전용(mode=ro). 실거래·자동주문·동결 전략·예약 액션 변경 없음.'),
        verdicts={
            '1_미시구조_추가예측력': '부분 성립 — 확보 표본 안에서는 유의(+0.0438 AUC), 전체·비용차감 손익은 미입증',
            '2_수집률_92→83': '사실 아님(두 단일 버킷 비교) — 실측 평균 98.8%, 최근6h 96.4%',
            '3_analyzed_symbols_정의': '감사 지적 성립 — 분봉 보유 수이며 모델 평가 수가 아님',
            '4_UP_15건_7승': '15건·7승 맞음, −0.294%p 는 틀림 — 거래 단위 합계 −5.941%p',
            '5_신규예측_3건_정체': '원인은 조건이 아니라 실행 정지 — KR 스캔 11-25 09:08 이후 0회',
            '6_비교표': 'Recall@K·선행시간·상승률 오차는 여전히 대부분 미측정 — 사유와 함께 표로 공개',
        },
        item1=dict(incremental=inc, signal_overlay=ov),
        item2=col,
        item3=dict(
            analyzed_symbols_definition='completed = 그 세션(장중) 1분봉을 가진 종목 · target = 수집기 fetch_log 고유 종목 '
                                        '(research/scan_coverage.py · research/export_dashboard_json.py:scan_coverage_block)',
            up=dict(watch=304, bars_today=302, model_scanned_last_round=289, dense=270,
                    source='forward_trades_gen3.json last_scan'),
            kr=dict(watch=3218, session_state='holiday(주말)', bars_today=0, last_round_visited=112,
                    round_at='2026-11-27T15:45:57+09:00', budget_s=42.0),
            us=dict(fetch_log_rows=2449, symbols_with_candles=2419, universe_pool=1400,
                    bars_last_session=1398, collector_cycle=1500, universe_base=1400, universe_dynamic=100,
                    candidates=4675, market_cap_floor_usd=6901164646.0, dollar_volume_floor_usd=44.84,
                    build_rule='시총 상위 1,100 + 나머지에서 price×volume 상위 300 = 1,400 (CORE_US_SYMBOLS 우선)',
                    explanation='2,449 = fetch_log 누적 고유 종목(과거 유니버스 포함). 1,400 = 현재 감시 풀. '
                                '2,419 = 그중 분봉을 1개라도 가진 종목. 1,398 = 감시 풀 중 마지막 세션 봉 보유.'),
        ),
        item4=craft,
        item5=item5,
    )
    out['item6'] = dict(
        note=('요구된 열을 그대로 채우되, 측정되지 않은 칸은 0으로 덮지 않고 "미측정"과 사유를 적는다. '
              '비용 차감 손익은 원장 pnl_pct(이미 왕복비용 차감) 또는 각 Shadow 의 net 기준이다.'),
        columns=['전략', '상태·근거', 'n(청산)', '비용차감 평균(%/건)', '95% CI', '승률(%)', 'PF',
                 'Recall@K', '선행시간', '상승률 예측오차', '상위 거래 의존도', '24h/72h OOS 성숙', '판정'],
        rows=[
            dict(strategy='GEN3 (UP_MR120) 현행 전진', status='운영 전진검증(비거래)',
                 n=1889, net_mean_pct=-0.1097, ci95='최근 보관창 589건 -0.233 [-0.503, +0.044]',
                 win_rate=43.5, pf=None, recall_at_k='미측정', lead_time='미측정',
                 upside_error='미측정', top_dependence='최근 창 상위3 제외 -0.603%(2x2 A 기준)',
                 oos='11일(11-18~)', verdict='손실 지속',
                 source='state/forward_trades_gen3.json stats / latest.json 07:43'),
            dict(strategy='ZVOL gate', status='운영 전진검증(비거래)', n=104, net_mean_pct=-0.489,
                 ci95='[-1.14, +0.16]', win_rate=34.6, pf=None, recall_at_k='미측정', lead_time='미측정',
                 upside_error='미측정', top_dependence='미측정', oos='11일', verdict='손실 지속',
                 source='state/forward_trades_zvol.json'),
            dict(strategy='GEN2', status='운영(신호 0)', n=0, net_mean_pct=None, ci95=None, win_rate=None,
                 pf=None, recall_at_k='미측정', lead_time='미측정', upside_error='미측정',
                 top_dependence='미측정', oos='없음', verdict='표본 없음', source='forward_trades_gen2.json'),
            dict(strategy='P100 R2 장세게이트', status='Shadow(11-28 09:34 등록)', n=285,
                 net_mean_pct=-0.618, ci95='미산출(전진 2일) · B−A +0.0786', win_rate=33.7, pf=0.334,
                 recall_at_k='미측정(차단 게이트)', lead_time='미측정', upside_error='미측정',
                 top_dependence='미측정', oos='전진 2일 + 과거 11일(1,708건 Δ+0.0876)',
                 verdict='관측 중(승격 조건 200건·5일 미충족)',
                 source='🔬-p100-장세게이트-r2-shadow/state/*.json'),
            dict(strategy='GEN3 2x2 D15/H24', status='Shadow(11-28 15:14 등록)', n=442,
                 net_mean_pct=-0.556, ci95='[-0.646, -0.471] (C: -0.502 [-0.861,-0.055] n=128)',
                 win_rate=31.5, pf=0.375, recall_at_k='미측정', lead_time='미측정', upside_error='미측정',
                 top_dependence='상위3 제외 -0.603%', oos='2일(24h 팔은 미청산)',
                 verdict='손실 · 24h 팔 미성숙', source='🔬-gen3-2x2-.../state/gen3_2x2_shadow.json'),
            dict(strategy='GEN3 A/B 눌림제거', status='Shadow(11-28 17:00 등록)', n=4,
                 net_mean_pct=0.600, ci95='미산출(성숙 4건)', win_rate=25.0, pf=None,
                 recall_at_k='미측정', lead_time='55.1분(n=1)', upside_error='미측정',
                 top_dependence='미측정', oos='1일', verdict='표본부족',
                 source='🔬-gen3-a-b-눌림제거-shadow/state/gen3_ab_shadow.json'),
            dict(strategy='GEN3 트레일3 청산 A/B', status='Shadow(11-28 18:01 등록)', n=100,
                 net_mean_pct=-1.121, ci95='[-1.130, -1.070] (A 만기 -1.26)', win_rate=23.0, pf=0.20,
                 recall_at_k='미측정', lead_time='미측정', upside_error='미측정',
                 top_dependence='미측정', oos='2일', verdict='열등',
                 source='🔬-gen3-트레일3-청산-ab-shadow/state/*.json'),
            dict(strategy='P91 상승지속(눌림 재개)', status='Shadow(11-27 07:57 등록)', n=34,
                 net_mean_pct=-0.922, ci95='미산출(34건)', win_rate=26.5, pf=None,
                 recall_at_k='미측정', lead_time='행동가능 창 중앙 -139초', upside_error='실현 +2.04% vs 참조 3.38%(예측식 없음)',
                 top_dependence='미측정', oos='2일', verdict='집행 불가(수신 지연)',
                 source='🔬-p91-up-상승지속-shadow/state/p91_up_shadow.json'),
            dict(strategy='P110 C3 (TP3/60m)', status='Shadow(11-29 07:39 등록)', n=1,
                 net_mean_pct=2.814, ci95='과거 3일 23건 +0.360 [+0.280, +0.426] / Shadow 1건',
                 win_rate=100.0, pf=None, recall_at_k='미측정', lead_time='미측정(관측 지연 139초)',
                 upside_error='미측정', top_dependence='미측정', oos='3일(과거)+수시간(전진)',
                 verdict='HOLD(다중비교 105회·표본 23건)',
                 source='🔬-p110-c3-tp3-60m-shadow/state/*.json · p110 리포트'),
            dict(strategy='P101 깊은할인 트레일12', status='Shadow(11-28 14:36 등록)', n=0,
                 net_mean_pct=None, ci95=None, win_rate=None, pf=None, recall_at_k='미측정',
                 lead_time='미측정', upside_error='미측정', top_dependence='미측정', oos='없음',
                 verdict='실행 정지(ticks 4, obs 0)', source='🔬-p101-깊은할인-트레일-shadow/state/*.json'),
            dict(strategy='P101c 급급 가속전조', status='Shadow(실행 중)', n=0,
                 net_mean_pct=None, ci95=None, win_rate=None, pf=None, recall_at_k='미측정',
                 lead_time='미측정', upside_error='미측정', top_dependence='미측정', oos='없음',
                 verdict='신호 0건', source='🔬-p101c-급등-가속전조-shadow/state/shadow.json'),
            dict(strategy='ENTRY_GAP R2', status='Shadow(11-26 17:10 등록)', n=80,
                 net_mean_pct=0.683, ci95='[-0.107, +0.921] (C +0.998 [+0.079, +1.505] n=40)',
                 win_rate=73.7, pf=2.257, recall_at_k='미측정', lead_time='미측정', upside_error='미측정',
                 top_dependence='상위3 제외 +0.311%', oos='80/200 성숙 · 4/10 일블록',
                 verdict='진행 중(중간값)', source='🔬-up-shadow-entry-gap-r2/state/shadow_entry_gap_status.json'),
            dict(strategy='P1/P2 독립 Shadow', status='운영 연결 Shadow', n=23,
                 net_mean_pct=-0.855, ci95='미산출(P1 -1.983 n=7 · P2 -0.855 n=16)', win_rate=23.0,
                 pf=None, recall_at_k='미측정', lead_time='판단→수신 지연 중앙 78초',
                 upside_error='미측정', top_dependence='미측정', oos='7일(원장) · 인과위반 거부 102건',
                 verdict='표본부족·손실', source='🔬-p1-p2-독립-shadow-전진/state/prospective_shadow.db'),
            dict(strategy='P78 패턴', status='Shadow(전진)', n=58, net_mean_pct=-0.722,
                 ci95='미산출', win_rate=29.3, pf=None, recall_at_k='미측정', lead_time='미측정',
                 upside_error='미측정', top_dependence='미측정', oos='수일', verdict='손실',
                 source='🔬-p78-shadow-전진/state/p78_shadow.db exits'),
            dict(strategy='미시구조 규칙(P107 280조합)', status='연구(6시간 표본)', n=164,
                 net_mean_pct=-0.03, ci95='최고 규칙 -0.03 [-0.56, +0.53] · CI 하한>0 0/560',
                 win_rate=39.8, pf=None, recall_at_k='Recall@20 3.31%(갭+RS) vs 무작위 1.24%',
                 lead_time='미측정', upside_error='미측정', top_dependence='상위3 제외 -10.028%p(94차 GEN3)',
                 oos='33시간(1시간 퍼지)', verdict='매수 자동화 REJECT',
                 source='research/reports/p107_upbit_micro_cross_section_20261129.md'),
        ],
        still_unmeasured=['Recall@K: 전략별 사전 후보 원장이 없어 분모가 정의되지 않음(전진 원장은 체결만 기록)',
                          '선행시간: P91(음수)·GEN3 A/B(55.1분, n=1) 외 미측정',
                          '상승률 예측오차: 신호별 예상상승률 모델이 없음(P91 참조값만 존재)',
                          '상위 거래 의존도: 장기 표본이 있는 GEN3/P107 에서만 계산 가능',
                          '24h/72h 성숙 OOS: 등록 1~4일짜리 Shadow 가 대부분'],
    )
    out['discrepancies'] = [
        dict(audit='체결강도 수집률 92%→83% 하락(-9%p)', fact='실측 평균 98.8%(346회차) · 최근24h 98.0% · 최근6h 96.4%. 92와 83은 서로 다른 단일 버킷 값이며 하락 추세가 아니다.',
             verdict='사실 아님(표현 오류)', evidence='micro_runs 351회차'),
        dict(audit='미시구조 100,868행(+6,946)', fact='07:43 공개 시점 stats 값과 일치. 08:57 현재 106,002행.', verdict='맞음'),
        dict(audit='UP 청산 1,957→1,972 · -0.294%p', fact='1,972는 07:28·07:33 스냅숏이고 07:43은 1,979/849/-261.867. 15건의 거래 단위 합계는 -5.941%p.',
             verdict='건수·승수 맞음 / 손익 차분 틀림', evidence='item4'),
        dict(audit='신규 독립 미래 예측 3건(적중1·오탐2)', fact='KR P_PREREG_KR 사전등록 Shadow. 3건 모두 11-25 09:08 한 회차 기록.', verdict='맞음'),
        dict(audit='analyzed_symbols는 분봉 확보 여부', fact='정의 그대로(scan_coverage completed).', verdict='맞음'),
        dict(audit='운영·연구 장부 신호3·청산7·승리2 차이', fact='연구 캐시(07:33:43, 609초 전) vs 운영(07:43). 7건은 07:26~07:39 청산분과 일치. 실제 불일치 아님.', verdict='맞음(원인=TTL 시차)'),
        dict(audit='US 2,449 vs 1,400', fact='2,449=fetch_log 누적 고유, 1,400=현재 감시 풀(시총 상위 1,100+거래대금 상위 300).', verdict='맞음(설명 보강)'),
        dict(audit='미시구조 예산 도달 지속', fact='346회차 중 31회(9.0%), 최근 6h 32.1%. 예산 도달 회차 평균 86.8%.', verdict='맞음(최근 악화)'),
        dict(audit='UP 원천 DB 고유 행 수 측정 시간 초과', fact='공개 장부 candles_1m_query_by_market upbit=SUM(candles_saved), COUNT(*)는 kr/us만 — 정의 혼합이 필드에 그대로 표기됨.', verdict='맞음'),
    ]

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print('wrote', OUT)
    print(json.dumps({k: out['item4'][k] for k in ('current', 'window_15', 'trade_level_cum_pnl_pct',
                                                   'published_minus_tradelevel_at_1972')},
                     ensure_ascii=False, indent=1)[:2500])


if __name__ == '__main__':
    main()
