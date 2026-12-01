"""트랙2 통합 백데이터 빌더 → research/evaluation_summaries/evo_20261124_track2_ab.json"""
import sys, json, hashlib, datetime
sys.path.insert(0, '<WORKSPACE>/research/.evo_20261124_track2')
from lib import *
import pyarrow.parquet as pq
from collections import defaultdict

WS = '<WORKSPACE>'


def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''):
            h.update(b)
    return h.hexdigest()


meta = json.load(open(f'{SNAP}/meta.json'))
exit_ab = json.load(open(f'{DIR}/out/exit_ab.json'))
delay = json.load(open(f'{DIR}/out/delay.json'))
slots = json.load(open(f'{DIR}/out/slots.json'))
gate = json.load(open(f'{DIR}/out/time_gate.json'))
stress = json.load(open(f'{DIR}/out/stress.json'))
late = json.load(open(f'{DIR}/out/late.json'))
shadow = json.load(open(f'{DIR}/out/shadow_selftest.json'))
staleness = json.load(open(f'{DIR}/out/staleness.json'))
wave = json.load(open(f'{DIR}/out/wave_rank.json'))

# ---- 원천 무결성: 공식 90일 아카이브 vs 라이브 DB (11-19 UTC, 3종목) ----
t = pq.read_table(f'{WS}/research/.p64_long_data/day/20261119.parquet')
by = defaultdict(dict)
for r in t.to_pylist():
    if r['market'] in ('KRW-BTC', 'KRW-META2', 'KRW-OPG'):
        by[r['market']][r['ts']] = r['close']
d0 = datetime.datetime(2026, 11, 19, tzinfo=datetime.timezone.utc).timestamp(); d1 = d0 + 86400
integrity = {}
for m, arc0 in by.items():
    db = up_sym_bars(m)
    arc = {k: v for k, v in arc0.items() if d0 <= k < d1}
    live = {k: v[3] for k, v in db.items() if d0 <= k < d1}
    inter = set(arc) & set(live)
    diffs = sum(1 for k in inter if abs(arc[k] - live[k]) > 1e-9)
    integrity[m] = dict(archive_bars=len(arc), live_bars=len(live), intersection=len(inter),
                        archive_only=len(set(arc) - set(live)), live_only=len(set(live) - set(arc)),
                        close_diffs=diffs)
integrity['conclusion'] = ('11-19 UTC 3종목에서 라이브 DB와 공식 90일 아카이브의 봉 시각 집합이 완전히 일치하고 '
                           '종가 차이 0건 → 1분봉 결손은 수집 누락이 아니라 Upbit 1분봉에 존재하지 않는 무거래 분이다.')

# ---- 원장 재현(청산가 정체) ----
g = list(staleness['lateness'])
gaps = sorted([x['gap'] for x in g])
out = {
    'meta': {
        'title': '자가진화 트랙2 — 청산·지연·슬롯·게이트 A/B 6건',
        'generated_kst': datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=9))).isoformat(),
        'snapshot_at_kst': meta['snapshot_at_kst'],
        'inputs': {k: meta[k] for k in ('forward_trades_gen3.json', 'p78_shadow.db')},
        'gen3_counts': meta['gen3_counts'],
        'gen3_stats': meta['gen3_stats'],
        'p78_counts': meta['p78_counts'],
        'sample': dict(gen3_closed_with_pnl=exit_ab['n_trades'],
                       note='보고서(04:00) 기준 571건 → 과제 스냅샷 04:26 570건(진입·청산가 보유분). 원장 통계 n_closed=590은 §발견 결함 참조.'),
        'cost': dict(base_roundtrip_pct=0.20, stress='비용 2배(왕복 0.4%) + 슬리피지 20bp = 건당 −0.4%p 차감'),
        'ci': '거래일(KST) 클러스터 부트스트랩 2,000회 95% 백분위',
        'boundary': dict(ops_db='mode=ro + PRAGMA query_only=ON', ops_code=0, scheduled_actions=0,
                         frozen_strategy=0, telegram=0, live_trade=0,
                         writes=f'{DIR} 및 research/reports·evaluation_summaries·test_results 산출물만'),
        'isolated_dir': DIR,
    },
    'data_integrity': {
        'archive_vs_live_20261119UTC': integrity,
        'bar_coverage_note': dict(median_bars_in_120min_window=None,
                                  explanation='UP 1분봉은 무거래 분이 없어 120분 창에 60~120봉만 존재. 부족분은 직전 종가 carry-forward.'),
        'ledger_exit_lateness_min': dict(n=len(gaps), median=gaps[len(gaps) // 2], p90=gaps[int(len(gaps) * 0.9)],
                                        max=max(gaps), gt5min=sum(1 for x in gaps if x > 5), gt0min=sum(1 for x in gaps if x > 0),
                                        meaning='원장 청산가가 만기(진입+120분) 봉이 아니라 그 이전 마지막 수집봉 종가인 경우'),
        'ledger_vs_replay': exit_ab['ledger_vs_replay'],
        'mfe_context': exit_ab['mfe_context'],
    },
    'items': {
        '3_exit_rules': dict(n=exit_ab['n_trades'], rules=exit_ab['rules']),
        '4_entry_delay': delay,
        '6_slots': slots,
        '7_time_gate': {k: v for k, v in gate.items()},
        '8_combined_stress': stress,
        '9_late_recovery': late,
    },
    'shadow_draft': dict(path=f'{DIR}/shadow/time_gate_shadow.py', spec=f'{DIR}/shadow/spec.md', selftest=shadow),
}
base = exit_ab['rules']['R00_TIME120(원장현행)']
out['verdicts'] = {
    '3_exit_rules': dict(verdict='REJECTED(개선 없음)',
        reason='29개 청산규칙 중 120분 시간만기를 이긴 규칙은 없음(180분 +0.052%p는 폴드 2/4·CI 0 포함). 구조·트레일·무반응·부분청산 계열은 전부 평균 악화(TPSL −0.12, TRAIL −0.08~−0.13).'),
    '4_entry_delay': dict(verdict='원인 확정(기대 이득 미미)',
        reason='0초 진입 반사실 이득 +0.075%p(CI −0.103~+0.210)로 무의미. 보고서의 "지연 손실 −0.372%"는 가격 이동량이지 실현손익 손실이 아님(실현 차이는 0.075%p).'),
    '6_slots': dict(verdict='정책 유지(확대 반대) · 3슬롯 우위도 미증명',
        reason='재현 손익 기준 건당 3슬롯 +0.762 / 5슬롯 +0.378 / 10슬롯 +0.237 / 무제한 +0.257 → 확대는 해롭다. 단 3슬롯 CI [−0.068,+1.963]·Top-5 제외 −0.074·순열검정 p=0.15로 우위 자체는 미증명. P78 SLOT_FULL 28건 평균 −0.844(승 5/28)로 확대 근거 없음(CARDS는 단일 예외 +1.90). 점수 우선은 FIFO 대비 개선 없음.'),
    '7_time_gate': dict(verdict='CANDIDATE(Shadow 초안)',
        reason='09~12시 배제 시 건당 +0.618%(CI +0.072~+1.480, 4/4 폴드 양수, Top-5 제외 +0.267, 동시 스트레스 +0.219). 배제구간 −1.112%(n=119, win 22.7%), permutation p<5e-5.'),
    '8_combined_stress': dict(verdict='C3/C5만 통과',
        reason='Top-1/3/5 제외+비용2배+20bp 동시 적용 시 기준선·지연0초·180분·3슬롯·5슬롯·3슬롯+게이트·3슬롯+게이트+180분 전부 탈락. 시간게이트 단독(C3)과 게이트+0초(C5)만 통과.'),
    '9_late_recovery': dict(verdict='정책 정당(폐기 아님)',
        reason='LATE 245건 제때 진입 반사실 −0.723%/건(합 −177.1%p, CI −1.171~−0.706, 스트레스 −1.123). 진입 차단이 옳았다. 완결표본 76건만 봐도 −0.980/건. 지연 진입은 −0.678/건으로 제때와 큰 차이 없음.'),
}
out['findings'] = {
    'report_correction_tpsl': '보고서 §4의 "TP(+2%)·SL(−1.5%)가 571건 중 1건만 발동"은 GEN3 설정과 불일치. forward_tracker.py UPBIT_GEN3 sl_pct=50·tp_pct=50("시간 청산만") → ±50% 밴드는 구조적으로 발동 불가. TP1건은 +49.85%(=+50% 밴드).',
    'late_count': '보고서의 LATE 236건 → 스냅샷 245건(UP 151·US 94). 9건 증가.',
    'ledger_stats_mismatch_ref': '원장 stats.n_closed 590 vs 레코드 600(트랙1 #2 과제와 동일 계열).',
    'exit_price_staleness': '청산가가 만기 봉이 아닌 이전 수집봉 종가인 경우 189/570(33.2%) 5분 초과, 최대 120분. 원장 합 +84.83%p vs 완전봉 재현 +146.65%p 차이의 주원인.',
    'wave_rank_effect': dict(rank=wave['rank'], first3=wave['first3'], rest=wave['rest'], taken_vs_skip=wave['taken_vs_skip'],
        note='같은 분 동시 신호의 순번별 평균(재현 손익): 1번 +0.449 / 2번 +0.349 / 3번 −0.036 / 4번 −0.379 / 5번 −0.554 / 6번+ −0.801. 3슬롯 우위의 기제이나 순열검정 p=0.15로 유의하지 않다.'),
    'cards_case': 'CARDS는 P78 정책(TP2/SL1.5)에서 +1.898%였으나 SLOT_FULL 28건 전체 평균 −0.844%(승 5/28) → 슬롯 확대의 근거가 되지 못함.',
}
json.dump(out, open('<WORKSPACE>/research/evaluation_summaries/evo_20261124_track2_ab.json','w'), ensure_ascii=False, indent=1)
print('items keys', list(out['items'].keys()))
print('json bytes', len(json.dumps(out)))
print(json.dumps(out['verdicts'], ensure_ascii=False, indent=1))
