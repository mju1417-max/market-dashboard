"""daily_review_20261124.json 생성 — 보고서와 동일 수치의 백데이터."""
import json
WS='<WORKSPACE>'
D=f'{WS}/research/.daily_review_20261124'
std=json.load(open(f'{D}/dryrun_04h_data.json'))
agg={ (m['market'],m['tag']):m for m in json.load(open(f'{D}/market_agg2.json')) }
gen3=json.load(open(f'{D}/gen3_decomp.json'))
arch=json.load(open(f'{D}/archive_dedupe.json'))
us=json.load(open(f'{D}/us_dedupe.json'))
dfl=json.load(open(f'{D}/defects.json'))
fwd=json.load(open(f'{D}/forward_ledgers.json'))

def mk(m):
    r=std['rows'][m]
    return dict(
        standard_table_cumulative=dict(
            candidates=r['candidates'], unique_alerts=r['alerts'], telegram_messages=None,
            telegram_message_reason='발송 스크립트가 message_id를 남기지 않음(heartbeat tg-sent 프록시: UP 48·KR 14·US 22)',
            filled=r['filled'], unfilled=r['unfilled'], unfilled_note='만료 %d는 미체결의 부분집합'%r['expired'],
            expired=r['expired'], pending=r['pending'], settled=r['settled'],
            open_unresolved=r['open_unresolved'], missing=r['missing'],
            return_pct=r['portfolio_return_pct'], return_diff_pp=None, pnl_capital=r['pnl_capital'],
            realized_mdd_pct=r['realized_mdd'], mtm_mdd_pct=None,
            mtm_mdd_reason='실시간 원장에 분단위 평가곡선 없음',
            per_alert_pct=r['per_alert_pct'], per_fill_pct=r['per_fill_pct'],
            sum_pnl_pct=r['sum_pnl_pct'], open_unreal_pct=r['open_unreal_pct']),
        standard_table_24h=dict(filled=r['n24'], settled=r['n24'], return_pct=r['ret24'],
                                pnl_capital=r['pnl24'], realized_mdd_pct=r['mdd24'],
                                candidates=None, candidates_reason='24h 후보 분해 원장 없음'),
        tracks=r['tracks'], track_audit=r['track_audit'],
        telegram=std['telegram'][m], heartbeat_24h=std['heartbeat'][m])

out={
 'meta': dict(
   title='일일 종합 성과 리뷰 2026-11-24 (04:00 KST)',
   generated_kst='2026-11-24 04:30 KST',
   snapshot_window='2026-11-24 04:00~04:20 KST',
   boundary=dict(read_only=True, db_mode='ro + PRAGMA query_only=ON', prod_files_touched=0,
                 reservations_changed=0, live_trading=False, telegram_sent=0),
   first_sentence=('어제(11-23 04:00~11-24 04:00) 사용자가 실제로 받을 수 있었던 추천은 UP 133건(확정청산)・KR 0건・US 0건이었고, '
                   '제시 가격・시각대로 대응했을 때 UP는 건당 평균 +1.27%p(3슬롯 +5.73%, 실현 MDD 3.50%)였으며, '
                   '신규 P78 실시간 Shadow는 알림 10건→체결 6건→확정 6건, 건당 -0.16%p였다. '
                   '전일(제80차) 대비 개선은 성과가 아니라 결함 수리(US 18회차 0봉 결함, 유효시간 리셋 차단, 분모 표기 정정, US 스냅샷 원인 100% 분해)이며, '
                   '3시장 모두 비용 차감 후 95% CI 하한 양수 전략은 여전히 0건이다.'),
   standard_table_spec_check=dict(n_checks=std['n_checks'], n_present=std['n_present'], spec_ok=std['spec_ok'])),
 'audit_summary_5': [
   dict(item='new_leading_patterns', answer='신규 0건. H1_PULLBACK(눌림·회복 확인 후 발송)은 HISTORICAL_EVALUATED, 미검증',
        evidence='research/reports/gpt_81st_track_c_20261124.md#C-1'),
   dict(item='created_modified_dropped', answer='생성 0 · 수정 1(P81-ACTIONABLE-V1) · 폐기 2(5분 무반응 청산, N1 전량 청산)',
        evidence='track_a §4-3, track_c C-3'),
   dict(item='prediction_perf_vs_best', answer='정밀도 5.2→23.6→47.1%, 포착률 0.4/0.8→1.8/2.8% (절대 포착률 3% 미만)',
        evidence='track_c C-1'),
   dict(item='mock_pnl_vs_best', answer='유효 개선 0건. UP 알림당 -0.220→-0.009%(CI 0 포함), 3슬롯 UP -75.75/KR -9.26/US -9.08%',
        evidence='track_b 표1⑤'),
   dict(item='most_likely_formula_next', answer='1순위 H1_PULLBACK, 2순위 rel30, 3순위 GEN3. 다음 우선순위 청산→지연→슬롯',
        evidence='track_c C-0')],
 'market_data': dict(
   cumulative=dict(
     UP=dict(oper_db_bars=2007842, oper_symbols=302, oper_range='2026-11-09T07:02~2026-11-24T04:17',
             archive_bars=arch['UP_archive']['bars'], archive_symbols=arch['UP_archive']['symbols'],
             overlap_keys=arch['UP_archive']['overlap_with_main'], union_bars=13879191,
             surge_events_oper=1721, surge_events_archive=arch['UP_archive']['surge_events_dedup'],
             surge_events_union_est=18227),
     KR=dict(oper_db_bars=5308529, oper_symbols=3157, oper_range='2026-11-10T09:00~2026-11-23T15:44',
             surge_events=5732),
     US=dict(main_bars=3107255, main_symbols=2174, archive_bars=5360371, archive_symbols=2210,
             overlap_keys=us['overlap'], union_bars=5426780, surge_events_main=2101,
             surge_events_archive=3414, surge_events_union_est=3563)),
   last24h=dict(
     UP=agg[('UP','main')]['last24h'], KR=agg[('KR','main')]['last24h'], US=agg[('US','main')]['last24h']),
   surge_definition='분봉 종가 기준 max(high[t+1..t+30])/close[t]-1 >= 5%, 종목별 30분 쿨다운 그리디 중복 제거 (surge_miner.W_SURGE=30 정합)'),
 'standard_tables': {m: mk(m) for m in ('UP','KR','US')},
 'waterfall_gen3_up': gen3,
 'top10_autopsy_yesterday': dict(
   date='2026-11-23', criterion='종목별 최대 30분 상승률',
   rows=[
     dict(rank=1,market='UP',symbol='KRW-USDS',max_rise_pct=105.00,event_ts='09:15',cls='①',note='감시 시작(22:28) 전, 이후 03:56~59 LATE 4건'),
     dict(rank=2,market='UP',symbol='KRW-SKY',max_rise_pct=72.05,event_ts='20:01',cls='①',note='감시 전, 신호 0'),
     dict(rank=3,market='US',symbol='OTLY',max_rise_pct=70.89,event_ts='23:28',cls='①',note='관측 구간, 패턴 미발동'),
     dict(rank=4,market='US',symbol='ENVXW',max_rise_pct=39.78,event_ts='22:36',cls='①',note='관측 구간, 02:05 LATE 3건(late 6847s)'),
     dict(rank=5,market='KR',symbol='335870.KQ',max_rise_pct=39.37,event_ts='09:04',cls='①',note='KR 감시 0'),
     dict(rank=6,market='UP',symbol='KRW-CARDS',max_rise_pct=38.26,event_ts='23:54',cls='②',note='23:48 신호 SKIPPED_GATE/SLOT_FULL'),
     dict(rank=7,market='KR',symbol='355690.KQ',max_rise_pct=34.38,event_ts='12:00',cls='①',note='KR 감시 0'),
     dict(rank=8,market='KR',symbol='078590.KQ',max_rise_pct=31.67,event_ts='09:02',cls='①',note='KR 감시 0'),
     dict(rank=9,market='US',symbol='CRWV',max_rise_pct=31.20,event_ts='22:53',cls='①',note='관측 구간, 신호 0'),
     dict(rank=10,market='KR',symbol='090710.KQ',max_rise_pct=30.74,event_ts='09:00',cls='①',note='KR 감시 0')],
   counts=dict(cls1=9, cls2=1, cls3=0, cls4=0, observable_after_shadow_start=4, observable_captured=0,
               pre_shadow_start=6)),
 'regime_time_liquidity': dict(
   by_hour_kst=gen3['by_hour'], by_liquidity=gen3['by_liquidity'],
   liquidity_q_cuts_mkrw=gen3['liquidity_q_cuts_mkrw'], regime='미측정 — 실시간 원장에 regime 라벨 미기록'),
 'execution_stress': dict(slippage=gen3['slippage_stress'], exclude_top=gen3['exclude_top'],
                          note='상위1 제외 +0.0876, 상위3 제외 +0.0035, 상위5 제외 -0.0305 → 단일 TP 의존'),
 'silent_defects': dfl,
 'shadow_live': dict(
   window='2026-11-23 22:28 ~ 2026-11-24 04:18 KST', ticks=123,
   signals_by_market_status=dfl['shadow_status'], actionable=dfl['shadow_actionable'],
   late_sec=dfl['shadow_late'], notify_log=dfl['shadow_notify'],
   exits=[dict(sig='KRW-ELSA',reason='TP',net_after_cost=1.8),dict(sig='KRW-BREV',reason='TP',net_after_cost=1.8),
          dict(sig='KRW-IOST',reason='SL',net_after_cost=-1.7),dict(sig='KRW-AI',reason='SL',net_after_cost=-1.7),
          dict(sig='KRW-PENGU',reason='TIME',net_after_cost=-0.2),dict(sig='KRW-SOL',reason='TIME',net_after_cost=-0.9715)],
   exits_mean_net_pct=-0.1619, exits_win=2, exits_n=6,
   open_positions=[dict(market='US',symbol='ANVS',entry_px=0.8519,state='OPEN'),dict(market='US',symbol='IREN',state='OPEN')]),
 'independent_shadow_p1p2': dict(n_filled=6,n_exited=6,net_returns=[-1.875446,6.853788,4.933445,-3.963423],
   note='KRW-CASHCAT P1/P2 동일 청산 2건 포함(중복 계상 금지) — 실질 고유 4건, 합 +9.41%p(단순합)',
   causality_rejections=45),
 'version_comparison': [
   dict(item='US 개장 감시 실제 회차', v80='0종목·0봉 18회차', v81='수리 후 147→591종목·147→444봉, 소급 재현 584종목', verdict='개선'),
   dict(item='UP 밀린 신호 처리', v80='유효시간 리셋 → 새 기회', v81='178건 LATE_RECOVERY 제외', verdict='개선'),
   dict(item='① 지표 명칭', v80='체결당 +0.0988%p', v81='제외 거래 순손실 회피 합계 ÷ 유지 체결 수 +0.0988%p(재현 10항 일치)', verdict='표기 개선'),
   dict(item='⑤ 3슬롯', v80='-79.98/-12.60/-11.53', v81='-75.75/-9.26/-9.08', verdict='개선이나 여전히 큰 손실'),
   dict(item='US 6,815→6,688 원인', v80='백필 때문', v81='추가48·삭제0·값변경0·규칙0, 잔차127 미확인', verdict='서술 정정'),
   dict(item='가설1 알림당', v80='-0.220(기준선)', v81='-0.009(CI -0.103~+0.095)', verdict='개선(미검증)')],
 'kill_keep_scale': [
   dict(strategy='UPBIT_GEN3',n=621,per_fill_pct=0.1341,decision='Keep(관찰)',reason='상위1 제외 +0.0876, 상위5 제외 -0.0305'),
   dict(strategy='UP_ZVOL_GATE',n=50,per_fill_pct=-0.3309,decision='Kill 후보',reason='GEN3 대비 2.5배 열위'),
   dict(strategy='US_GEN16',n=31,per_fill_pct=-0.1391,decision='Keep(관찰)'),
   dict(strategy='US_WAVE_RANK',n=2,per_fill_pct=1.943,decision='Keep(소표본)'),
   dict(strategy='KR_S16',n=0,decision='Keep(대기)',reason='보유3·대기28'),
   dict(strategy='KR_VCP',n=0,decision='Keep(대기)',reason='보유2'),
   dict(strategy='P78_SHADOW',n=6,per_fill_pct=-0.1619,decision='Keep(표본부족)'),
   dict(strategy='P78_19STRATEGIES',n='수백~수천',decision='REJECTED 유지',reason='IMPROVEMENT_VALIDATED 0/19')],
 'ab_same_sample': [
   dict(formula='GEN3+P1~P5',alerts=210,fill_rate=34.8,per_alert=-0.220,ci=[-0.327,-0.126],slots3=-12.8,verdict='패'),
   dict(formula='REL30',alerts=136,fill_rate=18.4,per_alert=-0.121,ci=[-0.253,-0.012],slots3=-5.4,verdict='패(개선)'),
   dict(formula='H1_DIRECT',alerts=145,fill_rate=15.9,per_alert=-0.057,ci=[-0.148,0.026],slots3=-2.8,verdict='무판정'),
   dict(formula='H1_PULLBACK',alerts=148,fill_rate=15.5,per_alert=-0.009,ci=[-0.103,0.095],slots3=-0.5,verdict='승(CI 0 포함)'),
   dict(formula='CHASE',alerts=136,fill_rate=63.2,per_alert=-0.266,ci=[-0.458,-0.079],slots3=-5.4,verdict='패')],
 'required_items_14': {
   '01_code_changed':['p79_shadow.py(SHA16 666238dcb7c2b050)','p81b_core/lib/us_scan/denominator/dryrun/verify','action.md(04시 양식)'],
   '02_executed':True,'03_before_after':dict(v80_up_4fold=[-45.0802,-45.1466],note='체결 ID 100% 동일'),
   '04_new_patterns':[],'05_experiments':dict(tracks=3,checks=101,passed=101),
   '06_new_market_data':dict(UP=139604,KR=505436,US=119960),
   '07_new_forward_signals':dict(total=447,settled=6,open=2,late=236,gate_skipped=201),
   '08_samples':{'UP_GEN3':[631,621],'UP_ZVOL':[50,50],'US_GEN16':[34,31],'US_WAVE':[2,2],'KR_S16':[332,0],'KR_VCP':[2,0]},
   '09_perf':dict(win_rate_up=47.29,win_rate_us=41.9,recall_pct=1.8,per_fill_up=0.1341,per_fill_us=-0.1391,mdd_up=9.458,mdd_us=3.134),
   '10_vs_previous':dict(improved=['US 감시 0→591종목','UP LATE 178건 차단','표기 정정'],worsened=[]),
   '11_decisions':dict(keep=6,improve_candidates=2,dropped=5,new=0),
   '12_unfinished':['US 5·15·30·60분 실제치(수집 공백)','KR 개장 회차(휴장)','자가발전 budget_stop 4회','텔레그램 1건 실패 후 재시도 성공'],
   '13_next_priorities':'followups 참조(16건)',
   '14_real_investment_outlook':dict(validated=0,reason='3시장 모두 CI 하한 음수',direction=['청산','지연','슬롯']),
   '15_realtime_reco_4grade':dict(state='미측정',reason='4등급·12항목 원장 없음',
      substitute=[dict(symbol='ANVS',market='US',entry_px=0.8519,state='OPEN'),
                  dict(symbol='IREN',market='US',state='OPEN')])},
 'evidence_8': dict(rule_saved=True,hypothesis_queue=True,code_executed=True,historical_outputs=True,
   shadow_linked=True,repeated_eval=True,alert_sent='부분(서버 접수 6/7, 단말·열람 미확인)',followup_linked=True),
 'audit_candidates_3': [
   dict(name='H1_PULLBACK',per_alert=-0.009,ci=[-0.103,0.095],path='research/.p81_track_c/',counter=['F2 -0.146','비용 2배 -0.040','2분 지연 -0.019']),
   dict(name='UPBIT_GEN3_LIVE',n=621,per_fill=0.1341,path='scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json',counter=['상위1 제외 +0.0876','상위5 제외 -0.0305','+20bp -0.0252']),
   dict(name='P78_LIVE_SHADOW',n=6,per_fill=-0.1619,path='scheduled-actions/🔬-p78-shadow-전진/state/p78_shadow.db',counter=['4건 manual_test 기원','표본 6건'])],
 'followups': [
   dict(n=1,prio='P0',item='US 수집 공백(296종목·3시간) 복구 검증 + 커버리지 회귀 감시',basis='479→183종목, 사건 약 67건 누락 추정',kind='수리·감시'),
   dict(n=2,prio='P0',item='UP 원장 stats vs 레코드 불일치(-19건/+14.975%p) 규명·단일화',basis='§결함 4',kind='수리'),
   dict(n=3,prio='P0',item='청산 규칙 A/B(시간만기 vs 구조·트레일·N봉 무반응)',basis='569/571 만기, MFE 반납 1.656%p',kind='연구'),
   dict(n=4,prio='P0',item='진입 지연 구간별(0/60/180/300초) 순손익',basis='수신 p90 675초, 지연 이동 -0.372%',kind='연구'),
   dict(n=5,prio='P0',item='KR DB 486MB(94.9%) 분할·보존 정책',basis='US 512MB I/O error 전례',kind='운영(승인)'),
   dict(n=6,prio='P1',item='슬롯 정책 실험(3/5/10+우선순위)',basis='CARDS SLOT_FULL +38% 놓침',kind='연구'),
   dict(n=7,prio='P1',item='시간대 게이트(09~12시)',basis='4개 시간대 합 -6.13%p',kind='연구'),
   dict(n=8,prio='P1',item='상위1 제외 생존성+비용2배+20bp 동시 스트레스',basis='+20bp -0.0252%',kind='연구'),
   dict(n=9,prio='P1',item='LATE 236건 "그때 실행됐다면" vs 정책 손실',basis='복구 8,934봉·64신호',kind='연구'),
   dict(n=10,prio='P1',item='자가발전 budget_stop 4회 원인·재개',basis='tested=0 passed=0',kind='수리'),
   dict(n=11,prio='P1',item='P1/P2 causality 거부 45건 원인',basis='rejections 45',kind='수리'),
   dict(n=12,prio='P1',item='4등급·12항목 추천 원장 신설',basis='원장 부재',kind='개발'),
   dict(n=13,prio='P2',item='US 프리마켓 volume=0 → 가격전용 모델',basis='P77 314,156봉',kind='연구'),
   dict(n=14,prio='P2',item='KR 세션종료 CENSORED 익일보유 A/B',basis='30,278/152,736',kind='연구'),
   dict(n=15,prio='P2',item='텔레그램 message_id 원장화',basis='messages 미측정',kind='개발'),
   dict(n=16,prio='P2',item='US 잔차 127건 재발방지(타임스탬프·사본 해시)',basis='track_b 표7',kind='운영')]
}
json.dump(out, open(f'{WS}/research/evaluation_summaries/daily_review_20261124.json','w'), ensure_ascii=False, indent=1)
print('written', len(json.dumps(out)))
