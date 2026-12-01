#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""90차 04시연계 감사 — 최종 JSON 번들."""
import json, os
from datetime import timezone, timedelta, datetime
KST=timezone(timedelta(hours=9))
def L(p): return json.load(open(p))
p1=L('p1.json'); p2=L('p2.json'); p3=L('p3.json'); p4=L('p4.json'); p5=L('p5.json'); p6=L('p6_extra.json'); snap=L('snapshot.json'); posts=L('posts_table.json')
out={
 'meta':{
  'report':'90차 04시연계 감사 (#19231)',
  'directive':'research/directives/gpt_90th_04am_linked_audit_20261126.md (#19231)',
  'plan':'handoffs/🔍-90차-04시연계-감사-1-429건-저녁39-3시장종목수/plan.md',
  'built_at_kst':datetime.now(KST).isoformat(timespec='seconds'),
  'reused':['research/evaluation_summaries/gpt_90th_2136_audit_20261126.json','research/evaluation_summaries/gpt_90th_04am_reject_and_early_detail_20261126.json',
            'research/.p90_audit/today_feat.pkl (구간 정의 검증)','research/.p90_early/detail.json (GEN3 vs R1)'],
  'new_measurement':['research/.p90b/p1_decomp.py','p2_seg.py','p3_feat.py','p4_markets.py','p5_cache.py','p6_extra.py'],
  'ledger_snapshot':snap['files'],
  'boundaries':{'live_trading':0,'auto_order':0,'live_enabled':'false 유지','approved_versions':0,'telegram_send':0,
                'operating_code_modified':0,'scheduled_file_modified':0,'note':'읽기 전용 분석·보고서/JSON 산출만'},
 },
 's1_up_1429_decomposition':{
  'identification':{
    'value':1429,'kind':'UP 전진검증 누적 청산(gen3+zvol)',
    'posts':[{'commit':r['commit'],'generated_at':r['gen'],'cache_generated_at':r['cache_gen'],'closed':r['closed'],'wins':r['wins'],'sum_pnl':r['sum_pnl']} for r in posts if r['closed']==1429],
    'commits':[r['commit'] for r in posts if r['closed']==1429],
    'cache_generated_at':'2026-11-26T21:30:14+09:00',
    'window':[posts[0]['gen'],posts[-1]['gen']],
    'ledger_reconstruction':{'cutoff_kst':'2026-11-26 21:30:14','closed':1429,'wins':620,'sum_pct':-50.525,
       'post_wins':620,'post_sum_pct':-50.538,'delta_sum_pct':0.013,'delta_note':'원장 행별 3자리 반올림 합산 차이'},
    'unique':True
  },
  'decomposition':{k:p1['snapshot'][k] for k in ('total','GEN3','ZVOL')},
  'gen2':p1['snapshot']['GEN2_ledger_note'],
  'today_within_snapshot':p1['snapshot']['today_only'],
  'today_by_exit_date':{'all':{'n':168,'wins':74,'sum_pct':-15.798,'mean_pct':-0.094,'pf':0.911},
     'GEN3':{'n':158,'wins':71,'sum_pct':-3.746,'mean_pct':-0.0237,'pf':0.976},
     'ZVOL':{'n':10,'wins':3,'sum_pct':-12.052,'mean_pct':-1.2052,'pf':0.513}},
  'cost':p2['cost_check_all'],
  'cost_note':'pnl_pct = (exit/entry-1)*100 - roundtrip_cost_pct(0.1999%). mean_pct가 이미 비용차감 기대수익이다.',
  'stress':p6['stress_1429'],
 },
 's2_evening39':{
  'identification':{'n':39,'wins':20,'sum_pct':35.443,'gpt_value':35.445,'delta':0.002,
     'id_range':p1['evening39']['ids'],'num_range':p1['evening39']['num_range'],'contiguous':p1['evening39']['contiguous'],
     'settled_range':p1['evening39']['settled_range'],'exit_range':p1['evening39']['exit_range'],
     'definition':'확정(settled_at) > 2026-11-26 17:50:23 & ≤ 21:30:14 & GEN3'},
  'stat':p1['evening39']['stat'],
  'recalc':p1['evening39']['recalc'],
  'nested':{'d24_old':p1['evening39']['d24_old'],'d13_old':p6['d13'],'new15':p6['new15']},
  'rows':p1['evening39']['rows'],
  'new15_rows':p6['new15_rows'],
  'dup_pairs_60m':p6['s3_dup_pairs'],'unique_symbols':p6['s3_unique_symbols'],
 },
 's3_sensitivity':{
  'sens39':p1['sens39'],'sens_all':p1['sens_all'],'sens_gen3':p1['sens_gen3'],'sens_zvol':p1['sens_zvol'],
  'conc39':p1['conc39'],'conc_snapshot':{k:v for k,v in p1['conc_snap'].items() if k!='rows'},
  'stress39':p6['stress_39'],'top5':p6['s3_top5'],'symbols':p6['s3_symbols'],
  'by_entry_hour':p6['by_entry_hour'],
 },
 's4_features':{
  'definitions':p2['defs'],
  'counts':p3['counts'],
  'S1':p3['S1'],'S2':p3['S2'],'S3':p3['S3'],'today_all':p3['today_all'],
  'bootstrap_mean_ci95':p3['bootstrap_mean_ci95'],'perm_tests':p3['perm_tests'],
  'win_vs_loss_today':p3['win_vs_loss_today'],
  'morning15_recheck':{
     'conclusion':'오전 15건은 어떤 정의에서도 재현되지 않는다',
     'today_total_gen3':158,'partition_40_79_39':{'S1':40,'S2':79,'S3':39,'sum':158},
     'exhaustive_search':p2['exhaustive_15_79_39'],
     'alt_definitions':{'settled_date_today':{'total':192,'S1':74,'S2':79,'S3':39},
                        'exit_or_entry_date_today':{'total':168,'S1':50,'S2':79,'S3':39}},
     'hypothesis':{'claim':'GPT의 15는 오전 구간의 손실 건수와 일치한다','evidence':{'S1_n':40,'S1_wins':25,'S1_losses':15,'S1_win_sum_pct':65.36,'S1_loss_sum_pct':-37.87},'status':'추정(확증 아님)'},
     'windows15_matching':{'first15_settled':{'n':15,'wins':11,'sum_pct':3.27},'last15_of_S1':{'n':15,'wins':8,'sum_pct':16.08}}
  }
 },
 's5_metrics_update':{
  'eight_indicators_citation':'90차 21:36 감사 §5 표를 그대로 인용하고, 아래 최신값으로 갱신',
  'baselines_latest':{'GEN3':{'n':1363,'wins':597,'sum_pct':-45.5136},'ZVOL':{'n':79,'wins':32,'sum_pct':-4.9418},'GEN2':{'n':0}},
  'shadow_arms_latest':{'A_baseline':{'n':20,'mean_pct':1.2141,'pf':3.439,'excl_top3':-0.2088},
     'B_refill':{'n':19,'mean_pct':0.9331,'pf':1.911,'excl_top3':-0.7166},
     'C_norefill':{'n':9,'mean_pct':2.7703,'pf':6.365,'excl_top3':-0.3483},
     'D_GAP_LE_0':{'n':5,'mean_pct':-0.2268,'pf':0.756},'E_LOW_TURNOVER_ONLY_R1':{'n':3,'mean_pct':1.162,'pf':None},
     'F_EARLY_CAPTURE_R1':{'signals':13,'matured':0}},
  'causality':{'records_kept':617,'causal_ok_true':604,'violations':0,'entry_ts_missing':13,
     'recv_lag_median_sec':267,'recv_lag_p90_sec':713,'today_signals':190,'today_recv_lag_median_sec':246,
     'entry_after_decision_median_sec':52,'entry_delay_median_sec':420},
  'no_fill':{'GEN3':76,'GEN3_kept':13,'ZVOL':1,'KR_S16':404,'KR_VCP':0,'US_GEN16':3,'US_expired_stale':2},
  'maturity_24h_72h_citation':{'GEN3_settle_window':{'24h':-0.488,'n24':150,'72h':-0.005,'n72':819},
     'GEN3_actual_hold':{'24h':-1.248,'72h':-2.138},'ZVOL_actual_hold':{'24h':-3.372,'72h':-8.763}},
 },
 's6_markets':{
  'universe':p4['universe'],
  'forward_up':p4['forward_up'],'up_signal_ledger':p4['up_signal_ledger'],
  'forward_kr':p4['forward_kr'],'forward_us':p4['forward_us'],
  'research_shadow':p4['research_shadow'],
  'coverage':{'UP':{'symbols_today':301,'symbols_total':303,'universe':303,'bars_today':138252,'median_bars_per_symbol':331,'fetched_today':259,'fetched_note':'웹소켓 봉 수신, REST fetch_log 갱신은 259종목'},
     'KR':{'symbols_today':1400,'symbols_total':3112,'universe':3210,'bars_today':179574,'median_bars_per_symbol':86,'fetched_today':1340,
           'trend':{'11-24':{'symbols':3085,'bars':560341},'11-25':{'symbols':2310,'bars':340898},'11-26':{'symbols':1400,'bars':179574}}},
     'US':{'symbols_today':1723,'symbols_total':2342,'universe':2378,'bars_today':557383,'median_bars_per_symbol':354,'session':'11-25 정규장분(11-26 휴장)'}},
  'candle_accounting':{'UP':{'saved':2293845,'actual':2372811,'diff':78966},'KR':{'saved':2628578,'actual':2474771,'diff':-153807},
     'US':{'saved':1996960,'actual':1996960,'diff':0},'note':'게시물 bars_actual 조회가 OperationalError: interrupted로 실패(2.5초 상한)'},
 },
 's7_research_to_prediction':{
  'rotation_today':{'market':'UP','status':'no_new_data','new_rows_ingested':580,'panel_total':164623,'tested':0,'passed':0,
     'run_key':'b266f34fa01f2001','split':{'dev_start':'2026-11-09','dev_end':'2026-11-24','hold_start':'2026-11-25','hold_end':'2026-11-25','split_cycle':7},
     'cycle_due':False,'note':'DEV 입력 동일 → 재평가/중복 적재 생략'},
  'failures_total':272,'failure_buckets':{'precision_not_above_baseline':226,'too_few_selected':43,'net_not_above_baseline':3},
  'frozen_candidates':0,'shadow_registered_today':0,
  'prod_shadow':[{'prod_id':'P_PREREG_UP','market':'UP','status':'rejected'},{'prod_id':'P_PREREG_KR','market':'KR','status':'watching'},
                 {'prod_id':'P_PREREG_US','market':'US','status':'rejected'},{'prod_id':'P_BASE_UP','market':'UP','status':'rejected'}],
  'chain':'동결 후보 0 → Shadow 등록 0 → 오늘 신규 미래 예측 0 (research) / 전진 장부는 별도로 계속 신호 생성',
 },
 's8_cache_consistency':{
  'posts_measured':p5['n_posts'],'window':p5['window'],'age':p5['age'],'refresh':p5['refresh'],
  'consistency':p5['consistency'],
  'latest_state':{'post':'2026-11-26T22:45:04+09:00','post_closed':1439,'live_gen3_plus_zvol_at_22_44':1442,
     'delta':3,'cause':'research 캐시 22:29:45 · 이후 3건 청산(캐시 나이 919초) — 동일 cutoff 대조는 60/60 정확'},
  'ledger_read_path':{'snapshot':22,'ok':38,'note':'21:50 세대부터 snapshot 읽기 경로 사용'},
 },
 'verdict':{
  'q_1429_generation':'21:30:14 연구 캐시 세대(게시물 4건 9128d62/dce353d/1ed533d/6269495). 원장 재구성 1,429/620승/-50.525, 게시물 -50.538(차 0.013)',
  'q_decomposition':'GEN3 1,350(-45.606, PF 0.958) · ZVOL 79(-4.919, PF 0.963) · GEN2 0(1,878회 실행 신호 0)',
  'q_net_expected':'건당 -0.0354% (gross +0.1703 - 비용 0.2057). 총이익 +243.364 vs 비용 -293.889',
  'q_evening39':'01388~01426 연속 39건, 20승 +35.443. 39건 전부 비용 재계산 통과(중앙 잔차 0.0016)',
  'q_is_it_performance':'아니다. 상위3 제외 +1.215, 상위5 제외 -5.076. SKY 1건 = 이익의 40.7%',
  'q_morning15':'재현 불가. 오늘 GEN3 158 = 40/79/39. 15는 오전 40건의 손실 건수와 일치(추정)',
  'q_segment_cause':'진입 전 특징으로 못 가른다. 오후만 거래대금↑·가속도↓이고 그 평균만 CI가 0 배제',
  'q_market_coverage':'UP 301/303 · KR 1,400/3,112(오늘 갱신 1,340 = 41.7%) · US 1,723(전일 세션, 휴장)',
  'q_new_predictions':'UP 전진 202건이 전부. research Shadow 3시장 0건',
  'q_hit_false_immature':'전진 UP 629/813/17 · KR 0/0/40 · US 14/20/0. research Shadow 정밀도 UP 16.3%/KR 7.7%/US 6.1%',
  'q_cache_consistency':'동일 cutoff 60/60 차분 0. 최신 3건 차이는 캐시 나이 919초',
  'next_actions':['KR 수집 커버리지 42% 복구','회전 엔진 평가 0건(cycle_due 3일) 해소','전진 장부 no_fill 보존','상위 3건 의존 구조(진입가·필터)','candles_1m 회계 불일치(UP +78,966 / KR -153,807)']
 },
 'limits':[
  '"오전 15건"의 출처 미확정 — 15=오전 손실 건수는 추정',
  '구간·특징 분석은 11-26 하루(S1 40/S2 79/S3 39). 순열검정 p는 다중비교 미보정 명목값',
  '상위 제거 후 표본 29~38건으로 축소',
  'KR 커버리지 42%의 직접 원인 미확정(TIME_BUDGET_SEC 20s 순환 수집 구조와 일치)',
  'US는 추수감사절 휴장 — 11-27 18:00 KST 재개 후 확인 필요',
  'candles_1m 회계 불일치 원인 미확인(게시물 bars_actual 조회가 timeout으로 실패)',
  '②예측 상승률 오차·③Recall@K는 원장에 필드가 없어 미측정',
  '모든 누적 수치는 22:47 스냅숏·22:45 게시물 기준'
 ]
}
json.dump(out,open('<WORKSPACE>/research/evaluation_summaries/gpt_90th_04am_linked_audit_20261126.json','w'),ensure_ascii=False,indent=1,default=str)
print('written',os.path.getsize('<WORKSPACE>/research/evaluation_summaries/gpt_90th_04am_linked_audit_20261126.json'))
