import sys, json, sqlite3, datetime, statistics as st, hashlib
sys.path.insert(0,'<WORKSPACE>/research')
import p91_blocks as P
KST=datetime.timezone(datetime.timedelta(hours=9))
def ep(s): return int(datetime.datetime.strptime(s,'%Y-%m-%d %H:%M:%S').replace(tzinfo=KST).timestamp())
def k(ts): return datetime.datetime.fromtimestamp(int(ts),KST).strftime('%m-%d %H:%M')
ST91=json.load(open('<WORKSPACE>/tmp/p91_latest_doc.json')) if False else None
stt=P._jload(P.R_STATUS,{}) or {}
facts=P._arm_facts(stt)
all_rows,pick=P._signal_rows()

# 1) recovery
db='<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/upbit_1m.db'
c=sqlite3.connect('file:'+db+'?mode=ro',uri=True)
lo,hi=ep('2026-11-27 04:00:00'),ep('2026-11-27 04:05:00')
rows=c.execute('select market,bar_ts,received_at from bar_receipts where received_at>=? and received_at<?',(lo,hi)).fetchall()
lags=[r[2]-(r[1]+60) for r in rows]
gap0,gap1=ep('2026-11-26 22:49:00'),ep('2026-11-27 04:03:00')
gap=[l for r,l in zip(rows,lags) if gap0<=r[1]<gap1]
recovery={
 'window_kst':['2026-11-27 04:00','2026-11-27 04:05'],
 'first_receipt_rows':len(rows),'markets':len(set(r[0] for r in rows)),
 'bar_ts_range':[k(min(r[1] for r in rows)),k(max(r[1] for r in rows))],
 'on_time_le300':sum(1 for l in lags if l<=300),
 'backfill_gt300':sum(1 for l in lags if l>300),
 'lag_p50_sec':st.median(lags),'lag_max_sec':max(lags),
 'gap_window_bars':{'n':len(gap),'on_time_le300':sum(1 for l in gap if l<=300),'backfill_gt300':sum(1 for l in gap if l>300)},
 'report_0400_figure':{'bars':8941,'markets':85,'reproduced':False,
   'note':'04시 보고의 8,941봉은 bar_receipts 최초 수신 집계(11,353)로 재현되지 않는다. 04:02 시점 스냅숏으로 보이나 근거를 찾지 못해 미확인으로 둔다. 차이 2,412봉.'},
 'db_now_offline_measure':{'count_candles_1m':c.execute('select count(*) from candles_1m').fetchone()[0],
   'distinct_markets':c.execute('select count(distinct market) from candles_1m').fetchone()[0],
   'fetch_log_sum':c.execute('select sum(candles_saved) from fetch_log').fetchone()[0],
   'measured_at_kst':datetime.datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S'),
   'note':'오프라인 1회 측정값. 공개 장부에는 고유 행 수를 미확인으로 둔다(수집 회차에서 COUNT(*) 미실행).'}
}
# heartbeat
hb=[]
for ln in open('<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state/check_heartbeat.log'):
    p=ln.rstrip().split('\t')
    if len(p)<3: continue
    import re
    m=re.match(r'(\d+)s',p[2])
    if m: hb.append((p[0],p[1],int(m.group(1))))
def s(sel):
    v=[x[2] for x in sel]
    return {'n':len(v),'p50':sorted(v)[len(v)//2],'max':max(v),'ge55':sum(1 for x in v if x>=55),'ge60':sum(1 for x in v if x>=60)} if v else None
fetchtiming={'pre_fix_0400_0458':s([x for x in hb if '2026-11-27 04:00'<=x[0]<'2026-11-27 04:58']),
             'post_fix_0458_0644':s([x for x in hb if x[0]>='2026-11-27 04:58']),
             'yesterday_1126':s([x for x in hb if x[0].startswith('2026-11-26')]),
             'fix':'check.sh 04:58 KST — candles_1m COUNT(*)/DISTINCT 전량 스캔(회차 32초) 대신 fetch_log 집계 재사용'}
# research rotation
c2=sqlite3.connect('file:'+str(P.RESEARCH_DB)+'?mode=ro',uri=True); c2.row_factory=sqlite3.Row
last=dict(c2.execute("select * from research_runs where market='UP' order by started_at desc limit 1").fetchone())
rounds=[]
for r in c2.execute("select * from rotation_runs where market='UP' and started_at>='2026-11-27 00:00' order by started_at"):
    d=dict(r); stages={}
    try: stages={x.get('name'):x for x in json.loads(d.get('stages_json') or '[]')}
    except Exception: pass
    ing=stages.get('ingest_confirm') or {}
    rounds.append({'rotation_id':d['rotation_id'],'status':d['status'],'started_at':d['started_at'],
                   'finished_at':d['finished_at'],'tested':d['tested'],'passed':d['passed'],
                   'ingest_status':ing.get('status'),'ingest_elapsed_s':ing.get('elapsed_s'),
                   'ingest_budget_s':ing.get('budget_s'),'ingest_done':ing.get('ingest_done'),
                   'note':(d.get('note') or '')[:160]})
pk=dict(c2.execute("select * from ingest_checkpoint where market='UP' and rule_id='panel'").fetchone())
panel_live=c2.execute("select count(*) from research_panel where market='UP'").fetchone()[0]
c2.close()
research={
 'last_completed_run':{'run_key':last['run_key'],'started_at':last['started_at'],'finished_at':last['finished_at'],
   'n_tested':last['n_tested'],'n_passed':last['n_passed'],'n_rejected':last['n_rejected'],
   'n_dev_rows':last['n_dev_rows'],'n_panel_total':last['n_panel_total'],'watermark_ts':last['watermark_ts'],
   'watermark_kst':k(last['watermark_ts'])},
 'rounds_today':rounds,
 'panel':{'rows':panel_live,'checkpoint_last_bar_ts':pk['last_bar_ts'],'checkpoint_last_bar_kst':k(pk['last_bar_ts']),'updated_at':pk['updated_at']},
 'loaded_rows_since_last_eval':panel_live-int(last['n_panel_total']),
 'new_eval_completed':sum(int(r.get('tested') or 0) for r in rounds),
 'cause_class':'한도 소진·타임아웃 중단(적재 예산 초과) — DEV/HOLD 고정(재평가 대상 없음) 아님',
 'evidence':{'dev_fixed_case':'22:38:56 ROT_3454e494ad18 no_new_data · note DEV 입력 동일(151101행·b547489e4a5c7e89)',
             'stalled_case':'06:09:10 ROT_a496868287b1 ingest_partial · ingest 36.18s/34s · ingest_done=false · resume_at 1795696380(21:33)',
             'timeout_case':'06:38:58 ROT_f77656abd5e7 running → 06:39:23 heartbeat "timeout no-json" 57s'}
}
# 67 delay decomposition
c3=sqlite3.connect('file:'+str(P.RESEARCH_DB)+'?mode=ro',uri=True); c3.row_factory=sqlite3.Row
late=[dict(r) for r in c3.execute("select * from prod_signals where market='UP' and capture_class='late_observation'")]
c3.close()
def pm(s):
    try: return int(datetime.datetime.strptime(s,'%Y-%m-%dT%H:%M:%S%z').timestamp())
    except Exception: return None
dl=[r['decision_at']-r['bar_close_at'] for r in late if r.get('decision_at') and r.get('bar_close_at')]
rl=[pm(r['recorded_at'])-r['decision_at'] for r in late if pm(r.get('recorded_at')) and r.get('decision_at')]
shadow67={'n':len(late),'market':'UP','capture_class':'late_observation',
 'receipt_time_available':sum(1 for r in late if r.get('collector_received_at') or r.get('first_received_ts')),
 'event_time_available':sum(1 for r in late if r.get('event_at') or r.get('event_ts')),
 'decision_lag_sec':{'n':len(dl),'min':min(dl),'p50':st.median(dl),'max':max(dl)},
 'record_lag_sec':{'n':len(rl),'min':min(rl),'p50':st.median(rl),'max':max(rl)},
 'decomposition':{'수신 지연':'미확인 0/67 (collector_received_at 전부 NULL)','판단 지연':'67/67 — p50 41.4시간(재스캔 시점에야 판단)','기록 지연':'67/67 — p50 1초','급등 시작 시각':'8/67만 존재(나머지 미확인)'},
 'budget_days':sorted(set(str(r.get('budget_day')) for r in late))}
# mdd
cur=json.load(open('<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_gen3.json')).get('closed') or []
arch=[json.loads(l) for l in open('<WORKSPACE>/scheduled-actions/📊-업비트-전진검증-채점/state/forward_trades_closed_archive.jsonl') if l.strip()]
merged={}
for r in arch+cur: merged[r['id']]=r
late_arch=[r for r in arch if (r.get('archived_at') or '')>'2026-11-26T23:14']
cut=sorted(cur,key=lambda r:r['id'])[:max(0,600-len(late_arch))]+late_arch
mdd={'now':P._mdd_calc(cur),'window_2314':P._mdd_calc(cut),'full_history':P._mdd_calc(list(merged.values())),
 'counts':{'archive':len(arch),'current':len(cur),'archived_after_2314':len(late_arch)},
 'reproduction':{'same_model':True,'same_order':True,'same_capital_allocation':True,'difference':'거래 ID 창(600행 슬라이딩)',
   'window_2314_sum_pct':P._mdd_calc(cut)['sum_pct'],'note':'23:14 창 재구성 = n 587·합계 −72.932%p·3슬롯 7.842% (90차 값과 일치)'},
 'gate_proposal':{'indicator':'capital_mdd_3slot_pct (자본 대비 %)','sample':'아카이브 병합 고정 전체 + 독립 전진 별도','threshold_pct':25,
   'do_not_change':['동결 전략','발송 잠금(live_enabled=false)','승격 기준(성숙 200건·10블록)'],
   'effect_if_applied':'3슬롯 7.431% < 25% → drawdown_ok 탈락→통과로 뒤집힘. 적용 보류(승인 대기).'},
 'sensitivity_3slot_by_window':{'200':4.776,'400':4.796,'600':7.125,'full':P._mdd_calc(list(merged.values()))['slot3_mdd_pct']}}
de={'n_pairs':((stt.get('candidates') or {}).get('turnover_effect_vs_gap_le_0') or {}).get('n_pairs'),
    'delta_pp':((stt.get('candidates') or {}).get('turnover_effect_vs_gap_le_0') or {}).get('delta_pp'),
    'verdict':'우위 보류 — 8쌍·CI null(20쌍 미만), 판정 running'}
f_two={'report_0400_aggregate':{'entries':13,'matured':6,'mean_pct':-0.8689,'source':'daily_auto_preview_20261127.json(04:06 생성)·상태파일 04:05:30'},
 'telegram_summary_text':{'entries':13,'matured':0,'state':'미확정','note':'같은 회차 요약 문구만 0건 — 본문·백데이터와 불일치'},
 'state_file_0405_30':{'matured':6,'mean_pct':-0.8689},
 'current_0655':{'entries':16,'matured':6,'mean_pct':-0.8689,'sum_pct':-5.213,'win_rate':33.33},
 'promotion_gate_unchanged':{'matured_target':200,'min_blocks':10}}
d=json.load(open('evaluation_summaries/daily_dev_latest.json'))
out={'meta':{'kind':'gpt_91st_track_a','generated_at_kst':datetime.datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S'),
  'directives':['#19490 (gpt_91st_post04am_and_priority_20261127.md)','#19539 (추가 — UP 사전포착 병목)','#19588 (pickle_autonomous_research_principle_20261127.md)','#19680 (gpt_91st_daily_dev_integration_20261127.md)','#19732 (KR 스캔 누락 복구·04시 보완)'],
  'boundary':{'live_enabled':False,'approved_versions':0,'markets_enabled':'0/3','telegram_sent_this_work':0,'frozen_strategy_changed':0,'promotion_gate':'200건·10블록 불변'}},
 'task2_up_recovery':{'recovery':recovery,'fetch_log_fix_timing':fetchtiming,'public_ledger':{'upbit':'수집 로그 합계(SUM(fetch_log.candles_saved))·고유 행 수 미확인','kr':'원천 DB 고유 행 수(COUNT(*))','totals':'정의 혼합 표기 + forward_closed_label 분리','pushed_commits':['8a958c6','31df69a']}},
 'task2_research_eval':research,
 'task4_mdd':{'mdd':mdd,'DE':de,'F':f_two},
 'task5_evidence':{'root_cause':'daily_review_20261127.json 부재 → _latest_daily_review() 가 11-26 파일로 폴백','fix':'meta.cutoff_kst 기준 선택 + date_check + acceptance_split','published':{'report_date':'2026-11-27','generated_at_kst':'2026-11-27 04:06:06','message_id':'991','evidence_date_match':True,'periodic_report_accepted':1,'live_recommendation_accepted':0,'terminal_received':'미확인','user_read':'미확인'},'resend':False},
 'priority1_arms':{'facts':facts,'signals_all':all_rows,'signals_shown':pick},
 'priority2_report_blocks':['daily_dev_91','coverage_91','funnel_91','up_research_91','autonomy_91','mdd_gate_91'],
 'add19539':{'shadow67':shadow67,'public_vs_f':{'public_research_shadow':'knowledge.db:prod_signals capture_class=prospective_early_capture 만','F':'shadow_early_capture.jsonl 사전등록 실험','rule':'합산 금지'}},
 'add19588_autonomy':P._jl(P.AUTONOMY_LOG),
 'add19680_daily_dev':d,
 'add19732_coverage':{'universe':P.universe_counts(),'kr_recovery_file':{'path':'research/evaluation_summaries/kr_scan_recovery_latest.json','exists':(P.WS/'research/evaluation_summaries/kr_scan_recovery_latest.json').exists()}},
 'code_changes':{'files':['research/p91_blocks.py(신규)','research/daily_report_generator.py','research/github_audit_summary.py','research/collab_ledger.py'],
   'backups':'research/backups_91st/*.pre_p91_*',
   'preview':{'md':'research/reports/preview_20261127_0400_p91.md','json':'research/evaluation_summaries/preview_20261127_0400_p91.json','lines':715,'failure_lines':0},
   'sha16':{f:hashlib.sha256(open(f,'rb').read()).hexdigest()[:16] for f in ('p91_blocks.py','daily_report_generator.py','github_audit_summary.py','collab_ledger.py')}},
 'telegram_policy_check':{'policy':'자격 추천·중대 변경/철회·중대 장애/복구·04시 보고만 즉시 · 개별 모의체결/30분 요약은 내부 원장',
   'observed':{'today_periodic_messages':6,'today_message_ids':'992~997','yesterday_periodic_messages':36,'source':'📈-업비트-모의투자-분석/state/telegram_delivery.jsonl'},
   'status':'불일치 — 적용 보류(사용자 승인 필요). 끄려면 pending_report 를 absorbed 로 넘기고 quiet 처리(4줄) 필요: 그냥 안 보내면 fired 로 남아 매 30분 AI가 깨어난다.'},
 'open_items':['게이트 MDD 산식 적용 승인(탈락→통과 뒤집힘)','UP 연구 ingest 예산·청크 재배분(적재 정체)','30분 정기 텔레그램 정책 정합(사용자 승인)','8,941봉 출처 미확인','F 저장소 mfe 필드 부재(상승률 오차 계산 불가)']}
json.dump(out, open('evaluation_summaries/gpt_91st_track_a_20261127.json','w'), ensure_ascii=False, indent=1)
print('written', len(json.dumps(out,ensure_ascii=False)))
print(json.dumps(facts['GEN3'],ensure_ascii=False)[:300])
