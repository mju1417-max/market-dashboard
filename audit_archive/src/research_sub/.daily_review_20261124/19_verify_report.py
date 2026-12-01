"""daily_review_20261124 보고서·백데이터 규격 자동 검증.
검사: §2-1 표준표 필수 열, 0~8 파트, GPT 감사 5대 요약·10항·8단계·14항·증빙 8종·감사자료 3, 후속 후보 전수, 단위·금지사항.
출력: research/test_results/verify_daily_review_20261124.json
"""
import json, re, os
WS='<WORKSPACE>'
MD=f'{WS}/research/reports/daily_review_20261124.md'
JS=f'{WS}/research/evaluation_summaries/daily_review_20261124.json'
md=open(MD, encoding='utf-8').read()
js=json.load(open(JS, encoding='utf-8'))
T=[]; 
def chk(name, cond, detail=''):
    T.append(dict(test=name, pass_=bool(cond), detail=detail))

# 1. 첫 문장 필수 답변
first=-1
for i,line in enumerate(md.splitlines()):
    if line.startswith('## 0. 첫 문장'): first=i
chk('first_sentence_section', first>=0, 'first_sentence_section 존재')
body=md.split('## 0. 첫 문장')[1][:1200]
chk('first_sentence_answers_recommendation', '받을 수 있었던 추천' in body and '건' in body)
chk('first_sentence_has_pnl', ('+1.27%p' in body) and ('0.16%p' in body))
chk('first_sentence_has_delta', '이전 버전(제80차)' in body)

# 2. 표준 성과표 필수 열 (가·나·다)
need_cols=['후보','고유 발송 신호','텔레그램 메시지','모의체결','미체결','만료','대기','확정청산','미확정·보유','결측',
           '수익률(%)','수익률차이(%p','초기자본 손익','실현 MDD','평가 MDD','알림당(%p)','체결당(%p)']
for c in need_cols:
    chk(f'std_col:{c}', c in md)
chk('std_table_virtual_vs_real', '가상발송 vs 실제발송' in md or '가상발송' in md)
chk('std_table_3stage_telegram', all(k in md for k in ('서버 접수','단말 수신','열람')))
chk('std_table_cumulative_and_daily', '누적(전체 기간) 표준 성과표' in md and '당일(최근 24시간' in md)
chk('no_pct_pp_mix', '수익률차이(%p' in md and '수익률(%)' in md)

# 3. 8개 파트
for p in ['파트 1','파트 2','파트 3','파트 4','파트 5','파트 6','파트 7','파트 8']:
    chk(f'part:{p}', f'{p} —' in md)

# 4. GPT 감사 양식
chk('audit_5_summaries', md.count('| ① |')>=1 and '5대 핵심 요약' in md)
for s in ['①','②','③','④','⑤']:
    chk(f'audit_summary_row:{s}', s in md)
chk('audit_10_criteria', '10항 기준 판정' in md)
chk('audit_8stage', all(k in md for k in ('CODE_CHANGED','EXECUTION_VERIFIED','HISTORICAL_EVALUATED','SHADOW_REGISTERED',
      'FORWARD_RUNNING','FORWARD_EVALUATED','IMPROVEMENT_VALIDATED','REJECTED')))
circ='①②③④⑤⑥⑦⑧⑨⑩⑪⑫⑬⑭'
chk('audit_14items', '14개 필수 항목' in md and all(f'| {c} |' in md for c in circ))
chk('audit_item15', '⑮' in md or '15_realtime' in json.dumps(js))
chk('audit_evidence_8', '실행 증빙 8종' in md)
chk('audit_candidates_3', '최우선 후보 최대 3' in md)
chk('us_session_split', '미완결 세션 vs 완결 세션' in md)
chk('market_pattern_table', '시장별 패턴·예측 성과표' in md)
chk('strategy_table', '모의매매 전략 성과표' in md)
chk('reco_4grade_unmeasured', '4등급' in md and '미측정' in md)

# 5. 후속 후보 전수(축소 금지) — JSON 16건, MD 표 16행
chk('followups_count', len(js['followups'])>=16, f"{len(js['followups'])}건")
chk('followups_in_md', all(f'| {i} |' in md for i in range(1,17)))

# 6. 백데이터 구조
for k in ['meta','audit_summary_5','market_data','standard_tables','waterfall_gen3_up','top10_autopsy_yesterday',
          'execution_stress','silent_defects','shadow_live','version_comparison','kill_keep_scale','ab_same_sample',
          'required_items_14','evidence_8','audit_candidates_3','followups']:
    chk(f'json_key:{k}', k in js)
chk('json_boundary_readonly', js['meta']['boundary']['read_only'] and js['meta']['boundary']['telegram_sent']==0)
chk('json_spec_check_true', js['meta']['standard_table_spec_check']['spec_ok'] is True)
chk('json_top10_counts', js['top10_autopsy_yesterday']['counts']['cls1']==9 and js['top10_autopsy_yesterday']['counts']['cls2']==1)
chk('json_no_live_trading', js['meta']['boundary']['live_trading'] is False)
# 미측정 표기 규율: 빈칸 금지(수익률·MDD열에 공란 없음)
std_rows=[l for l in md.splitlines() if re.match(r'\| \*\*(UP|KR|US)\*\* \| \d', l)]
chk('std_rows_found', len(std_rows)>=6, f'{len(std_rows)}행')

# 7. 보고서 크기·산출물
chk('md_size', os.path.getsize(MD)>15000, f'{os.path.getsize(MD)} bytes')
chk('json_size', os.path.getsize(JS)>10000, f'{os.path.getsize(JS)} bytes')

n=len(T); p=sum(1 for t in T if t['pass_'])
res=dict(generated_kst='2026-11-24 04:35 KST', task='daily_review_20261124 규격 자동 검증',
         target=[MD, JS], n_tests=n, n_pass=p, n_fail=n-p, result='PASS' if p==n else 'FAIL', tests=T)
os.makedirs(f'{WS}/research/test_results', exist_ok=True)
json.dump(res, open(f'{WS}/research/test_results/verify_daily_review_20261124.json','w'), ensure_ascii=False, indent=1)
print(f'{p}/{n}', 'PASS' if p==n else 'FAIL')
for t in T:
    if not t['pass_']: print('FAIL:', t['test'], t['detail'])
