import json, numpy as np, statistics as st
from pathlib import Path
D=Path("data"); R=Path("<WORKSPACE>/research")
a1=json.loads((D/"analysis1.json").read_text()); a2=json.loads((D/"analysis2.json").read_text())
a3=json.loads((D/"analysis3.json").read_text()); a4=json.loads((D/"analysis4.json").read_text())
reg=json.loads((D/"reg.json").read_text()); lt=json.loads((D/"live_analysis2.json").read_text())
pt=json.loads((D/"premium_test.json").read_text()); uni=json.loads((D/"universe.json").read_text())
ob=json.loads((D/"orderbook_snapshot.json").read_text())
ps=a1["per_symbol"]
prem=[p["ecb_prem"] for p in ps]
out={
 "meta":{"pilot":"P103 외부 선행 정보원 타당성 파일럿","generated_kst":"2026-11-28T16:30:00+09:00",
   "window":uni["start"]+" ~ "+uni["end"],"days":3.0,"n_symbols":len(ps),
   "sandbox_egress":"AWS EC2 us-west-2 (Oregon, US) 44.250.37.162 — 한국 아님",
   "scope":"읽기 전용·외부 시세 조회만. 기존 운영 파이프라인·DB·원장·예약 무변경",
   "scripts":["collect_crypto2.py","snapshot_ob.py","analyze.py","analyze2.py","analyze3.py","analyze4.py","live_capture2.py","analyze_live2.py","premium_test.py","taker.py"]},
 "access":{
   "api.upbit.com":{"ok":True,"note":"/v1/market/all,/ticker,/orderbook,/candles/minutes/1,/trades/ticks 모두 200"},
   "api.binance.com":{"ok":False,"http":451,"note":"미국 IP 지역차단"},
   "data-api.binance.vision":{"ok":True,"note":"/api/v3/klines,depth,aggTrades,ticker/24hr,time 모두 200 (REST 신규연결 0.40~0.41초)"},
   "fapi.binance.com":{"ok":False,"http":451,"note":"선물 펀딩비·미결제약정·계정비율 접근 불가"},
   "ws_upbit":{"ok":True,"url":"wss://api.upbit.com/websocket/v1","note":"type=trade 정상. 'format':'SIMPLE'은 무응답(회피)"},
   "ws_binance":{"ok":True,"url":"wss://data-stream.binance.vision/stream","note":"@trade 정상"},
   "krx":{"ok":False,"http":403,"note":"data.krx.co.kr getJsonData 403(해외 IP 차단), kind.krx.co.kr 403, www.krx.co.kr 200"},
   "naver":{"ok":True,"note":"m.stock.naver.com api, api.stock.naver.com chart, polling.finance.naver.com 정상 / Daum 403"},
   "yahoo":{"ok":True,"note":"query1 chart 200(브라우저 UA 필요, 기본 UA는 429) / v7 quote 401 / options 401"},
   "nasdaq_api":{"ok":True,"note":"api.nasdaq.com/api/quote/{sym}/info,chart 200(지연)"},
   "stooq":{"ok":False,"note":"JS 챌린지"}},
 "latency_ms":{
   "rest_new_conn":{"upbit_ticker_p50":380.9,"upbit_candle_p50":367.8,"upbit_orderbook_all":1110.0,
     "binance_ticker_p50":408.1,"binance_kline_p50":402.6,"binance_depth_p50":404.4},
   "rest_keepalive_note":"운영 check.sh 실측 keep-alive 0.13초(신규 0.63초)",
   "ws_recv_minus_exchange":{"binance_p50":38.0,"binance_p90":41.0,"upbit_p50":116.0,"upbit_p90":136.0,
     "note":"로컬시계-거래소 이벤트시각. 두 값의 차이(78ms)가 시계오차 상쇄된 상대 지연"},
   "clock_note":"로컬-바이낸스 서버시각 1회 측정 543ms(왕복 포함) → 시계 오차 수백 ms 가능, 절대값 아닌 상대값으로 해석"},
 "lead_lag_1m":{
   "corr_lag":a1["lag_corr"],
   "corr_lag0_per_symbol_median":a4["corr_lag0_median"],
   "beta_bn_to_up_median":a4["beta_bn_to_up"]["median"],
   "regression_per_symbol_median":{k:reg[k] for k in ("bn_lag0","bn_lag1","bn_lag2","up_lag0","up_lag1")},
   "bn_lag1_t_stat":reg["bn_lag1_t"],"up_lag1_t_stat":reg["up_lag1_t"],
   "transmission_3min":{"bn_shock_1pct":{"n":2117,"median":0.886,"mean":0.803,"p25":0.617,"p75":1.055},
                        "bn_shock_2pct":{"n":388,"median":0.906,"mean":0.815},
                        "note":"업비트 3분 수익률 / 바이낸스 3분 수익률. 같은 3분 창 안에서 이미 89% 전이"},
   "next_minute_gap_ratio_median":0.0,
   "interpretation":"동시(같은 분) 전이 0.74, 다음 분 전이 0.15, 2분 뒤 0.006. 방향은 바이낸스→업비트(역방향 0.064). 그러나 잔여 전이는 15bp 수준"},
 "shock_study_baseline_adjusted":{k:v for k,v in a2["studies"].items()},
 "baseline_fwd_pct":a2["baseline_fwd_pct"],
 "unpriced_shock":a3["unpriced_shock"],
 "market_neutral":{k:a4[k] for k in ("market_neutral_bn_up_1pct","market_neutral_bn_up_2pct","market_neutral_bn_dn_1pct")},
 "live_tick":{
   "captures":lt["files"],"duration_s":470,"n_records":lt["n_rec"],"n_bn_events":lt["n_events"],
   "recv_minus_exch_ms":lt["recv_minus_exch_ms"],
   "reflected_fraction_of_bn_move":lt["reflected_fraction_of_bn_move"],
   "first_gap_s":lt["first_gap_s"],
   "ws_throughput":{"upbit_trade_all302":"30.0 msg/s · 13.3 KB/s","upbit_orderbook_all302":"248.3 msg/s · 669.1 KB/s",
                    "upbit_trade_top50":"10.6 msg/s · 4.7 KB/s"},
   "note":"업비트 체결 빈도가 낮아(BTC 0.66건/초, ETH 0.35건/초) 체결단위 도달시간은 잡음이 큼. 첫 체결 도달 중앙 0.23초, 반영비율 중앙 0(이미 이동한 경우 22.7%)"},
 "cost":{**a2["spread_bp"],"top30":a2["spread_bp_top30"],
   "roundtrip_pct":0.34,"roundtrip_formula":"업비트 스프레드 중앙 24bp + 수수료 0.05%×2 = 0.34%"},
 "premium":{
   "ecb_usdkrw":a2["spread_bp"]["fx_ecb"],"usdtkrw_market_median":a2["spread_bp"]["usdtkrw_median"],
   "usdt_premium_pct":round((a2["spread_bp"]["usdtkrw_median"]/a2["spread_bp"]["fx_ecb"]-1)*100,2),
   "ecb_based_premium_pct":{"median":round(st.median(prem)*100,3),"p10":round(sorted(prem)[len(prem)//10]*100,3),
     "p90":round(sorted(prem)[int(len(prem)*0.9)]*100,3),"max":round(max(prem)*100,3),
     "max_symbol":max(ps,key=lambda x:x["ecb_prem"])["market"]},
   "coin_specific_premium_pct":{"median":round(st.median([p["prem_med"] for p in ps])*100,4),
     "p90":round(sorted([p["prem_med"] for p in ps])[int(len(ps)*0.9)]*100,4)},
   "dp1h_fwd60":a2["premium_dp_fwd60"],"corr_dp_fwd":a2["premium_corr_dp_fwd"],
   "rolling_z_test":pt},
 "taker_imbalance":{"corr_z_tbr_fwd1m":0.0599,"corr_fwd3m":0.0381,"corr_fwd5m":0.0273,
   "z_gt_1.5_t1_pct":0.0219,"z_lt_-1.5_t1_pct":-0.016,"n_events":2709},
 "micro_feasibility":{
   "current_5m":{"run_elapsed_ms_median":14010,"max":17610,"runs":227,"markets_orderbook":302,"tick_symbols":100,
     "tick_fail_total":9,"budget_hit_runs":2,
     "bucket_gaps_gt_330s":46,"max_gap_s":960,"max_gap":"11-28 08:25→08:41","gap_0900":"11-28 09:00→09:11(660초)",
     "rows_per_day_est":66000,"db_bytes_per_row":46,"db_size_now":"3.08MB(67,044행·5분 302마켓)"},
   "api_load":{"orderbook_all_markets":{"time_s":1.11,"size_mb":0.82,"calls":1},
     "orderbook_30chunk_median_s":0.6,"ticks_100_symbols_sequential_s":50,"ticks_rate_safe_rps":5,"ticks_429_at":"6동시/100건 버스트",
     "ws_trade_all":{"msg_s":30.0,"kb_s":13.3},"ws_orderbook_all":{"msg_s":248.3,"kb_s":669.1}},
   "projection":{"1min_rows_per_day":302*1440,"1min_mib_per_day":round(302*1440*46/1048576,1),
     "30s_rows_per_day":302*2880,"30s_mib_per_day":round(302*2880*46/1048576,1),
     "512mib_full_at_1min_days":round(512*1024*1024/(302*1440*46))},
   "verdict":"orderbook 1회/분은 가볍고(1.1초), 체결은 REST 100종목 순차 50초로 60초 상한에서 1분 주기 불가. WS(전 마켓 trade 30msg/s)로 대체하면 1분 창 전체 수집 가능하나 60초 단명 프로세스라 상주 불가. 09:00 리셋 공백 11분은 스케줄 구조 문제."},
 "kr_sources":{
   "ok":[{"src":"api.stock.naver.com/chart/domestic/item/{code}/minute","data":"1분 OHLCV","measured":"1일 97.9KB·0.97초"},
         {"src":"m.stock.naver.com/api/stock/{code}/trend","data":"투자자별 매매동향(일별·T+1): 외국인/기관/개인 순매수·외국인 보유율","measured":"0.5초·3.5KB"}],
   "blocked":[{"what":"장중 외국인·기관 잠정 순매수","why":"네이버 404(전용 API 없음), KRX 403(해외 IP)"},
              {"what":"프로그램 매매(장중)","why":"data.krx.co.kr 403, kind.krx.co.kr 403"},
              {"what":"호가잔량/호가","why":"네이버 실시간 폴링 API는 현재가만, orderbook 엔드포인트 404, Daum 403"}],
   "verdict":"1분봉 밖 '수급'은 무료·해외IP 환경에서 장중 확보 불가. 일별 투자자 매매동향만 가능(다음날 확정)."},
 "us_sources":{
   "ok":[{"src":"query1.finance.yahoo.com/v8/finance/chart/{sym}?interval=1m&includePrePost=true",
          "data":"1분봉+프리마켓/애프터, 7일 5,486봉 349KB·0.17초, 20종목 5.3초 0실패, 전 종목 프리마켓 봉 포함"},
         {"src":"Yahoo ES=F/NQ=F/^VIX/KRW=X","data":"지수선물·VIX·환율 1분봉 200"},
         {"src":"api.nasdaq.com/api/quote/{sym}/info,chart","data":"지연 시세·개요 200"}],
   "blocked":[{"what":"옵션 체인","why":"Yahoo v7 options 401"},
              {"what":"실시간 여부","why":"휴장일이라 지연·실시간 구분 미확인"}],
   "verdict":"프리마켓 1분봉·선물·VIX까지 무료 확보 가능. 옵션은 미확보."},
 "verdict":{
   "q1_binance_leads_upbit":"선행은 있으나 실측 1분 이내로 소멸. 같은 3분 창 전이 0.89, 다음 분 잔여 15bp, 왕복비용 34bp → 비용 차감 후 음수. '미반영 급변'은 오히려 역행(30분 -0.42%).",
   "q2_dense_collection":"1분 스냅숏은 API상 가능(호가 1.1초/회), 그러나 60초 예산·5분 스케줄·09:00 리셋 11분 공백 때문에 무결점 1분은 불가. 30초는 REST 불가, WS 상주 필요.",
   "q3_kr_us":"KR 수급(장중) 불가·일별만 가능. US는 프리마켓 1분·선물·VIX 확보(옵션 제외).",
   "candidates":[{"id":"P103-A","name":"바이낸스 동시상승 확인 필터","evidence":"업비트 1분 +1% 급등 중 바이낸스 동시 +0.5%인 경우 t+60 -0.44% vs 미동반 -0.66%, 60분 내 +5% 도달 26.2% vs 20.6%(1.27배)","status":"전진검증 후보(단독 매매 불가, 기존 신호 필터)"},
                 {"id":"P103-B","name":"김프 롤링 z 회피/진입","evidence":"z≤-1.5 → t+60 +0.43%(중앙 +0.25%, 승률 55.4%, n=327), 대조군 낙폭반등 +0.31%","status":"HOLD(비용 후 CI 하한 음수)"},
                 {"id":"P103-C","name":"바이낸스 급등 추격 금지","evidence":"BN 3분 +2% → 업비트 t+60 -1.58%(t=-3.59)","status":"리스크 규칙으로 채택 후보"}],
   "rejected":["바이낸스→업비트 시차 매매(비용 후 음수)","테이커 매수불균형 단독 매매(+2bp)","KR 장중 수급 무료 소스"]}
}
(R/"evaluation_summaries").mkdir(parents=True,exist_ok=True)
p=R/"evaluation_summaries/p103_external_lead_sources_pilot_20261128.json"
p.write_text(json.dumps(out,ensure_ascii=False,indent=1))
print("wrote",p,p.stat().st_size)
