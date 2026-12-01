#!/usr/bin/env python3
import json, numpy as np
P="<WORKSPACE>/research/.p114/"
def J(f): return json.load(open(P+f))
out={"report":"p114_kr_us_full_mining_and_maker_sim_20261129","generated_at":"2026-11-29","mode":"read-only (mode=ro)","ultimate_goal":
 "UP·KR·US 상승 전 매수·매도 시점 포착 → 비용 차감 후 순수익 반복 → 실전 성공률 100% 근접"}
# 1) 데이터 실측
out["data_audit"]={"brief_named_dbs":{
   "kr_1m.db":{"rows":1691232,"symbols":3123,"effective_days":"2026-11-25~11-27 (3거래일, 11-23/24는 431·410행)",
               "note":"11-27 15:42 분할 이후 라이브. '누적 169만 행'은 실질 3일치다."},
   "us_1m.db":{"rows":2471241,"symbols":2419,"effective_sessions":"2026-11-23~11-27 (11-26 추수감사절 휴장, 11-27 조기마감)",
               "note":"11-17~21은 66~97행 백필뿐."}},
 "extended_union":{
   "kr":{"files":["archive/kr_1m_full_20261110_20261123.db","archive/kr_1m_precutover_20261127T154207.db","kr_1m.db"],
         "rows":7724845,"symbols":3170,"days":"2026-11-11~11-27 (13거래일, 11-10 부분 제외)"},
   "us":{"files":["archive/us_1m_full_20261109_20261124.db","archive/us_1m_precutover_20261126T103000.db","us_1m.db"],
         "rows":7875529,"symbols":2448,"sessions":"2026-11-11~11-27 (12세션, 11-26 휴장·11-27 반장)"}},
 "census":J("census_merged.json"),
 "judgments":{"KR":{"strict_1m_runs":8479,"judgments":379844,"symbols":665,"coverage_vs_session_bars_pct":4.9},
              "US":{"strict_1m_runs":10693,"judgments":831739,"symbols":928,"coverage_vs_session_bars_pct":11.8}},
 "note":"'416만 행 전체'는 실제로는 KR 3거래일·US 5세션이다. 전반기/후반기 분할을 위해 11-10~11-27 스냅숏을 중복 제거해 합쳤고, 그래도 KR 13일·US 12세션이다."}
# 2) 평가 규격
out["protocol"]={"entry":"판단봉 t 종가 확정 → t+1 시가 진입","features":"t까지의 봉만",
 "exits":"TP 2·3·4·5·6% × SL 없음/2·3·4% × 보유 60·120분, 동시터치 손절 우선","cost":{"KR_pct":0.40,"KR_sensitivity":[0.24,0.40,0.60],
 "US_pct":"가격 기반: max(1센트, 5bp) 왕복 + 0.002% (중앙 0.234%)","US_sensitivity":[0.05,0.10,0.25]},
 "benchmark":"동일 분위(daykey) 전종목 평균 gross 차감 = 횡단면 초과수익",
 "execution":"FIFO 일 10건·3슬롯·종목 30분 쿨다운+120분 보유","ci":"일 블록·에피소드(같은 종목 2시간) 블록 부트스트랩 95%",
 "split":{"KR":{"dev":["11-11","11-12","11-13","11-16","11-17","11-18","11-19"],"oos":["11-20","11-23","11-24","11-25","11-26","11-27"]},
          "US":{"dev":["11-11","11-12","11-13","11-16","11-17","11-18"],"oos":["11-19","11-20","11-23","11-24","11-25","11-27"]}}}
# 3) 사건·예측
an={m:J(f"{m}_anatomy.json") for m in ["KR","US"]}
s1={m:J(f"{m}_stage1.json") for m in ["KR","US"]}
s2={m:J(f"{m}_stage2.json") for m in ["KR","US"]}
dd={m:J(f"{m}_deepdive.json") for m in ["KR","US"]}
mo={m:J(f"{m}_model.json") for m in ["KR","US"]}
out["events"]={m:{"base":s1[m]["base_oos"],"episodes":an[m]["episodes_oos"],
    "feature_gap":an[m]["feature_event_gap"][:12],"tod":an[m]["tod_oos"],
    "top_symbols":an[m]["event_top_symbols"],"path_all":an[m]["path_all_oos"]} for m in ["KR","US"]}
out["predictability"]={m:{"auc_event5_oos":s1[m]["feature_auc"][0]["auc_oos"],
    "model":{k:mo[m][k] for k in ["auc_oos","score_buckets"] if k in mo[m]},
    "model_ep_dedup":mo[m].get("score_buckets_ep_dedup")} for m in ["KR","US"]}
out["unconditional_exit_oos"]={m:{k:v for k,v in s1[m]["uncond_oos"].items() if k.endswith("_base")} for m in ["KR","US"]}
# 4) 규칙 발굴
out["rule_mining"]={m:{"single":s2[m]["single_summary"],"pair":s2[m]["pair_summary"],
    "single_top":s2[m]["single_top"][:12],"pair_top":s2[m]["pair_top"][:10]} for m in ["KR","US"]}
out["execution_deepdive"]={m:dd[m]["candidates"] for m in ["KR","US"]}
out["episode_collapse"]={"KR_oversold":{"signals":1586,"episodes":109},
    "US_highvol":{"signals":8827,"episodes":255},"US_dip3":{"signals":7635,"episodes":347},
    "US_model_top5pct":{"signals":24726,"episodes":1055},
    "note":"신호 수 → 독립 베팅 수(2시간 중복 제거)는 100~350/6일. 모델 상위 10건/일은 60건이지만 독립 베팅 4건."}
# 5) 불변성
out["invariance"]=J("invariance.json")
# 6) 메이커
out["maker"]={"hf_quotes":J("hf_quote_fill.json"),
  "signal_level":J("maker_sim.json"),
  "fifo_exec":J("maker_exec.json"),
  "score_ranked_exec":J("maker_score_exec.json"),
  "notes":["지정가 기준가=판단봉 종가(패시브), 체결=이후 1분봉 저가 터치(30분 창), 청산 TP 지정가/시간청산 테이커",
           "실측 호가 체결률: 60초 2.4%, 300초 11.6% (15초 스냅숏 142,242건·296종목)",
           "체결 후 5분 미드 변화 −54.2bp vs 미체결 +5.4bp → 역선택이 반스프레드(≈24bp)를 초과"]}
out["verdict"]={"candidate_passed":False,
  "criteria":"에피소드 중복 제거 95% CI 하한 > 0 AND 상위 3건·상위 5일 제외 후에도 양수",
  "KR":"0/1,134 단일규칙, 0/25 상위조합. 최선 OOS 규칙도 −0.33%/건",
  "US":"신호 단위 초과수익은 최대 +0.277%/건이나, 에피소드 중복 제거 시 +0.077% (CI −0.109~+0.251, 상위5일 제외 −2.21), 시장 초과 −0.064%",
  "maker":"지정가 전환은 시장가 대비 +0.4~0.7%p 개선되나 감시 후보 17종 모두 CI 0 포함; 실측 역선택으로 실제 개선은 더 작다",
  "next":"KR·US는 1분봉 OHLCV 단타 천장. 승격 후보 없음 → Shadow 등록 없음"}
json.dump(out,open("<WORKSPACE>/research/evaluation_summaries/p114_kr_us_full_mining_and_maker_sim_20261129.json","w"),ensure_ascii=False,indent=1,default=str)
print("ok", len(json.dumps(out)))
