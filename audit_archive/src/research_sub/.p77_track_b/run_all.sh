#!/bin/bash
# P77 트랙B 전 구간 실행(읽기 전용). 로그: out/logs/<stage>.log
set -u
cd <WORKSPACE>/research/.p77_track_b || exit 1
PY=<WORKSPACE>/.venv_research/bin/python
mkdir -p out/logs
for spec in "UP full" "KR_full" "US regular" "US extended"; do :; done
stage () {
  local name="$1"; shift
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] START $name :: $*" | tee -a out/logs/run_all.log
  "$@" 2>&1 | tee "out/logs/${name}.log" | tail -3
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] END $name (exit ${PIPESTATUS[0]})" | tee -a out/logs/run_all.log
}
case "${1:-all}" in
  UP)   stage scan_UP   $PY p77b_scan.py UP full
        stage an_UP     $PY p77b_analyze.py UP full
        stage st_UP     $PY p77b_strategy.py UP full
        stage why_UP    $PY p77b_why.py UP full ;;
  KR)   stage scan_KR   $PY p77b_scan.py KR full
        stage an_KR     $PY p77b_analyze.py KR full
        stage st_KR     $PY p77b_strategy.py KR full
        stage why_KR    $PY p77b_why.py KR full ;;
  USR)  stage scan_USR  $PY p77b_scan.py US regular
        stage an_USR    $PY p77b_analyze.py US regular
        stage st_USR    $PY p77b_strategy.py US regular
        stage why_USR   $PY p77b_why.py US regular ;;
  USE)  stage scan_USE  $PY p77b_scan.py US extended
        stage an_USE    $PY p77b_analyze.py US extended
        stage st_USE    $PY p77b_strategy.py US extended
        stage why_USE   $PY p77b_why.py US extended
        stage session   $PY p77b_us_session.py
        stage premarket $PY p77b_us_premarket.py ;;
esac
