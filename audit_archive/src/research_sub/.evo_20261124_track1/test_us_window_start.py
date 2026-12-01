#!/usr/bin/env python3
"""#1 check.sh 패치의 window_start() 단위 시험 — check.sh 안 파이썬 블록을 그대로 떼어 쓴다."""
import ast, json, os, re, sys
HERE=os.path.dirname(os.path.abspath(__file__))
src=open(os.path.join(HERE,'us_patch','check.sh'),encoding='utf-8').read()
code=re.search(r"python3 - <<'PY'\n(.*?)\nPY\n", src, re.S).group(1)
ast.parse(code)                                    # 전체 파이썬 블록 문법
ns={}
fnsrc=code[code.index("def window_start"):code.index("def parse_chart")]
exec("GAP_WINDOW_SEC=4*3600\nWIDE_BACKFILL_MAX_SEC=6*86400\n"+fnsrc, ns)
ws=ns["window_start"]; now=1795461774
cases=[("평소 5분 밀림", now-300, now-300-120),
       ("경계 4시간(종전 유지)", now-4*3600, now-4*3600),
       ("4시간+1초 밀림", now-4*3600-1, now-4*3600-1-120),
       ("5시간 밀림", now-5*3600, now-5*3600-120),
       ("3일 밀림", now-3*86400, now-3*86400-120),
       ("10일 밀림(6일 상한)", now-10*86400, now-6*86400)]
checks=[]
for name,last,exp in cases:
    got=ws(last,now); checks.append({"name":name,"ok":got==exp,"detail":"%d vs %d"%(got,exp)})
passed=sum(1 for c in checks if c["ok"])
for c in checks: print(("PASS " if c["ok"] else "FAIL ")+c["name"]+("" if c["ok"] else "  <- "+c["detail"]))
print("window_start: %d/%d PASS"%(passed,len(checks)))
out={"checks":checks,"passed":passed,"total":len(checks),"all_pass":passed==len(checks),
     "embedded_python_lines":len(code.splitlines())}
json.dump(out, open(os.path.join(HERE,'us_window_start_selftest.json'),'w'), ensure_ascii=False, indent=1)
sys.exit(0 if out["all_pass"] else 1)
