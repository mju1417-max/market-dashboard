import json,time,urllib.request
from datetime import datetime
from pathlib import Path
ST=Path("<WORKSPACE>/scheduled-actions/📈-업비트-모의투자-분석/state")
out=[]
t_end=time.time()+2700
while time.time()<t_end:
    row={"t":datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")}
    for k,f in (("S1","forward_trades.json"),("GEN2","forward_trades_gen2.json"),("GEN3","forward_trades_gen3.json")):
        try:
            d=json.loads((ST/f).read_text())
            row[k]=d.get("last_run_at"); row[k+"_run"]=d.get("run_count")
        except Exception as e: row[k]="err"
    try:
        hb=(ST/"check_heartbeat.log").read_text().strip().split("\n")[-1]
        row["hb"]=hb
    except Exception: row["hb"]=None
    out.append(row)
    Path("ledger_sample.json").write_text(json.dumps(out,ensure_ascii=False,indent=1))
    time.sleep(20)
print("done",len(out))
