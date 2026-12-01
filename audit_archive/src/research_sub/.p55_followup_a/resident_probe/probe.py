import os,time,sys
p=r"<WORKSPACE>/research/.p55_followup_a/resident_probe/heartbeat.log"
t0=time.time()
with open(p,"a") as f: f.write(f"start {os.getpid()} {time.time():.1f}\n")
while time.time()-t0 < 240:
    with open(p,"a") as f: f.write(f"beat {os.getpid()} {time.time():.1f}\n")
    time.sleep(2)
with open(p,"a") as f: f.write(f"end {os.getpid()} {time.time():.1f}\n")
