import time,os
t0=time.time()
with open(r'<WORKSPACE>/research/.p55_followup_a/resident_probe/hb_stage.log','a') as f: f.write(f'start {os.getpid()} {time.time():.1f}\n')
while time.time()-t0<20:
    with open(r'<WORKSPACE>/research/.p55_followup_a/resident_probe/hb_stage.log','a') as f: f.write(f'beat {os.getpid()} {time.time():.1f}\n')
    time.sleep(1)
