import time,os
t0=time.time()
with open(r'<WORKSPACE>/research/.p55_followup_a/resident_probe/hb_decisive.log','a') as f: f.write('start %d %.1f\n'%(os.getpid(),time.time()))
while time.time()-t0<120:
    with open(r'<WORKSPACE>/research/.p55_followup_a/resident_probe/hb_decisive.log','a') as f: f.write('beat %d %.1f\n'%(os.getpid(),time.time()))
    time.sleep(2)
with open(r'<WORKSPACE>/research/.p55_followup_a/resident_probe/hb_decisive.log','a') as f: f.write('end %d %.1f\n'%(os.getpid(),time.time()))
