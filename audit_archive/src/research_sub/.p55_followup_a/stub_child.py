import sys, time, os
d = os.path.dirname(os.path.abspath(__file__))
n = int(time.time()*1000) % 100000
with open(os.path.join(d, "stub_runs.log"), "a") as f:
    f.write(f"start {n} {time.strftime('%H:%M:%S')}\n")
time.sleep(float(sys.argv[1]) if len(sys.argv) > 1 else 1.0)
with open(os.path.join(d, "stub_runs.log"), "a") as f:
    f.write(f"exit {n} {time.strftime('%H:%M:%S')}\n")
sys.exit(7)
