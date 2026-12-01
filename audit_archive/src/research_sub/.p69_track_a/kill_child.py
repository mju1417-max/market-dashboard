import importlib.util, sys
spec = importlib.util.spec_from_file_location("p69_snap_child", sys.argv[1])
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
try:
    dst, sec = m._snapshot_bounded(sys.argv[2], sys.argv[3], float(sys.argv[4]))
    print("DONE", dst, sec, flush=True)
except BaseException as exc:
    print("ERR", type(exc).__name__, str(exc)[:200], flush=True)
