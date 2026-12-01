import importlib.util, sys
from pathlib import Path
spec = importlib.util.spec_from_file_location('p55_fixed_proc', '<WORKSPACE>/research/.p68_track_a/p55_runner_fixed.py')
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
m.DIAG = Path('<WORKSPACE>/research/.p68_track_a/kill/diag')
sys.argv = ['p55_runner_fixed'] + sys.argv[1:]
raise SystemExit(m.main())
