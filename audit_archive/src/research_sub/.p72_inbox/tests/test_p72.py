import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from p72_ops_preflight import extract_sample, update_history, evaluate_12_runs, read_prod_state
from p72_kr_universe_cache import (UniverseCacheError, read_verified_kr_cache,
                                    fingerprint, save_under_state_only)

KST = timezone(timedelta(hours=9))
BASE = datetime(2026, 11, 23, 17, 10, tzinfo=KST)


def status(idx=0, *, scanned=287, seed=True, age=5):
    now = BASE + timedelta(minutes=5*idx)
    return {'generated_at': now.isoformat(),
            'forward_tracks': [{'track':'UPBIT_GEN3',
                                'last_run_at': (now-timedelta(seconds=2)).isoformat(),
                                'last_scan':{'universe':302,'scanned':scanned,
                                             'day_seed':{'ok':seed},'truncated':False}}],
            'markets':{'upbit':{'candle_to': (now-timedelta(minutes=age)).isoformat()}}}


class P72Tests(unittest.TestCase):
    def test_01_success_one_run(self):
        self.assertTrue(extract_sample(status(), now=BASE)['ok'])

    def test_02_failure_zero(self):
        s = extract_sample(status(scanned=0, seed=False), now=BASE)
        self.assertFalse(s['ok'])
        self.assertIn('day_seed_failed', s['errors'])

    def test_03_collector_staleness(self):
        s = extract_sample(status(age=60), now=BASE)
        self.assertIn('collector_candle_stale_or_future', s['errors'])

    def test_04_history_idempotent(self):
        with TemporaryDirectory() as d:
            p = Path(d)/'history.json'
            s = extract_sample(status(), now=BASE)
            update_history(p, s)
            h = update_history(p, s)
            self.assertEqual(len(h['samples']), 1)

    def test_05_12_distinct_real_rounds(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'history.json'
            for i in range(12):
                now=BASE+timedelta(minutes=5*i)
                h=update_history(p, extract_sample(status(i), now=now))
            self.assertEqual(evaluate_12_runs(h)['verdict'], 'PASS')

    def test_06_one_failed_round_rejects(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'history.json'
            for i in range(12):
                h=update_history(p, extract_sample(status(i, scanned=20 if i==7 else 287),
                                                    now=BASE+timedelta(minutes=5*i)))
            self.assertEqual(evaluate_12_runs(h)['verdict'], 'FAIL')

    def test_07_12_but_stalled_rejects(self):
        h = {'samples': [extract_sample(status(i), now=BASE+timedelta(minutes=5*i)) for i in range(11)]}
        h['samples'].append(extract_sample(status(14), now=BASE+timedelta(minutes=70)))
        self.assertEqual(evaluate_12_runs(h)['verdict'], 'FAIL')

    def test_08_prod_sqlite_read_only(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'knowledge.db'
            with sqlite3.connect(p) as c:
                c.execute('CREATE TABLE prod_state(market TEXT, key TEXT, value TEXT)')
                c.execute('CREATE TABLE prod_runs(market TEXT, stage TEXT, status TEXT)')
                c.execute('INSERT INTO prod_state VALUES(?,?,?)',('GLOBAL','prod_markets','["UP","KR","US"]'))
                c.execute('INSERT INTO prod_runs VALUES(?,?,?)',('KR','rotate','error'))
            v=read_prod_state(p)
            self.assertTrue(v['up_enabled'])
            self.assertEqual(v['recent_prod_runs']['KR']['errors'],1)

    def test_09_read_kr_cache(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'state'/'prod_universe_KR.json'
            symbols=[f'{i:06d}' for i in range(1,151)]
            save_under_state_only(p, symbols, asof=BASE)
            obj=read_verified_kr_cache(p, now=BASE, expected_sha256=fingerprint(symbols))
            self.assertEqual(obj['n'],150)

    def test_10_reject_stale_cache(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'state'/'prod_universe_KR.json'
            save_under_state_only(p, [f'{i:06d}' for i in range(1,151)], asof=BASE-timedelta(days=2))
            with self.assertRaises(UniverseCacheError):
                read_verified_kr_cache(p, now=BASE)

    def test_11_reject_corrupt_hash(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'state'/'prod_universe_KR.json'
            save_under_state_only(p, [f'{i:06d}' for i in range(1,151)], asof=BASE)
            x=json.loads(p.read_text());x['symbols_sha256']='0'*64;p.write_text(json.dumps(x))
            with self.assertRaises(UniverseCacheError):
                read_verified_kr_cache(p, now=BASE)

    def test_12_reject_reports_write(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'reports'/'prod_universe_KR.json'
            with self.assertRaises(UniverseCacheError):
                save_under_state_only(p, ['000001'], asof=BASE)


if __name__=='__main__':
    unittest.main()
