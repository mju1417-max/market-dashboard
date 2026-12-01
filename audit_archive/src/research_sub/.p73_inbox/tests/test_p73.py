"""Local independent tests. No external connections or operating databases used."""
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from p73_ops_preflight import (extract_sample, probe_collector_db,
                               validate_cutoff_asof, update_history, evaluate_12_runs)

KST=timezone(timedelta(hours=9))
NOW=datetime(2026,11,23,18,10,0,tzinfo=KST)

def sample(*, scan=278, candle_age=20, seed=True, now=NOW):
    return {'generated_at':now.isoformat(),
            'forward_tracks':[{'track':'UPBIT_GEN3','run_count':1234,
              'last_run_at':(now-timedelta(seconds=2)).isoformat(),
              'last_scan':{'universe':302,'scanned':scan,'truncated':False,
                           'day_seed':{'ok':seed}}}],
            'markets':{'upbit':{'candle_to':
              (now-timedelta(minutes=candle_age)).isoformat(),
              'collector_last_run_at':now.isoformat()}}}

def make_db(p, dt):
    with sqlite3.connect(p) as c:
        c.execute('CREATE TABLE candles_1m (ts_utc INTEGER, market TEXT)')
        c.execute('CREATE INDEX idx_ts ON candles_1m(ts_utc)')
        c.execute('INSERT INTO candles_1m VALUES (?,?)', (int(dt.timestamp()), 'KRW-BTC'))

class P73PreflightTests(unittest.TestCase):
    def test_cached_publisher_not_a_gen3_failure(self):
        s=extract_sample(sample(candle_age=35),now=NOW)
        self.assertTrue(s['ok'])
        self.assertEqual(s['collector_freshness']['verdict'],'UNVERIFIED')
        self.assertIn('published_candle_to_old_may_be_cached', s['warnings'])
    def test_actual_fresh_db_beat_cached_export(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'c.db';make_db(p,NOW-timedelta(minutes=2))
            probe=probe_collector_db(p,now=NOW)
            self.assertEqual(probe['verdict'],'VERIFIED_FRESH')
            s=extract_sample(sample(candle_age=30),now=NOW,collector_probe=probe)
            self.assertTrue(s['ok'])
            self.assertEqual(s['collector_freshness']['verdict'],'VERIFIED_FRESH')
            self.assertIn('published_candle_to_old_may_be_cached',s['warnings'])
    def test_real_stale_db_not_hidden_by_fresh_export(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'c.db';make_db(p,NOW-timedelta(minutes=40))
            probe=probe_collector_db(p,now=NOW)
            self.assertEqual(probe['verdict'],'VERIFIED_STALE')
            s=extract_sample(sample(candle_age=4),now=NOW,collector_probe=probe)
            self.assertTrue(s['ok'])
            self.assertIn('actual_collector_db_stale',s['warnings'])
    def test_missing_db_unverified(self):
        with TemporaryDirectory() as d:
            x=probe_collector_db(Path(d)/'absent.db',now=NOW)
            self.assertEqual(x['verdict'],'UNVERIFIED')
    def test_missing_timestamp_column_unverified(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'c.db'
            with sqlite3.connect(p) as c:c.execute('CREATE TABLE candles_1m (value INTEGER)')
            x=probe_collector_db(p,now=NOW)
            self.assertEqual(x['verdict'],'UNVERIFIED')
    def test_gen3_failure_is_still_failure(self):
        s=extract_sample(sample(scan=0,seed=False),now=NOW)
        self.assertFalse(s['ok'])
        self.assertIn('day_seed_failed',s['errors'])
    def test_12_distinct_runs_with_cached_candles(self):
        with TemporaryDirectory() as d:
            hfile=Path(d)/'history.json'
            for i in range(12):
                t=NOW+timedelta(minutes=5*i)
                s=extract_sample(sample(candle_age=30,now=t),now=t)
                h=update_history(hfile,s)
            self.assertEqual(evaluate_12_runs(h)['verdict'],'PASS')
            self.assertEqual(len(h['samples']),12)
    def test_future_cutoff_detected_at_1338(self):
        t=datetime(2026,11,23,13,38,tzinfo=KST)
        v=validate_cutoff_asof(1795415400,asof=t)
        self.assertFalse(v['ok'])
        self.assertEqual(v['future_s'],112*60)
    def test_same_cutoff_valid_after_close(self):
        t=datetime(2026,11,23,17,38,tzinfo=KST)
        self.assertTrue(validate_cutoff_asof(1795415400,asof=t)['ok'])
    def test_stale_status_is_gen3_failure(self):
        s=extract_sample(sample(now=NOW-timedelta(minutes=40)),now=NOW)
        self.assertFalse(s['ok'])
        self.assertIn('status_stale_or_future',s['errors'])
    def test_naive_ts_utc_interpreted_as_utc(self):
        with TemporaryDirectory() as d:
            p=Path(d)/'c.db'
            with sqlite3.connect(p) as c:
                c.execute('CREATE TABLE candles_1m(ts_utc TEXT)')
                c.execute('INSERT INTO candles_1m VALUES (?)',((NOW-timedelta(minutes=1)).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S'),))
            self.assertEqual(probe_collector_db(p,now=NOW)['verdict'],'VERIFIED_FRESH')

if __name__=='__main__':unittest.main()
