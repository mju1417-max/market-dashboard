#!/usr/bin/env python3
"""Read-only GEN3/3-market operational preflight with a persistent 12-run ledger.

Does not edit running strategies, original SQLite DBs, schedules, or trading code.
Requires Python >=3.9, standard library only.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from typing import Any
from urllib.parse import quote
from urllib.request import Request, urlopen

KST = timezone(timedelta(hours=9))


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=KST)
    except ValueError:
        return None


def atomic_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                                         dir=path.parent, prefix='.' + path.name + '.',
                                         suffix='.tmp', delete=False) as f:
            tmp = Path(f.name)
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        tmp = None
        if hasattr(os, 'O_DIRECTORY'):
            fd = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        if tmp is not None:
            tmp.unlink(missing_ok=True)


def load_status(*, status_file: str | None, status_url: str | None) -> dict:
    if bool(status_file) == bool(status_url):
        raise ValueError('Supply exactly one of --status-file or --status-url')
    if status_url:
        if not status_url.startswith('https://'):
            raise ValueError('Only HTTPS status URLs are allowed')
        req = Request(status_url, headers={'User-Agent': 'GPT-P74-ReadOnly-Audit/1.0'})
        with urlopen(req, timeout=8) as r:
            raw = r.read(2_000_001)
            if len(raw) > 2_000_000:
                raise ValueError('Status response too large')
        data = json.loads(raw.decode('utf-8'))
    else:
        data = json.loads(Path(status_file).read_text(encoding='utf-8'))
    if not isinstance(data, dict):
        raise ValueError('Top-level status JSON must be an object')
    return data


def probe_collector_db(db_path: Path, *, now: datetime | None = None,
                       max_query_seconds: float = 2.5,
                       max_candle_age_s: int = 900) -> dict:
    """Read-only probe using the existing (market, ts_utc) covering index when present.

    Distinguishes newest *observed candle* from per-symbol collector completeness.
    Timeout / unindexed source => UNVERIFIED, never a fabricated stale verdict.
    """
    now = now or datetime.now(tz=KST)
    if not db_path.exists():
        return {'verdict': 'UNVERIFIED', 'reason': 'collector_database_not_found'}
    uri = 'file:' + quote(str(db_path.resolve()), safe='/') + '?mode=ro'
    c = None
    t0 = time.monotonic()
    try:
        c = sqlite3.connect(uri, uri=True, timeout=.75)
        c.execute('PRAGMA query_only=ON')
        c.set_progress_handler(lambda: 1 if time.monotonic()-t0 > max_query_seconds else 0, 250)
        cols = {r[1] for r in c.execute('PRAGMA table_info(candles_1m)')}
        ts_col = next((t for t in ('ts_utc','bar_ts','ts_kst') if t in cols), None)
        if not ts_col:
            return {'verdict': 'UNVERIFIED', 'reason': 'no_supported_timestamp_column',
                    'columns': sorted(cols)}

        def parse_bar(v):
            if isinstance(v, (int, float)):
                epoch = float(v)
                if epoch > 1e12: epoch /= 1000
                return datetime.fromtimestamp(epoch, tz=timezone.utc)
            if ts_col == 'ts_utc':
                d = datetime.fromisoformat(str(v).replace('Z', '+00:00'))
                return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
            return parse_time(str(v))

        # SQLite's PK index often starts (market, ts_utc). A global
        # SELECT MAX(ts_utc) cannot use its leading column efficiently.
        # The grouped form was measured 0.24s vs 23.3s cold by Pickle P73.
        group_index = None
        if 'market' in cols:
            for seq, idx_name, *_ in c.execute('PRAGMA index_list(candles_1m)'):
                escaped = str(idx_name).replace("'", "''")
                ix = [r[2] for r in c.execute(f"PRAGMA index_xinfo('{escaped}')") if r[5] == 1]
                if ix[:2] == ['market', ts_col]:
                    group_index = idx_name
                    break
        if group_index:
            rows = c.execute(f'SELECT market, MAX({ts_col}) '
                             'FROM candles_1m GROUP BY market').fetchall()
            if not rows:
                return {'verdict':'UNVERIFIED', 'reason':'collector_database_empty'}
            ts_values = [parse_bar(v) for _,v in rows if v is not None]
            latest = max(ts_values) if ts_values else None
            ages = [(now - v).total_seconds() for v in ts_values]
            fresh = sum(-120 <= age <= max_candle_age_s for age in ages)
            market_counts = {'market_rows': len(rows), 'fresh_observed_bar_markets': fresh,
                             'stale_or_future_bar_markets': len(rows)-fresh,
                             'note':'Observed candle age is NOT a per-symbol receipt or collector completeness proof'}
            method = 'indexed_group_by_market'
        else:
            latest_raw = c.execute('SELECT MAX(' + ts_col + ') FROM candles_1m').fetchone()[0]
            latest = parse_bar(latest_raw) if latest_raw is not None else None
            market_counts = {'note':'No (market,timestamp) index: global fallback may be slow'}
            method = 'global_max_fallback'
        if latest is None:
            return {'verdict':'UNVERIFIED','reason':'collector_database_empty'}
        age = (now-latest).total_seconds()
        verdict = 'VERIFIED_FRESH' if -120 <= age <= max_candle_age_s else 'VERIFIED_STALE'
        return {'verdict':verdict, 'column':ts_col, 'age_s':round(age,1),
                'latest_candle':latest.isoformat(),
                'elapsed_s':round(time.monotonic()-t0,3),
                'source':'sqlite_mode_ro', 'query_method':method,
                'index_used':group_index, 'coverage':market_counts}
    except (sqlite3.Error, OSError, OverflowError, ValueError, TypeError) as e:
        return {'verdict':'UNVERIFIED','reason':type(e).__name__+': '+str(e),
                'elapsed_s':round(time.monotonic()-t0,3)}
    finally:
        if c is not None:
            c.close()


def validate_cutoff_asof(cutoff_epoch: int, *, asof: datetime) -> dict:
    """Validate the *historically observed* cutoff, not a later audit's present-day cutoff."""
    cutoff = datetime.fromtimestamp(int(cutoff_epoch),tz=timezone.utc)
    future_s = (cutoff - asof).total_seconds()
    return {'ok':future_s <= 0, 'cutoff_kst':cutoff.astimezone(KST).isoformat(),
            'observed_at':asof.isoformat(), 'future_s':future_s}


def extract_sample(status: dict, *, now: datetime | None = None,
                   min_scan_ratio: float = .90,
                   max_status_age_s: int = 900,
                   max_candle_age_s: int = 900,
                   collector_probe: dict | None = None) -> dict:
    """GEN3 scan health and collector freshness are independent dimensions.

    Exported status.json candle_to is a 30-minute cached count snapshot. It must
    not be used as proof of the latest DB candle or as a GEN3 failure condition.
    """
    now = now or datetime.now(tz=KST)
    at = parse_time(status.get('generated_at'))
    tracks = status.get('forward_tracks') or []
    gen3 = next((x for x in tracks if isinstance(x,dict)
                 and x.get('track') == 'UPBIT_GEN3'),None)
    errors, warnings = [], []
    if gen3 is None:
        return {'ok':False, 'errors':['missing_GEN3_track'], 'run_id':None,
                'at':status.get('generated_at'),
                'collector_freshness':{'verdict':'UNVERIFIED','reason':'no_gen3_track'}}
    scan = gen3.get('last_scan') or {}
    seed = scan.get('day_seed') or {}
    scanned = int(scan.get('scanned') or 0)
    universe = int(scan.get('universe') or 0)
    ratio = scanned/universe if universe>0 else 0.
    run_at = gen3.get('last_run_at')
    run_dt = parse_time(run_at)
    if not run_dt: errors.append('missing_GEN3_run_timestamp')
    elif (now-run_dt).total_seconds() > max_status_age_s:
        errors.append('GEN3_run_stale')
    if seed.get('ok') is not True: errors.append('day_seed_failed')
    if universe==0: errors.append('universe_zero')
    if ratio < min_scan_ratio: errors.append('scan_ratio_below_threshold')
    if scan.get('truncated') is True: errors.append('scan_truncated')
    if not at: errors.append('invalid_status_timestamp')
    else:
        age=(now-at).total_seconds()
        if age>max_status_age_s or age < -120: errors.append('status_stale_or_future')

    upbit=(status.get('markets') or {}).get('upbit') or {}
    candle_to=upbit.get('candle_to')
    candle_dt=parse_time(candle_to)
    pub_lag=(at-candle_dt).total_seconds() if at and candle_dt else None
    if collector_probe is not None:
        quality=dict(collector_probe)
        if quality.get('verdict')=='VERIFIED_STALE':
            warnings.append('actual_collector_db_stale')
        elif quality.get('verdict')!='VERIFIED_FRESH':
            warnings.append('collector_db_unverified')
    else:
        quality={'verdict':'UNVERIFIED','source':'status_json_cached_candle_to',
                 'reason':'publisher_caches_bars_count_up_to_30_minutes'}
    if candle_dt is None:
        warnings.append('published_candle_timestamp_missing')
    elif pub_lag is not None and pub_lag > max_candle_age_s:
        warnings.append('published_candle_to_old_may_be_cached')
    if pub_lag is not None:
        quality['published_candle_lag_s']=round(pub_lag,1)
    return {'ok':not errors,'errors':errors,'warnings':warnings,
            'collector_freshness':quality, 'at':status.get('generated_at'),
            'run_id':run_at,'run_count':gen3.get('run_count'),
            'seed_ok':seed.get('ok'),'seed_reason':seed.get('reason'),
            'scanned':scanned,'universe':universe,'scan_ratio':round(ratio,6),
            'truncated':scan.get('truncated'),'new_signals':scan.get('new_signals'),
            'candle_to':candle_to}

def update_history(path: Path, sample: dict, limit: int = 144) -> dict:
    history = {'schema': 1, 'samples': []}
    if path.exists():
        history = json.loads(path.read_text(encoding='utf-8'))
        if history.get('schema') != 1 or not isinstance(history.get('samples'), list):
            raise ValueError('Invalid existing history schema')
    # A published JSON fetched many times must NOT count as many independent scans.
    by_run = {s.get('run_id'): s for s in history['samples'] if s.get('run_id')}
    if sample.get('run_id'):
        by_run[sample['run_id']] = sample
    history['samples'] = sorted(by_run.values(), key=lambda x: parse_time(x['run_id']))[-limit:]
    atomic_json(path, history)
    return history


def evaluate_12_runs(history: dict, *, minimum: int = 12,
                     max_gap_s: int = 900) -> dict:
    samples = history.get('samples', [])[-minimum:]
    if len(samples) < minimum:
        return {'verdict': 'INSUFFICIENT', 'distinct_runs': len(samples),
                'required': minimum, 'pass_runs': sum(bool(s['ok']) for s in samples)}
    times = [parse_time(s['run_id']) for s in samples]
    gaps = [(b - a).total_seconds() for a, b in zip(times, times[1:])]
    if any(g <= 0 or g > max_gap_s for g in gaps):
        return {'verdict': 'FAIL', 'reason': 'nonconsecutive_or_stalled_runs',
                'distinct_runs': len(samples), 'max_observed_gap_s': max(gaps)}
    bad = [s for s in samples if not s['ok']]
    return {'verdict': 'FAIL' if bad else 'PASS',
            'distinct_runs': len(samples), 'pass_runs': len(samples) - len(bad),
            'failed_runs': [{'at': x['run_id'], 'errors': x['errors']} for x in bad],
            'scan_ratio_min': min(x['scan_ratio'] for x in samples),
            'scan_ratio_avg': round(sum(x['scan_ratio'] for x in samples) / len(samples), 4)}


def read_prod_state(db_path: Path) -> dict:
    """Never opens the live knowledge.db in read-write/immutable mode."""
    if not db_path.exists():
        return {'available': False, 'error': 'database_file_missing'}
    uri = 'file:' + quote(str(db_path.resolve()), safe='/') + '?mode=ro'
    try:
        c = sqlite3.connect(uri, uri=True, timeout=2)
        try:
            c.execute('PRAGMA query_only=ON')
            rows = c.execute("SELECT value FROM prod_state WHERE market='GLOBAL' AND key='prod_markets'").fetchall()
            if len(rows) != 1:
                return {'available': True, 'up_enabled': False,
                        'error': 'prod_markets_row_missing_or_duplicated'}
            markets = json.loads(rows[0][0])
            result = {'available': True, 'markets': markets,
                      'up_enabled': isinstance(markets, list) and all(m in markets for m in ('UP','KR','US'))}
            fields = {r[1] for r in c.execute('PRAGMA table_info(prod_runs)')}
            if {'market', 'stage', 'status'}.issubset(fields):
                result['recent_prod_runs'] = {}
                for market in ('UP','KR','US'):
                    rows = c.execute('SELECT stage,status FROM prod_runs WHERE market=? ORDER BY rowid DESC LIMIT 30',
                                     (market,)).fetchall()
                    result['recent_prod_runs'][market] = {
                        'n': len(rows), 'stages': [list(x) for x in rows[:8]],
                        'errors': sum(str(x[1]).lower() == 'error' for x in rows)}
            else:
                result['prod_runs_audit'] = 'schema_not_recognized; no claim about stage health'
            return result
        finally:
            c.close()
    except (sqlite3.Error, OSError, ValueError, json.JSONDecodeError) as e:
        return {'available': False, 'error': type(e).__name__ + ': ' + str(e)}


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument('--status-file')
    src.add_argument('--status-url')
    p.add_argument('--history', required=True, type=Path)
    p.add_argument('--knowledge-db', type=Path)
    p.add_argument('--output', type=Path)
    p.add_argument('--min-scan-ratio', type=float, default=.90)
    p.add_argument('--collector-db', type=Path, help='Optional real candle DB for independent freshness verification')
    p.add_argument('--max-candle-age-s', type=int, default=900)
    args = p.parse_args(argv)
    try:
        now = datetime.now(tz=KST)
        probe = (probe_collector_db(args.collector_db, now=now, max_candle_age_s=args.max_candle_age_s)
                 if args.collector_db else None)
        s = extract_sample(load_status(status_file=args.status_file, status_url=args.status_url),
                           now=now, min_scan_ratio=args.min_scan_ratio,
                           max_candle_age_s=args.max_candle_age_s, collector_probe=probe)
        history = update_history(args.history, s)
        report = {'gen3_latest': s, 'gen3_12_runs': evaluate_12_runs(history),
                  'collector_verdict':s['collector_freshness'].get('verdict'),
                  'prod': read_prod_state(args.knowledge_db) if args.knowledge_db else
                  {'available': False, 'reason': 'not_supplied'},
                  'read_only': True}
        if args.output:
            atomic_json(args.output, report)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        verdict = report['gen3_12_runs']['verdict']
        if not s['ok'] or verdict == 'FAIL' or report['collector_verdict']=='VERIFIED_STALE':
            return 2
        # Only a fresh direct database probe can justify a full operational PASS.
        if verdict != 'PASS' or report['collector_verdict'] != 'VERIFIED_FRESH':
            return 3
        return 0
    except Exception as e:
        print(json.dumps({'error': type(e).__name__, 'detail': str(e)}, ensure_ascii=False), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
