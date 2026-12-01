#!/usr/bin/env python3
"""Validated read-only KR universe cache adapter for integration in Pickle.

Not a blind hot-patch: the original production_connected.py is not in the
provided audit archive, and the actual prod_universe_KR.json schema must be
checked before wiring this helper into stage_rotate().
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Iterable

KST = timezone(timedelta(hours=9))
KR_SYMBOL = re.compile(r'^\d{6}(?:\.(?:KS|KQ))?$')


class UniverseCacheError(ValueError):
    pass


def normalize_symbols(value: object) -> list[str]:
    if isinstance(value, dict):
        value = next((value[k] for k in ('symbols', 'universe', 'tickers', 'codes') if k in value), None)
    if not isinstance(value, list):
        raise UniverseCacheError('unrecognized universe JSON schema; inspect actual file before integration')
    out = []
    for record in value:
        sym = record if isinstance(record, str) else (
            next((record[k] for k in ('symbol', 'ticker', 'code') if k in record), None)
            if isinstance(record, dict) else None)
        if not isinstance(sym, str) or not KR_SYMBOL.fullmatch(sym):
            raise UniverseCacheError(f'unknown KR ticker format: {str(sym)[:70]}')
        out.append(sym)
    if not out or len(set(out)) != len(out):
        raise UniverseCacheError('empty or duplicate symbols')
    return out


def fingerprint(symbols: Iterable[str]) -> str:
    payload = '\n'.join(sorted(symbols)).encode('utf-8')
    return hashlib.sha256(payload).hexdigest()


def _parse(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
        return dt if dt.tzinfo else dt.replace(tzinfo=KST)
    except ValueError:
        return None


def read_verified_kr_cache(cache_path: Path, *, expected_count: int | None = 150,
                           max_age_s: int | None = 24 * 3600,
                           now: datetime | None = None,
                           expected_sha256: str | None = None) -> dict:
    """Read a cache without writing to reports/; fail closed on any uncertainty.

    First examine Pickle's real cache schema. Do not treat stale/fallback data
    as an up-to-date universe. No trade/research parameters are changed.
    """
    if not cache_path.is_file():
        raise UniverseCacheError('cache missing: ' + str(cache_path))
    try:
        raw = json.loads(cache_path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as e:
        raise UniverseCacheError('cache not parseable') from e
    if isinstance(raw, dict) and raw.get('market') not in (None, 'KR'):
        raise UniverseCacheError('cache market mismatch')
    symbols = normalize_symbols(raw)
    if expected_count is not None and len(symbols) != expected_count:
        raise UniverseCacheError(f'universe count mismatch: {len(symbols)} != {expected_count}')
    sha = fingerprint(symbols)
    if expected_sha256 is not None and sha != expected_sha256:
        raise UniverseCacheError('universe composition changed from frozen baseline')
    recorded_sha = raw.get('symbols_sha256') if isinstance(raw, dict) else None
    if recorded_sha is not None and recorded_sha != sha:
        raise UniverseCacheError('manifest content hash mismatch')
    stamp = None
    if isinstance(raw, dict):
        stamp = next((raw.get(k) for k in ('generated_at', 'updated_at', 'asof', 'created_at') if raw.get(k)), None)
    parsed = _parse(stamp)
    if max_age_s is not None:
        if parsed is None:
            raise UniverseCacheError('no verifiable cache timestamp; refusing stale fallback')
        age = ((now or datetime.now(tz=KST)) - parsed).total_seconds()
        if age > max_age_s or age < -120:
            raise UniverseCacheError(f'cache freshness failed (age_s={age:.0f})')
    return {'market': 'KR', 'symbols': symbols, 'n': len(symbols),
            'symbols_sha256': sha, 'timestamp': stamp, 'read_only': True,
            'source': str(cache_path)}


def save_under_state_only(state_path: Path, symbols: list[str], *,
                          asof: datetime | None = None) -> dict:
    """Optional cache publisher. Invoke only under an approved writable state/.

    Never call from a generic research/reports directory; caller must provide
    a proper state/ path. This function is deliberately not wired to prod.
    """
    if state_path.parent.name != 'state':
        raise UniverseCacheError('destination must be an approved state/ directory')
    symbols = normalize_symbols(symbols)
    at = asof or datetime.now(tz=KST)
    obj = {'market': 'KR', 'generated_at': at.isoformat(),
           'symbols': symbols, 'symbols_sha256': fingerprint(symbols)}
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=state_path.parent,
                                         encoding='utf-8', suffix='.tmp',
                                         prefix='.universe.', delete=False) as f:
            temp = Path(f.name)
            json.dump(obj, f, ensure_ascii=False, sort_keys=True)
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())
        os.replace(temp, state_path)
        temp = None
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
    return obj
