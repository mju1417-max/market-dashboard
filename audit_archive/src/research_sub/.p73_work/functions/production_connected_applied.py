# 함수 발췌(원문 그대로) — ../production_connected.py

def _universe_cache_path(market: str, n: int, db_path=None) -> Path:
    """(72차 P0-1) 유니버스 캐시의 **출력 경로**만 예약이 쓸 수 있는 state/ 로 옮긴다.

    예약 실행(check.sh 샌드박스)은 research/ 가 읽기전용이라, 컷오프가 하루 넘게 지나 재생성이
    필요한 날에는 기존 `research/reports/universe_*.tmp` 쓰기가 `OSError: [Errno 30]` 로 죽었다.
    종목 정의·시장 필터·데이터 컷오프·선정 순서는 research_universe 가 그대로 결정하며
    이 함수는 저장 위치만 정한다(db_path 의 부모인 state/).
    """
    d = os.environ.get("PROD_UNIVERSE_CACHE_DIR")
    base = Path(d) if d else ((Path(db_path).parent / "universe_cache") if db_path else None)
    if base is None:            # 원장 경로가 없는 수동 실행은 기존 경로를 그대로 쓴다
        return _legacy_universe_cache_path(market, n)
    return base / f"universe_{market}_{n}_20261120.json"


def _legacy_universe_cache_path(market: str, n: int) -> Path:
    return RU.RES / "reports" / f"universe_{market}_{n}_20261120.json"


def universe_symbols(market: str, n: int = 60, db_path=None) -> list[str]:
    """운영 자기발전용 유니버스 — 컷오프 고정 연구 유니버스 상위 n(거래대금 순)."""
    cache = _universe_cache_path(market, 150, db_path)
    legacy = _legacy_universe_cache_path(market, 150)
    u = RU.load_or_build(market, 150, path=cache,
                         seed_from=(legacy if cache != legacy else None))
    return list(u["symbols"][:n])


# ───────────────────────────────────────────────── 상태


def stage_rotate(c, market, budget, log, db_path=None):
    env = os.environ.get("AR_UNIVERSE_FILE")
    if market != "UP":
        syms = universe_symbols(market, 60, db_path=db_path)
        path = Path(os.environ.get("PROD_UNIVERSE_PATH") or
                    (Path(db_path or "tmp").parent / f"prod_universe_{market}.json"))
        try:
            path.write_text(json.dumps({market: syms}), encoding="utf-8")
            os.environ["AR_UNIVERSE_FILE"] = str(path)
            AR.set_universe({market: syms})
        except OSError:
            AR.set_universe({market: syms})
    try:
        out = GR.rotate(str(db_path), market=market, budget=budget, quiet=True,
                        # 40차 P0-1: 이 단계도 회차 전체 예산을 지켜 **반드시 JSON 을 출력**하게 한다
                        total_budget=max(6.0, float(budget) + 2.0),
                        state_dir=(str(Path(db_path).parent) if db_path else None))
    finally:
        if env is None:
            os.environ.pop("AR_UNIVERSE_FILE", None)
    return dict(status=out.get("status"), engine_status=out.get("engine_status"),
                new_gen=out.get("new_gen"), tested=out.get("tested"), passed=out.get("passed"),
                new_rows=(out.get("engine") or {}).get("new_rows"),
                panel_total=(out.get("engine") or {}).get("panel_total"),
                shadow_registered=(out.get("shadow") or {}).get("registered"),
                shadow_scan=(out.get("shadow") or {}).get("scan"),
                rotation_id=out.get("rotation_id"), sec=out.get("sec"))


# ───────────────────────────────────────────── 단계 2: Shadow 등록


def stage_shadow_scan(c, market, budget, deadline, log, symbols=None, now_ts=None,
                      db_path=None):
    rows = c.execute("select prod_id,params_json,shadow_start_ts,last_scanned_ts,symbol_cursor,"
                     "stale_max_sec,fee_pct,registered_at from prod_shadow "
                     "where market=? and status in ('shadow','watching')",
                     (market,)).fetchall()
    syms = symbols or universe_symbols(market, 60, db_path=db_path)
    if not syms:
        return dict(status="no_universe", added=0)
    now = int(now_ts or now_s())
    t_scan0 = time.monotonic()          # 측정 기준(스캔 시작). 시각은 now + 경과로 일관되게 매긴다.
    gate = gate_state(market)
    added = expired = blocked = 0
    scanned_syms = 0
    details = []
    conn = _market_conn(market)
    try:
      for (pid, params_json, start, last_scan, cursor, stale_max, fee, reg_at) in rows:
        try:
            reg_ts = int(_dt.datetime.strptime(str(reg_at)[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=KST).timestamp())
        except Exception:
            reg_ts = None
        params = json.loads(params_json or "[]")
        lo_ts = int(max(int(start), int(last_scan or start)))
        hi = now
        # 신호는 관측 즉시 기록한다(라벨은 60분 뒤 settle). 지연(staleness)은 그대로 남긴다.
        hi_sig = now
        if hi_sig <= lo_ts:
            details.append(dict(prod_id=pid, added=0, why="no_new_window", lo=lo_ts, hi=hi_sig))
            continue
        day_used = dict(c.execute(
            "select budget_day, count(*) from prod_signals where prod_id=? and status='signal' group by 1",
            (pid,)).fetchall())
        last_sym = {r[0]: int(r[1]) for r in c.execute(
            "select symbol, max(bar_ts) from prod_signals where prod_id=? group by symbol", (pid,))}
        begin = int(cursor or 0) % len(syms)
        order = syms[begin:] + syms[:begin]
        done_syms = 0
        hit_rows = []
        for sm in order:
            if time.monotonic() > deadline:
                break
            done_syms += 1
            A = _feat(c, market, sm, lo_ts - 7200, hi + 7200, conn)
            if A is None or len(A["ts"]) < 130:
                continue
            ts = A["ts"]
            i0 = int(np.searchsorted(ts, lo_ts, side="left"))
            i1 = int(np.searchsorted(ts, hi_sig, side="right"))
            idx = np.arange(max(60, i0), min(i1, len(ts)))
            if len(idx) == 0:
                continue
            sess = SE._sessions(market, ts[idx])
            idx = idx[sess == ("24h" if market == "UP" else "reg")]
            if len(idx) == 0:
                continue
            F = SE._feat_at(A, idx, market)
            feat_ready = int(now + (time.monotonic() - t_scan0))   # 특징 계산 완료(측정된 경과)
            hit = idx[SE._mask_from_params(F, params)]
            for i in hit:
                ent = float(A["c"][i + 1]) if int(i) + 1 < len(A["c"]) else None
                hit_rows.append((int(ts[i]), sm, float(A["c"][i]), int(i), ent))
        hit_rows.sort()
        ent_map = {(sm_, bt_): ent_ for (bt_, sm_, _px, _i, ent_) in hit_rows}
        by_sym = {}
        for row in hit_rows:
            by_sym.setdefault(row[1], []).append(row[0])
        receipts = {sm_: _receipts(conn, market, sm_, by_sym.get(sm_) or []) for sm_ in by_sym}
        for (bt, sm, px, i, _ent) in hit_rows:
            day = _dt.datetime.fromtimestamp(bt, KST).strftime("%Y-%m-%d")
            if int(day_used.get(day, 0)) >= BUDGET_PER_DAY:
                continue
            if bt - int(last_sym.get(sm, -10 ** 12)) < COOLDOWN_SEC:
                continue
            bar_close = bt + 60
            stale = int(now - bar_close)
            status = "signal"
            cls, why = classify_signal(market, bt, bar_close, now, stale_max, reg_ts, gate, status)
            # US 등 stale 게이트가 있는 시장: 늦은 관측은 `expired`(신호 아님)로 남긴다(기존 규칙 유지).
            if stale_max is not None and stale > int(stale_max) and cls != "blocked_by_cutoff_gate":
                status = "expired"
            ent = ent_map.get((sm, bt))
            decision_ts = max(int(feat_ready), int(now + (time.monotonic() - t_scan0)))
            entry_avail = (bt + 120) if ent is not None else None
            cr = receipts.get(sm, {}).get(int(bt))
            latency_src = dict(
                bar_close_at="derived(bar_ts+60s) — 봉 마감은 정의상 정확",
                collector_received_at=("measured:bar_receipts" if cr is not None
                                       else "unmeasured:collector_did_not_record_receipt"),
                feature_ready_at="measured:scan_feature_compute_end",
                decision_at="measured:scan_wall_clock",
                entry_available_at=("derived:next_bar_close(bar_ts+120s)" if entry_avail else "unavailable:no_next_bar"),
                event_at="measured:settle_from_bars(+5% first touch)",
            )
            c.execute("""insert or ignore into prod_signals
              (prod_id,market,symbol,bar_ts,bar_close_ts,first_received_ts,analysis_available_ts,
               entry_available_ts,decision_at,staleness_sec,status,ref_price,entry_price,tp_price,
               feats_json,budget_day,source,recorded_at,bar_close_at,collector_received_at,
               feature_ready_at,scan_at,capture_class,late_reason,latency_source_json,gate_state)
              values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'live',?,?,?,?,?,?,?,?,?)""",
                      (pid, market, sm, bt, bar_close, cr, decision_ts, entry_avail, decision_ts, stale, status,
                       px, ent, px * (1 + TP),
                       json.dumps({"note": "가설 조건 통과 시점의 트레일링 특징(미래값 없음)"}), day,
                       now_iso(), bar_close, cr, feat_ready, now, cls, why,
                       json.dumps(latency_src, ensure_ascii=False), gate.get("state")))
            if cls == "blocked_by_cutoff_gate":
                blocked += 1
            elif status == "signal":
                added += 1
                day_used[day] = int(day_used.get(day, 0)) + 1
                last_sym[sm] = bt
            else:
                expired += 1
        c.execute("update prod_shadow set last_scanned_ts=?, symbol_cursor=?, updated_at=? where prod_id=?",
                  (hi_sig, (begin + done_syms) % len(syms), now_iso(), pid))
        scanned_syms += done_syms
        details.append(dict(prod_id=pid, added=len(hit_rows), scanned=done_syms,
                            cursor=(begin + done_syms) % len(syms)))
        c.commit()
    finally:
        conn.close()
    set_state(c, market, last_scan_at=now_iso(), last_scan_added=added,
              last_scan_expired=expired, last_scan_blocked=blocked, cutoff_gate=gate)
    return dict(status="ok", signals_added=added, expired=expired, blocked=blocked,
                cutoff_gate=gate, shadows=len(rows), symbols=len(syms),
                scanned_symbols=scanned_syms, details=details)


# ───────────────────────────────────────────── 단계 4: 라벨 확정
