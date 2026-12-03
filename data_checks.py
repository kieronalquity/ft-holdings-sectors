"""Data-quality checks on a Bloomberg snapshot, printed with the run summary.

  coverage     each fund's weights (holdings + cash) should sum to ~100%; a hole usually means
               the template dropped lines (e.g. ADRs via a security-type filter)
  master       held tickers with no name / sector -> fill master_overrides.csv
  adr          US / London-GDR lines of non-US companies that adr_map.csv doesn't know yet
  alquity      every name in Alquity's FT (Morningstar) top 10 must exist in its Bloomberg holdings
  verify       master_overrides.csv rows in use that are due their quarterly Bloomberg check
"""
from __future__ import annotations

import sqlite3
from datetime import date, datetime
from pathlib import Path

import reference_data
from source_select import names_match

COVERAGE_LOW, COVERAGE_HIGH = 97.0, 103.0
VERIFY_EVERY_DAYS = 92
DR_EXCHANGES = ("US", "LI")


def _days_since(s: str | None) -> int | None:
    try:
        return (date.today() - datetime.strptime(s.strip(), "%Y-%m-%d").date()).days
    except (AttributeError, ValueError):
        return None


def coverage(conn, sid) -> list:
    return conn.execute(
        """SELECT p.peer_set, h.fund_name, p.is_alquity,
                  SUM(CASE WHEN h.is_cash=0 THEN h.weight ELSE 0 END),
                  SUM(CASE WHEN h.is_cash=1 THEN h.weight ELSE 0 END)
           FROM bbg_holdings h JOIN bbg_peer_groups p ON p.snapshot_id=h.snapshot_id AND p.fund_name=h.fund_name
           WHERE h.snapshot_id=? GROUP BY 1,2,3 ORDER BY 1, 3 DESC, 2""", (sid,)).fetchall()


def unmapped_drs(conn, sid, adr_map: dict) -> list:
    rows = conn.execute(
        """SELECT h.ticker, SUM(h.weight), MAX(m.short_name), MAX(m.country_bbg)
           FROM bbg_holdings h LEFT JOIN bbg_master_data m ON m.snapshot_id=h.snapshot_id AND m.ticker=h.ticker
           WHERE h.snapshot_id=? AND h.is_cash=0 AND h.weight>0 GROUP BY h.ticker""", (sid,)).fetchall()
    out = []
    for t, w, name, ctry in rows:
        parts = t.split()
        if len(parts) >= 3 and parts[-2] in DR_EXCHANGES and t not in adr_map and (ctry or "US") not in ("US",):
            out.append((t, w, name, ctry))
    return sorted(out, key=lambda r: -r[1])


def alquity_vs_ft(conn, sid) -> tuple[list, list]:
    """(missing, weight_gaps): FT top-10 names absent from Alquity's Bloomberg holdings, and names
    present in both whose weight differs by > 2 pts (portfolio dates can differ)."""
    missing, gaps = [], []
    alq = conn.execute("SELECT peer_set, fund_name FROM bbg_peer_groups WHERE snapshot_id=? AND is_alquity=1",
                       (sid,)).fetchall()
    for ps, fund in alq:
        ft = conn.execute(
            "SELECT name, percentage FROM ft_snapshot_data WHERE snapshot_id=? AND is_alquity=1 AND peer_set=? "
            "AND category='Holdings'", (sid, ps)).fetchall()
        if not ft:
            continue
        bbg = conn.execute(
            """SELECT COALESCE(m.short_name, h.ticker), SUM(h.weight), h.ticker
               FROM bbg_holdings h LEFT JOIN (SELECT ticker, MAX(short_name) short_name FROM bbg_master_data
                                              WHERE snapshot_id=? GROUP BY ticker) m ON m.ticker=h.ticker
               WHERE h.snapshot_id=? AND h.fund_name=? AND h.is_cash=0 GROUP BY h.ticker""",
            (sid, sid, fund)).fetchall()
        for name, pct in ft:
            hit = next((b for b in bbg if names_match(name, b[0])), None)
            if not hit:
                missing.append((ps, fund, name, pct))
            elif pct is not None and abs(hit[1] - pct) > 2.0:
                gaps.append((ps, fund, name, pct, hit[1]))
    return missing, gaps


def run_checks(db_path: str, sid: int, out_dir: str | Path = "output") -> tuple[list, list]:
    """Returns (questions, notices). Also writes output/missing_master_<sid>.csv when needed."""
    questions, notices = [], []
    adr_map = reference_data.load_adr_map()
    overrides = reference_data.load_overrides()
    conn = sqlite3.connect(db_path)
    try:
        reference_data._ensure_columns(conn)

        # coverage
        bad = [(ps, f, a, (inv or 0) + (cash or 0)) for ps, f, a, inv, cash in coverage(conn, sid)
               if not COVERAGE_LOW <= (inv or 0) + (cash or 0) <= COVERAGE_HIGH]
        for ps in sorted({b[0] for b in bad}):
            serious = [b for b in bad if b[0] == ps and (b[2] or b[3] < 90)]
            minor = [b for b in bad if b[0] == ps and b not in serious]
            fmt = lambda bs: ", ".join(f"{f[:28].strip()}{' (ALQUITY)' if a else ''} {t:.1f}%" for _, f, a, t in bs)
            if serious:
                questions.append(f"coverage: {ps}: holdings + cash outside {COVERAGE_LOW:.0f}-{COVERAGE_HIGH:.0f}% "
                                 f"(lines missing from the Bloomberg sheet?): {fmt(serious)}")
            if minor:
                notices.append(f"coverage: {ps}: slightly short of {COVERAGE_LOW:.0f}%: {fmt(minor)}")

        # master data
        miss_all = reference_data.missing_master(conn, sid)
        miss = [m for m in miss_all if m[1] >= 0.05]
        if len(miss_all) > len(miss):
            notices.append(f"master: {len(miss_all) - len(miss)} held tickers without master data are ignored "
                           "(total weight < 0.05%, e.g. sanctioned Russian lines)")
        if miss:
            path = Path(out_dir) / f"missing_master_{sid}.csv"
            path.parent.mkdir(exist_ok=True)
            reference_data.write_missing_template(miss, path)
            top = ", ".join(f"{t.replace(' Equity', '')} ({w:.1f}%)" for t, w, _, _ in miss[:8])
            questions.append(f"master: {len(miss)} held tickers have no name/sector (largest: {top}). "
                             f"Fill master_overrides.csv (blank rows in {path}), then run python run.py --apply-overrides")

        # depositary receipts not in adr_map
        for t, w, name, ctry in unmapped_drs(conn, sid, adr_map):
            questions.append(f"adr: {t} ({name or '?'}, {ctry}) held {w:.1f}% in total is not in adr_map.csv - "
                             "add its local line, or a blank local_ticker if it has none")

        # ADR mappings applied this snapshot
        mapped = conn.execute(
            "SELECT fund_name, ticker, orig_ticker, weight FROM bbg_holdings WHERE snapshot_id=? AND orig_ticker IS NOT NULL",
            (sid,)).fetchall()
        if mapped:
            ex = "; ".join(f"{o} -> {t.replace(' Equity', '')} in {f[:30]}" for f, t, o, _ in mapped[:4])
            notices.append(f"adr: {len(mapped)} holdings counted under their local line ({ex}{' ...' if len(mapped) > 4 else ''})")

        # Alquity Bloomberg vs FT top 10
        missing, gaps = alquity_vs_ft(conn, sid)
        for ps, fund, name, pct in missing:
            questions.append(f"alquity: {ps} / {fund}: FT top-10 name '{name}' ({pct}%) is not in the Bloomberg holdings")
        for ps, fund, name, ft_pct, bbg_pct in gaps:
            notices.append(f"alquity: {ps} / {fund}: '{name}' FT {ft_pct:.1f}% vs Bloomberg {bbg_pct:.1f}% "
                           "(different portfolio dates?)")

        # overrides in use, due their quarterly check
        held = {r[0] for r in conn.execute(
            "SELECT DISTINCT ticker FROM bbg_master_data WHERE snapshot_id=? AND source='override'", (sid,))}
        due = [t for t in held if t in overrides and
               ((_days_since(overrides[t].get("verified_on")) or 10**6) > VERIFY_EVERY_DAYS)]
        overdue = [t for t in due if (_days_since(overrides[t].get("filled_on")) or 0) > VERIFY_EVERY_DAYS]
        if overdue:
            questions.append(f"verify: {len(overdue)} master_overrides.csv rows in use are over {VERIFY_EVERY_DAYS} days "
                             "unverified - run python run.py --verify-sheet and refresh it on the terminal")
        elif due:
            low = sum(1 for t in due if overrides[t].get("confidence") == "low")
            notices.append(f"verify: {len(due)} master rows come from master_overrides.csv (unverified, {low} low "
                           "confidence) - quarterly check via python run.py --verify-sheet")
    finally:
        conn.close()
    return questions, notices


def format_checks(questions: list, notices: list) -> str:
    out = ["", f"DATA CHECKS - QUESTIONS ({len(questions)}):"] + ([f"  - {q}" for q in questions] or ["  none"])
    out += ["", f"DATA CHECKS - NOTICES ({len(notices)}):"] + ([f"  - {n}" for n in notices] or ["  none"])
    return "\n".join(out)
