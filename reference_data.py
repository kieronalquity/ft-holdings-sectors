"""Reference data that sits on top of the Bloomberg workbook.

adr_map.csv          depositary receipts / alternative lines -> the local line they represent.
                     A row with a blank local_ticker records a known US/London primary listing with no
                     local line (PDD, SE, MELI ...) so the checks don't keep asking about it.
master_overrides.csv master data (name, GICS, country) for tickers Bloomberg's master_data sheet does
                     not cover. Filled by Claude from knowledge / web search during the update routine,
                     marked unverified; confirmed in Bloomberg once a quarter (verified_on).

Also applies two mechanical rules that need no table:
  * Stock Connect lines '600660 C1 Equity' / '300750 C2 Equity' -> '600660 CH Equity'
  * Thai foreign-board / NVDR lines 'CPALL/F TB Equity', 'CPALL/R TB Equity' -> 'CPALL TB Equity'
"""
from __future__ import annotations

import csv
import re
import sqlite3
from pathlib import Path

HERE = Path(__file__).parent
ADR_MAP_CSV = HERE / "adr_map.csv"
OVERRIDES_CSV = HERE / "master_overrides.csv"

OVERRIDE_FIELDS = ["ticker", "short_name", "gics_sector", "gics_industry", "country",
                   "confidence", "source", "filled_on", "verified_on", "note"]

# override sectors meaning "not a stock": the holding is counted as cash/other, not in breakdowns
NON_STOCK_SECTORS = ("Cash", "Fund")

_CONNECT_RE = re.compile(r"^(\S+) C[12] Equity$")
_THAI_RE = re.compile(r"^(\S+)/[FR] TB Equity$")


def load_adr_map(path: Path = ADR_MAP_CSV) -> dict:
    """ticker -> local ticker ('' = known listing with no local line)."""
    if not path.exists():
        return {}
    with open(path, newline="", encoding="utf-8") as f:
        return {r["ticker"].strip(): (r.get("local_ticker") or "").strip()
                for r in csv.DictReader(f) if (r.get("ticker") or "").strip()}


def load_overrides(path: Path = OVERRIDES_CSV) -> dict:
    """ticker -> override row (only rows with a name and sector)."""
    if not path.exists():
        return {}
    with open(path, newline="", encoding="utf-8") as f:
        return {r["ticker"].strip(): r for r in csv.DictReader(f)
                if (r.get("ticker") or "").strip() and (r.get("short_name") or "").strip()
                and (r.get("gics_sector") or "").strip()}


def local_line(ticker: str, adr_map: dict, adr_undl: dict, known: set) -> str:
    """The ticker this holding should be counted under. Falls back to the original when the
    target has no master data (better a named ADR than a nameless local line)."""
    target = None
    if adr_map.get(ticker):
        target = adr_map[ticker]
    elif adr_undl.get(ticker):
        target = f"{adr_undl[ticker]} Equity"
    elif m := _CONNECT_RE.match(ticker):
        target = f"{m.group(1)} CH Equity"
    elif m := _THAI_RE.match(ticker):
        target = f"{m.group(1)} TB Equity"
    if target and target != ticker and target in known:
        return target
    return ticker


def map_holdings(holdings: list, adr_map: dict, adr_undl: dict, known: set) -> tuple[list, list]:
    """holdings: list of dicts with ticker/weight/is_cash (one fund). Returns (merged holdings with
    'orig_ticker', list of (orig, local, weight) mappings applied)."""
    merged, origs, applied = {}, {}, []
    for h in holdings:
        t = h["ticker"]
        lt = t if h["is_cash"] else local_line(t, adr_map, adr_undl, known)
        if lt != t:
            applied.append((t, lt, h["weight"]))
        origs.setdefault(lt, set()).add(t)
        if lt in merged:
            merged[lt]["weight"] += h["weight"]
        else:
            merged[lt] = dict(h, ticker=lt)
    for lt, m in merged.items():
        # orig_ticker only where a different line was folded in, e.g. 'HDB US Equity' or
        # 'IBN US Equity,ICICIBC IN Equity'; plain duplicates of the same line stay None
        o = origs[lt]
        m["orig_ticker"] = ",".join(sorted(o)) if o != {lt} else None
    return list(merged.values()), applied


def apply_master_overrides(conn: sqlite3.Connection, snapshot_id: int, overrides: dict | None = None) -> dict:
    """Fill master data for held tickers that Bloomberg left blank. Idempotent; never overwrites a
    Bloomberg value. Returns {'inserted': n, 'filled': n}."""
    overrides = load_overrides() if overrides is None else overrides
    _ensure_columns(conn)
    held = [r[0] for r in conn.execute(
        "SELECT DISTINCT ticker FROM bbg_holdings WHERE snapshot_id=? AND is_cash=0", (snapshot_id,))]
    ins = fil = 0
    for t in held:
        o = overrides.get(t)
        if not o and (m := _CONNECT_RE.match(t) or _THAI_RE.match(t)):
            # alternative line of a stock already described: borrow the main line's master data
            main = f"{m.group(1)} {'CH' if _CONNECT_RE.match(t) else 'TB'} Equity"
            r = conn.execute("SELECT short_name, gics_sector, gics_industry, country_bbg FROM bbg_master_data "
                             "WHERE snapshot_id=? AND ticker=? AND short_name IS NOT NULL", (snapshot_id, main)).fetchone()
            if r:
                o = {"short_name": r[0], "gics_sector": r[1], "gics_industry": r[2], "country": r[3]}
            elif main in overrides:
                o = overrides[main]
        if not o:
            continue
        rows = conn.execute("SELECT id, short_name, gics_sector FROM bbg_master_data WHERE snapshot_id=? AND ticker=?",
                            (snapshot_id, t)).fetchall()
        if not rows:
            conn.execute(
                "INSERT INTO bbg_master_data (snapshot_id, ticker, short_name, gics_industry, gics_sector, "
                "country_bbg, source) VALUES (?, ?, ?, ?, ?, ?, 'override')",
                (snapshot_id, t, o["short_name"], o.get("gics_industry") or None, o["gics_sector"],
                 o.get("country") or None))
            ins += 1
        elif any(not r[1] or not r[2] for r in rows):
            conn.execute(
                "UPDATE bbg_master_data SET short_name=COALESCE(short_name, ?), gics_industry=COALESCE(gics_industry, ?), "
                "gics_sector=COALESCE(gics_sector, ?), country_bbg=COALESCE(country_bbg, ?), source='override' "
                "WHERE snapshot_id=? AND ticker=? AND (short_name IS NULL OR gics_sector IS NULL)",
                (o["short_name"], o.get("gics_industry") or None, o["gics_sector"], o.get("country") or None,
                 snapshot_id, t))
            fil += 1
    return {"inserted": ins, "filled": fil}


def _ensure_columns(conn: sqlite3.Connection) -> None:
    cols = {r[1] for r in conn.execute("PRAGMA table_info(bbg_master_data)")}
    for c in ("source", "security_typ", "adr_undl"):
        if c not in cols:
            conn.execute(f"ALTER TABLE bbg_master_data ADD COLUMN {c} TEXT")
    hcols = {r[1] for r in conn.execute("PRAGMA table_info(bbg_holdings)")}
    if "orig_ticker" not in hcols:
        conn.execute("ALTER TABLE bbg_holdings ADD COLUMN orig_ticker TEXT")


def missing_master(conn: sqlite3.Connection, snapshot_id: int) -> list:
    """Held, non-cash, non-zero tickers still without a name or sector: (ticker, total weight, n funds, funds)."""
    return conn.execute(
        """SELECT h.ticker, SUM(h.weight), COUNT(DISTINCT h.fund_name), GROUP_CONCAT(DISTINCT h.fund_name)
           FROM bbg_holdings h WHERE h.snapshot_id=? AND h.is_cash=0 AND h.weight>0
           AND NOT EXISTS (SELECT 1 FROM bbg_master_data m WHERE m.snapshot_id=h.snapshot_id AND m.ticker=h.ticker
                           AND m.short_name IS NOT NULL AND m.gics_sector IS NOT NULL)
           GROUP BY h.ticker ORDER BY SUM(h.weight) DESC""", (snapshot_id,)).fetchall()


def write_missing_template(rows: list, path: Path) -> None:
    """Write the still-missing tickers as blank override rows for Claude / the user to fill."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(OVERRIDE_FIELDS + ["held_weight", "held_by"])
        for t, wt, n, funds in rows:
            w.writerow([t] + [""] * (len(OVERRIDE_FIELDS) - 1) + [f"{wt:.2f}", funds])


# ---------------------------------------------------------------------------
# Quarterly verification: a small BDP sheet for the override rows only
# ---------------------------------------------------------------------------

VERIFY_FIELDS = [("short_name", "SHORT_NAME"), ("gics_sector", "GICS_SECTOR_NAME"),
                 ("gics_industry", "GICS_INDUSTRY_NAME"), ("country", "CNTRY_OF_DOMICILE")]


def write_verify_sheet(path: Path, tickers: list | None = None) -> int:
    """Excel sheet with BDP formulas for every override row (or `tickers`). Open it on the Bloomberg
    terminal, let it refresh, save, then: python run.py --verify-import <file>."""
    import openpyxl
    ov = load_overrides()
    tickers = sorted(tickers if tickers is not None else ov)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "verify"
    ws.append(["Ticker"] + [f"BBG {f}" for f, _ in VERIFY_FIELDS] + [f"ours {f}" for f, _ in VERIFY_FIELDS])
    for i, t in enumerate(tickers, start=2):
        o = ov.get(t, {})
        ws.append([t] + [f'=BDP($A{i},"{fld}")' for _, fld in VERIFY_FIELDS] + [o.get(f, "") for f, _ in VERIFY_FIELDS])
    path.parent.mkdir(exist_ok=True)
    wb.save(path)
    return len(tickers)


def import_verify_sheet(path: Path) -> dict:
    """Read a refreshed + saved verify sheet; Bloomberg values replace ours, verified_on = today."""
    import openpyxl
    from datetime import date
    wb = openpyxl.load_workbook(path, data_only=True)
    ws = wb["verify"]
    with open(OVERRIDES_CSV, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    by_t = {r["ticker"]: r for r in rows}
    n_ok = n_changed = n_unresolved = 0
    changes = []
    for row in ws.iter_rows(min_row=2, values_only=True):
        t = row[0]
        if not t or t not in by_t:
            continue
        bbg = [None if v is None or str(v).startswith("#") else str(v).strip() for v in row[1:1 + len(VERIFY_FIELDS)]]
        if all(v is None for v in bbg):
            if any(isinstance(v, str) and v.startswith("#N/A Requesting") for v in row[1:5]):
                raise ValueError("sheet still shows '#N/A Requesting Data' - let it finish refreshing, then save")
            n_unresolved += 1
            continue
        r = by_t[t]
        diff = [(f, r.get(f), v) for (f, _), v in zip(VERIFY_FIELDS, bbg) if v and v != (r.get(f) or "")
                and not (f == "short_name")]
        for (f, _), v in zip(VERIFY_FIELDS, bbg):
            if v:
                r[f] = v
        r["verified_on"] = date.today().isoformat()
        r["source"] = "bloomberg-verified"
        r["confidence"] = "high"
        if diff:
            n_changed += 1
            changes.append((t, diff))
        else:
            n_ok += 1
    with open(OVERRIDES_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=OVERRIDE_FIELDS)
        w.writeheader()
        w.writerows({k: r.get(k, "") for k in OVERRIDE_FIELDS} for r in rows)
    return {"confirmed": n_ok, "corrected": n_changed, "unresolved": n_unresolved, "changes": changes}
