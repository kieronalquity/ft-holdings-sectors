# Bloomberg template: what it must provide

The Bloomberg workbook (`bloomberg_data/YYYY-MM-DD_peerholdings.xlsx`) is the only thing that has
to come from Bloomberg: **each fund's holdings (ticker + weight) and its portfolio date**. Everything
else has a fallback:

| Data | Source | Fallback |
|---|---|---|
| Holdings, weights | template holdings sheets (BQL) | none - must come from Bloomberg |
| Portfolio date | peer sheets, `BDP(ISIN, "FUND_PORT_DT")` | none |
| Name, GICS sector/industry, country | `master_data` sheet | `master_overrides.csv` (filled by Claude, checked quarterly) |
| ADR/GDR -> local line | `master_data` "ADR Underlying" column | `adr_map.csv` |

## Change 1 - holdings: remove the security-type filter (one-time)

Each fund sheet currently has:

```
=BQL("filter(holdings('LU1070052185'), security_typ in ['Common Stock', 'Spot'])", "id().weights", "mode=cached")
```

That filter drops every ADR/GDR, Thai foreign-board line, preference share and fund. In Nov 2026 it
removed HDB US (10.3% of Alquity India), IBN US, INFY US, and PDD / SE / HDB from Fidelity APac. Change
every fund sheet to:

```
=BQL("holdings('LU1070052185')", "id().weights", "mode=cached")
```

Find & Replace across the workbook does it in one go:
`filter(holdings(` -> `holdings(` and `), security_typ in ['Common Stock', 'Spot'])` -> `)`.

The loader handles what comes through: depositary receipts are counted under their local line,
forwards / cash lines (`FWD-USD`, `CASH - EUR`) count as cash/other.

## Change 2 - master_data lists itself (one-time)

Today `master_data` is a fixed list of ~4,700 tickers, so any new holding arrives without a name
or sector (284 tickers in the 17 Nov run, e.g. BHP AU at 6.8% of Fidelity APac). Make column A build
itself from the holdings sheets, so every refresh covers every ticker held:

1. In `master_data!A2` (clear A2:A5000 first), with `FIRST` / `LAST` = the first and last fund sheet:

   ```
   =LET(t, TOCOL(VSTACK('FIRST:LAST'!A2:A800), 1), SORT(UNIQUE(FILTER(t, ISNUMBER(SEARCH(" Equity", t))))))
   ```

   e.g. `'Alquity SICAV-Alquity Indian Su:Robeco Emerging Markets Equitie'!A2:A800`. New fund sheets
   must sit between those two tabs.

2. Keep the existing formulas in columns B-H but wrap them so empty rows stay blank, and fill down
   to row 3000, e.g. `=IF($A2="", "", BDP($A2, "SHORT_NAME"))`.

3. Add two columns (the loader finds them by header):
   - `I1` = `Security Type`, `I2` = `=IF($A2="", "", BDP($A2, "SECURITY_TYP"))`
   - `J1` = `ADR Underlying`, `J2` = `=IF($A2="", "", BDP($A2, "ADR_UNDL_TICKER"))`

The list goes from ~4,700 to ~1,300 tickers, so a refresh pulls fewer Bloomberg data points than
today.

## What still needs a person

- The usual refresh + save of the template before `python run.py --update`.
- Quarterly: `python run.py --verify-sheet`, open `output/verify_master_overrides.xlsx` on the
  terminal, let it refresh, save, then `python run.py --verify-import output/verify_master_overrides.xlsx`.
  This only covers the tickers Claude filled in by hand.
