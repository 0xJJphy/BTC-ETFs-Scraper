"""
Corrections for CoinMarketCap flows that are known to be wrong.

Each entry names the column (as in the CoinMarketCap table and the builder), the
day, the wrong value CoinMarketCap publishes and the value used instead. An entry
only applies while the flow still holds that wrong value, so it stops applying on
its own if CoinMarketCap fixes its data.

Used by the builder (holdings are the running sum of these flows) and before the
flows are saved to the database.
"""
import re

import pandas as pd

FLOW_CORRECTIONS_BTC = [
    # Bosera split its units 10:1 on 2024-12-30 (NAV 9.51 -> 0.93 USD). CoinMarketCap
    # booked +14,660.84 BTC that day, about 13 times the fund's whole holdings
    # (~1,149 BTC): the split counted as new money. The real flow that day is not
    # known; 0 is used.
    {"column": "BOSERA&HASHKEY", "date": "2024-12-30", "wrong": 14660.84, "use": 0.0},
]

# How close the stored flow must be to the wrong value for the correction to apply
TOLERANCE_BTC = 1.0


def _to_float(value):
    """Number in a flows cell (float, or text such as '+14,660.84'), or None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return None if pd.isna(value) else float(value)
    text = re.sub(r"[^0-9.\-]", "", str(value).replace(",", ""))
    try:
        return float(text)
    except ValueError:
        return None


def apply_flow_corrections(df: pd.DataFrame, date_col: str = "date") -> pd.DataFrame:
    """
    Returns a copy of a wide flows table (one row per day, one column per ETF) with
    the known wrong flows replaced. A 'Total' column, if present, is adjusted too.
    """
    if df is None or df.empty or date_col not in df.columns:
        return df

    out = df.copy()
    dates = pd.to_datetime(out[date_col], errors="coerce").dt.normalize()

    for fix in FLOW_CORRECTIONS_BTC:
        col = fix["column"]
        if col not in out.columns:
            continue
        for idx in out.index[dates == pd.Timestamp(fix["date"])]:
            current = _to_float(out.at[idx, col])
            if current is None or abs(current - fix["wrong"]) > TOLERANCE_BTC:
                continue
            # An integer column cannot take the corrected float as is
            if out[col].dtype != object and not pd.api.types.is_float_dtype(out[col]):
                out[col] = out[col].astype(float)
            out.at[idx, col] = fix["use"]
            if "Total" in out.columns:
                total = _to_float(out.at[idx, "Total"])
                if total is not None:
                    out.at[idx, "Total"] = total - current + fix["use"]
            print(f"[FLOW-FIX] {col} {fix['date']}: {current:,.2f} BTC -> {fix['use']:,.2f} BTC "
                  f"(known CoinMarketCap error)")
    return out
