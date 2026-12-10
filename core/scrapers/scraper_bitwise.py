import os
import re
import json
import datetime
import pandas as pd
import requests
import yfinance as yf
import sys

# Add the project root to sys.path to allow absolute imports
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../")))

try:
    from core.utils.helpers import (
        polite_sleep, save_dataframe, _try_click_any,
        setup_driver, SAVE_FORMAT, OUTPUT_BASE_DIR
    )
except ImportError:
    # Fallback for standalone execution if sys.path trick fails
    sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../utils")))
    from helpers import (
        polite_sleep, save_dataframe, _try_click_any,
        setup_driver, SAVE_FORMAT, OUTPUT_BASE_DIR
    )

# bitbetf.com redirects here
BITWISE_URL = "https://www.bitwiseetfs.com/single-asset/bitb"
BITWISE_YF_TICKER = "BITB"
# Fewer points than this means the page did not carry the full history
MIN_NAV_POINTS = 100

def accept_cookies_bitwise(driver):
    """Handles the cookie consent banner on the Bitwise website."""
    clicked = _try_click_any(driver, [
        "//button[@id='onetrust-accept-btn-handler']",
        "#onetrust-accept-btn-handler",
        "//button[contains(translate(.,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'accept all')]",
        "//button[contains(.,'I Accept') or contains(.,'Accept all') or contains(.,'Allow all')]",
    ], wait_sec=10)
    if not clicked:
        try:
            # Fallback: Hide the consent SDK via JS if clicking fails
            driver.execute_script("""
              (function(){
                ['onetrust-banner-sdk','onetrust-consent-sdk'].forEach(id=>{
                  const n=document.getElementById(id); if(n){ n.style.display='none'; }
                });
              })();
            """)
            polite_sleep()
            return True
        except:
            return False
    return True

def _bitwise_extract_series(html, name):
    """
    Returns the [[epoch_ms, value], ...] array called `name` from the page, or None.

    The site is a Next.js app that embeds its data in the HTML (the React Server
    Components payload, where quotes appear escaped as \\"), so the daily series
    can be read without rendering the chart.
    """
    m = re.search(re.escape(name) + r'\\*":(\[\[[0-9.,\[\]eE+\-]*\]\])', html)
    return json.loads(m.group(1)) if m else None

def _bitwise_fetch_html(driver, site_url):
    """Gets the page HTML: a plain HTTP request first, the browser if that fails."""
    try:
        r = requests.get(site_url, timeout=30, headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
        })
        if r.status_code == 200 and "navSeries" in r.text:
            print("[BITWISE] Page data obtained via HTTP request")
            return r.text
        print(f"[BITWISE] HTTP request: status={r.status_code}, navSeries present={'navSeries' in r.text}")
    except Exception as e:
        print(f"[BITWISE] HTTP request failed: {e}")

    if driver is None:
        return None
    print("[BITWISE] Falling back to the browser...")
    driver.get(site_url); polite_sleep()
    accept_cookies_bitwise(driver)
    return driver.page_source

def _bitwise_nav_dataframe(html):
    """Builds the daily NAV DataFrame from the page's navSeries (official NAV per share)."""
    nav = _bitwise_extract_series(html, "navSeries")
    if not nav:
        raise RuntimeError("navSeries not found in the Bitwise page (the site may have changed).")
    df = pd.DataFrame(nav, columns=["ms", "nav"])
    # Points are at 00:00 UTC of each trading day
    df["date"] = pd.to_datetime(df["ms"], unit="ms", utc=True).dt.strftime("%Y%m%d")
    df["nav"] = pd.to_numeric(df["nav"], errors="coerce").round(6)
    df = df.dropna(subset=["nav"]).drop_duplicates("date", keep="last").sort_values("date")
    if len(df) < MIN_NAV_POINTS:
        raise RuntimeError(f"Only {len(df)} NAV points in the Bitwise page; expected the full history.")
    return df[["date", "nav"]].reset_index(drop=True)

def _bitwise_attach_market_price(df, ticker):
    """
    Adds the market price as the Yahoo Finance close, as before and as for the
    other US ETFs. The page's own marketPriceSeries differs from the close on
    about one day in four, so it is not used.
    """
    try:
        dmin = pd.to_datetime(df["date"]).min().date()
        dmax = pd.to_datetime(df["date"]).max().date()
        hist = yf.Ticker(ticker).history(start=dmin - datetime.timedelta(days=2),
                                         end=dmax + datetime.timedelta(days=2),
                                         interval="1d", auto_adjust=False)
        if hist is not None and not hist.empty:
            px = hist.reset_index()
            date_col = "Date" if "Date" in px.columns else px.columns[0]
            px["date"] = pd.to_datetime(px[date_col]).dt.strftime("%Y%m%d")
            px = px[["date", "Close"]].rename(columns={"Close": "market price"})
            df = df.merge(px, on="date", how="left")
        else:
            print(f"[BITWISE] Warning: Yahoo Finance returned no prices for {ticker}")
    except Exception as e:
        print(f"[BITWISE] Warning: Yahoo Finance prices failed: {e}")
    if "market price" not in df.columns:
        df["market price"] = pd.Series(index=df.index, dtype="float")
    return df[["date", "nav", "market price"]]

def process_single_etf_bitwise(driver, etf, site_url):
    """Scrapes the Bitwise ETF's official NAV history from its page, plus Yahoo Finance closes."""
    name = etf["name"]
    base = os.path.splitext(etf["output_filename"])[0]
    print(f"\n[ETF] Processing {name} (Bitwise - page navSeries + yfinance) -> output .{SAVE_FORMAT}")
    print("="*50)
    try:
        html = _bitwise_fetch_html(driver, site_url)
        if not html:
            return False, "Could not load the Bitwise page."
        df = _bitwise_nav_dataframe(html)
        df = _bitwise_attach_market_price(df, BITWISE_YF_TICKER)
        print(f"[BITWISE] {len(df)} days, {df['date'].iloc[0]} to {df['date'].iloc[-1]}")
        save_dataframe(df, base, sheet_name="Historical")
        print(f"[SUCCESS] Bitwise processed ({name})")
        return True, None
    except Exception as e:
        msg = f"Bitwise error: {e}"
        print(f"[BITWISE ERROR] {msg}")
        # Diagnostic: Screen on error (one file, overwritten, so they don't pile up)
        if driver is not None:
            try:
                shot_err = os.path.join(OUTPUT_BASE_DIR, "debug_bitwise_error.png")
                driver.save_screenshot(shot_err)
                print(f"[BITWISE] Error screenshot saved: {shot_err}")
            except: pass
        return False, msg

def main():
    """Standalone execution entry point."""
    etf = {"name": "Bitwise Bitcoin ETF (BITB)", "output_filename": "bitb_dailynav.xlsx"}

    driver = setup_driver(headless=False)
    try:
        ok, err = process_single_etf_bitwise(driver, etf, BITWISE_URL)
        if ok:
            print("[STANDALONE] Bitwise processed successfully.")
        else:
            print(f"[STANDALONE] Bitwise failed: {err}")
    finally:
        driver.quit()

if __name__ == "__main__":
    main()
