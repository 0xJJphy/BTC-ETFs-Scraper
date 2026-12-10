import os
import re
import sys
import time
import json
from pathlib import Path
import pandas as pd
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC

# Add project root to sys.path to allow standalone execution
root_path = Path(__file__).resolve().parent.parent.parent
if str(root_path) not in sys.path:
    sys.path.append(str(root_path))

from core.utils.helpers import (
    polite_sleep, normalize_date_column, save_dataframe,
    _try_click_any, setup_driver, SAVE_FORMAT, OUTPUT_BASE_DIR
)

BTCW_HISTORY_API_URL = "https://www.wisdomtree.com/api/fund-history/48684713?view=navHistoryModal"
HISTORY_TRIGGER_TEXT = "View NAV, Market Price and Premium/Discount History"
HISTORY_ROW_SELECTOR = "section[role='dialog'] table tr[data-key]"
COOKIE_ALLOW_SELECTOR = "#CybotCookiebotDialogBodyLevelButtonLevelOptinAllowAll"


def _wisdomtree_headless():
    """
    Headed Chrome is what gets past Cloudflare's bot check. Only go headless
    when there is really no display: Docker starts Xvfb on :99, Windows has a
    desktop, and a Linux box with DISPLAY/Xvfb also counts as visible.
    """
    if os.environ.get("ETF_HEADLESS", "false").lower() == "true":
        return True
    if os.name == "nt":
        return False
    return not bool(os.environ.get("DISPLAY"))


def accept_cookies_wisdomtree(driver):
    """Handle cookie consent banner and welcome modals on the WisdomTree website."""
    # 1. Cookie Consent
    _ = _try_click_any(driver, [
        COOKIE_ALLOW_SELECTOR,
        "//a[@id='CybotCookiebotDialogBodyLevelButtonLevelOptinAllowAll']",
        "//button[@id='CybotCookiebotDialogBodyLevelButtonLevelOptinAllowAll']",
        "//a[contains(translate(.,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'allow all')]",
        "//button[contains(translate(.,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'allow all')]",
    ], wait_sec=10)
    polite_sleep()

    # 2. Welcome Modal / Country Selection
    _try_click_any(driver, [
        "//a[contains(translate(.,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'continue to us website')]",
        "//button[contains(translate(.,'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz'),'continue to us website')]",
        "a.button-link.login-btn.button.-secondary.continue-btn",
        "a.button.-secondary.continue-btn",
    ], wait_sec=8)
    polite_sleep()

    # 3. Investor Type Selection (if prompted to avoid Restricted Content)
    try:
        investor_choices = [
            "//span[contains(text(),'Individual Investor')]",
            "//button[contains(.,'Individual Investor')]",
            "//a[contains(.,'Individual Investor')]",
            "//span[contains(text(),'Financial Professional')]",
            "//button[contains(.,'Financial Professional')]"
        ]
        if _try_click_any(driver, investor_choices, wait_sec=5):
            print("[WISDOMTREE] Selected investor type.")
            _try_click_any(driver, ["//button[contains(.,'Enter Site') or contains(.,'Confirm') or contains(.,'Accept')]"], wait_sec=3)
            polite_sleep()
    except:
        pass


def _wait_for_cf_clearance(driver, timeout=20):
    """Waits for the Cloudflare clearance cookie to appear before the page's own data fetches will succeed."""
    start = time.time()
    while time.time() - start < timeout:
        try:
            if any(c.get("name") == "cf_clearance" for c in driver.get_cookies()):
                return True
        except Exception:
            pass
        time.sleep(1)
    return False


def _wisdomtree_history_load_failed(driver):
    """Detects the dialog's own 'unable to load historical data' error state."""
    try:
        return bool(driver.find_elements(
            By.XPATH, "//*[contains(text(),'unable to load historical data')]"
        ))
    except Exception:
        return False


def _wisdomtree_click_history_trigger(driver):
    """Clicks the button that opens the History dialog. Returns True if a trigger was found and clicked."""
    link_selectors = [
        f"//button[normalize-space(text())='{HISTORY_TRIGGER_TEXT}']",
        "//button[contains(normalize-space(.),'View NAV') and contains(normalize-space(.),'History')]",
    ]
    for sel in link_selectors:
        try:
            link = WebDriverWait(driver, 15).until(EC.presence_of_element_located((By.XPATH, sel)))
            driver.execute_script("arguments[0].scrollIntoView({block:'center'});", link)
            time.sleep(0.5)
            driver.execute_script("arguments[0].click();", link)
            print(f"[WISDOMTREE] Triggered history dialog via: {sel}")
            return True
        except Exception as ex:
            print(f"[WISDOMTREE] Selector failed: {sel} -> {ex}")
    return False


def _wisdomtree_open_history_modal(driver):
    """Open the NAV/Market Price/Premium-Discount History dialog on the WisdomTree page."""
    for attempt in range(2):
        if not _wisdomtree_click_history_trigger(driver):
            raise RuntimeError("WisdomTree: History dialog trigger not found.")

        print("[WISDOMTREE] Waiting for history dialog to appear...")
        WebDriverWait(driver, 20).until(
            EC.visibility_of_element_located((By.CSS_SELECTOR, "section[role='dialog']"))
        )

        try:
            WebDriverWait(driver, 25).until(
                EC.presence_of_element_located((By.CSS_SELECTOR, HISTORY_ROW_SELECTOR))
            )
            print("[WISDOMTREE] Table rows detected in dialog.")
            return
        except Exception:
            load_failed = _wisdomtree_history_load_failed(driver)
            if attempt == 0 and load_failed:
                print("[WISDOMTREE] Dialog reported a load failure, closing and retrying...")
                try:
                    driver.find_element(By.XPATH, "//button[normalize-space(text())='Close']").click()
                except Exception:
                    pass
                time.sleep(3)
                continue
            # A Selenium timeout has an empty message; say what was seen instead
            if load_failed:
                raise RuntimeError("the site's own history dialog says it was unable to load "
                                   "historical data (it calls the same API)")
            raise RuntimeError("the history table did not appear in the dialog within 25 s")

    raise RuntimeError("WisdomTree: History table did not load after retry.")


def _wisdomtree_describe_failed_response(status, headers, body):
    """
    Saves the whole non-200 answer to etfs_data and returns a one-line summary.
    Cloudflare's pages say what kind of block it is: an error code such as 1020
    (a firewall rule) or 1010 (the browser's signature), and cf-mitigated is
    'challenge' for a challenge a browser has to solve, absent for a block.
    """
    path = os.path.join(OUTPUT_BASE_DIR, "debug_wisdomtree_api_response.html")
    try:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)
    except Exception as e:
        path = f"(not saved: {e})"

    def grab(pattern):
        m = re.search(pattern, body, re.I | re.S)
        if not m:
            return None
        return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", m.group(1))).strip()[:160] or None

    parts = {
        "title": grab(r"<title[^>]*>(.*?)</title>"),
        "heading": grab(r"<h1[^>]*>(.*?)</h1>") or grab(r"<h2[^>]*>(.*?)</h2>"),
        "cloudflare_error": grab(r'cf-error-code[^>]*>\s*([^<]+)<') or grab(r"Error(?: code)?:?\s*(1\d{3})\b"),
        "cf-mitigated": headers.get("cf-mitigated"),
        "ray_id": headers.get("cf-ray") or grab(r"Ray ID:?(?:\s|<[^>]+>)*([0-9a-f]{16})"),
        "server": headers.get("server"),
    }
    summary = ", ".join(f"{k}={v!r}" for k, v in parts.items() if v)
    return f"status {status}: {summary or 'no details in the answer'} | full answer saved to {path}"


def _wisdomtree_frame_from_rows(data, source, is_api=False):
    """Builds the standard date/nav/market-price frame from [date, nav, price] rows."""
    df = pd.DataFrame(data, columns=["date", "nav", "market price"])
    if is_api:
        df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y%m%d")
    else:
        df = normalize_date_column(df)

    for col in ["nav", "market price"]:
        if is_api:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        else:
            df[col] = (df[col].astype(str)
                       .str.replace("$", "", regex=False)
                       .str.replace(",", "", regex=False)
                       .str.replace("—", "", regex=False)
                       .str.strip())
            df[col] = pd.to_numeric(df[col], errors="coerce")

    print(f"[WISDOMTREE] Parsed {len(df)} rows from {source}")
    return df[["date", "nav", "market price"]]


def _wisdomtree_fetch_history_api(driver):
    """Fetches NAV/market price history directly from WisdomTree's JSON API (reuses the browser's Cloudflare clearance)."""
    js = """
    const url = arguments[0];
    const done = arguments[1];
    fetch(url, {credentials: 'include', headers: {'accept': '*/*'}})
      .then(r => r.text().then(t => {
        const headers = {};
        ['cf-ray', 'cf-mitigated', 'server', 'content-type', 'retry-after'].forEach(k => {
          const v = r.headers.get(k);
          if (v) headers[k] = v;
        });
        done(JSON.stringify({status: r.status, headers: headers, text: t}));
      }))
      .catch(e => done(JSON.stringify({status: -1, headers: {}, text: 'FETCH_ERROR: ' + (e && e.message ? e.message : String(e))})));
    """
    raw = driver.execute_async_script(js, BTCW_HISTORY_API_URL)
    result = json.loads(raw)
    status = result.get("status")
    txt = result.get("text", "")
    if status != 200:
        detail = _wisdomtree_describe_failed_response(status, result.get("headers") or {}, txt)
        print(f"[WISDOMTREE] API answered {detail}")
        raise RuntimeError(f"WisdomTree API answered {detail}")
    print(f"[WISDOMTREE] API fetch status=200 ({len(txt)} bytes)")

    data = json.loads(txt)
    if not isinstance(data, list) or not data:
        raise RuntimeError("WisdomTree: API returned no data")

    rows = []
    for item in data:
        dt = item.get("dt")
        if not dt:
            continue
        rows.append([dt, item.get("nav"), item.get("closePrice")])

    if not rows:
        raise RuntimeError("WisdomTree: Could not parse any rows from API response")

    return _wisdomtree_frame_from_rows(rows, "direct API fetch", is_api=True)


def _wisdomtree_parse_table(driver):
    """Parse the data table within the WisdomTree history dialog into a clean DataFrame."""
    rows = driver.find_elements(By.CSS_SELECTOR, HISTORY_ROW_SELECTOR)
    if not rows:
        raise RuntimeError("WisdomTree: History table not found or empty")

    data = []
    for r in rows:
        cols = r.find_elements(By.TAG_NAME, "td")
        if len(cols) < 3: continue
        # Extract text: Date, NAV, Market Price
        t1, t2, t3 = cols[0].text.strip(), cols[1].text.strip(), cols[2].text.strip()
        if not t1 or "Date" in t1: continue
        data.append([t1, t2, t3])

    if not data:
        raise RuntimeError("WisdomTree: Could not parse any data rows from history dialog")

    return _wisdomtree_frame_from_rows(data, "history dialog")


# ======================== HUMAN BROWSER PATH ========================

def _accept_cookies_human(browser):
    """Dismisses Cookiebot and any country/investor modal with human-ish clicks."""
    if browser.is_visible(COOKIE_ALLOW_SELECTOR):
        # Cookiebot's button sits under the modal overlay; a trusted click is
        # not always enough, so fall back to a DOM click that always lands.
        browser.click(COOKIE_ALLOW_SELECTOR, timeout=5)
        browser.pause(0.4, 0.9)
        if browser.is_visible(COOKIE_ALLOW_SELECTOR):
            browser.click_js(COOKIE_ALLOW_SELECTOR)
        print("[WISDOMTREE] Accepted cookies (human browser).")
        browser.pause()

    if browser.click_button_by_text_js("Continue to US website"):
        print("[WISDOMTREE] Selected the US website.")
        browser.pause()

    for text in ("Individual Investor", "Financial Professional"):
        if browser.click_button_by_text_js(text):
            print(f"[WISDOMTREE] Selected investor type: {text}.")
            browser.pause()
            break


def _wisdomtree_fetch_history_api_human(browser):
    """Same JSON API call, but made from a real Chrome page over minimal CDP."""
    status, txt = browser.fetch_text(BTCW_HISTORY_API_URL)
    if status != 200:
        detail = _wisdomtree_describe_failed_response(status, {}, txt)
        print(f"[WISDOMTREE] API answered {detail}")
        raise RuntimeError(f"WisdomTree API answered {detail}")
    print(f"[WISDOMTREE] API fetch status=200 ({len(txt)} bytes)")

    data = json.loads(txt)
    if not isinstance(data, list) or not data:
        raise RuntimeError("WisdomTree: API returned no data")

    rows = []
    for item in data:
        dt = item.get("dt")
        if not dt:
            continue
        rows.append([dt, item.get("nav"), item.get("closePrice")])

    if not rows:
        raise RuntimeError("WisdomTree: Could not parse any rows from API response")

    return _wisdomtree_frame_from_rows(rows, "direct API fetch (human browser)", is_api=True)


def _wisdomtree_open_history_modal_human(browser):
    """Opens the history dialog by clicking the same button a person would."""
    clicked = browser.click_button_by_text(HISTORY_TRIGGER_TEXT, timeout=10)
    if clicked:
        # Smooth scrolling can make the trusted click land a few pixels off;
        # if the dialog did not open, retry with a plain DOM click.
        time.sleep(1.5)
        dialog_open = browser.evaluate(
            "!!document.querySelector(\"section[role='dialog']\")"
        )
        if not dialog_open:
            print("[WISDOMTREE] Trusted click did not open the dialog, retrying via DOM...")
            clicked = browser.click_button_by_text_js(HISTORY_TRIGGER_TEXT)
    else:
        clicked = browser.click_button_by_text_js(HISTORY_TRIGGER_TEXT)
    if not clicked:
        raise RuntimeError("WisdomTree: History dialog trigger not found.")
    print("[WISDOMTREE] Triggered history dialog (human browser).")

    deadline = time.time() + 30
    while time.time() < deadline:
        if browser.rows(HISTORY_ROW_SELECTOR):
            print("[WISDOMTREE] Table rows detected in dialog.")
            return
        if "unable to load historical data" in browser.text().lower():
            raise RuntimeError("the site's own history dialog says it was unable to load "
                               "historical data (it calls the same API)")
        time.sleep(0.6)
    raise RuntimeError("the history table did not appear in the dialog within 30 s")


def _wisdomtree_parse_table_human(browser):
    """Parses the history dialog rows read from the page DOM."""
    rows = browser.rows(HISTORY_ROW_SELECTOR)
    if not rows:
        raise RuntimeError("WisdomTree: History table not found or empty")

    data = []
    for cols in rows:
        if len(cols) < 3:
            continue
        t1, t2, t3 = cols[0].strip(), cols[1].strip(), cols[2].strip()
        if not t1 or "Date" in t1:
            continue
        data.append([t1, t2, t3])

    if not data:
        raise RuntimeError("WisdomTree: Could not parse any data rows from history dialog")

    return _wisdomtree_frame_from_rows(data, "history dialog (human browser)")


def _wisdomtree_process_with_human(browser, etf, site_url):
    name = etf["name"]
    base = os.path.splitext(etf["output_filename"])[0]
    print(f"\n[ETF] Processing {name} (WisdomTree – Modal NAV/Px/Discount) → output .{SAVE_FORMAT}")
    print("=" * 50)

    try:
        title = browser.open(site_url)
        print(f"[WISDOMTREE] Page title: {title!r} | url: {browser.evaluate('location.href')}")
        browser.pause()

        _accept_cookies_human(browser)
        browser.human_activity()
        browser.pause()

        try:
            info = browser.evaluate(
                "({webdriver: navigator.webdriver, userAgent: navigator.userAgent, "
                "language: navigator.language, url: location.href})"
            )
            print(f"[WISDOMTREE] Browser as the site sees it: {info}")
        except Exception as e:
            print(f"[WISDOMTREE] Could not read browser info: {e}")

        shot_path = os.path.join(OUTPUT_BASE_DIR, "debug_wisdomtree_after_cookies.png")
        if browser.screenshot(shot_path):
            print(f"[WISDOMTREE] Screenshot after cookies: {shot_path}")

        if "sorry, you have been blocked" in browser.text().lower():
            print("[WISDOMTREE] Warning: Cloudflare showed its block page to the browser.")

        # Step 1: Try the JSON API directly (same request the site's dialog makes)
        df = None
        api_error = None
        try:
            df = _wisdomtree_fetch_history_api_human(browser)
        except Exception as e:
            api_error = str(e)
            print("[WISDOMTREE] Direct API fetch failed -> falling back to modal parsing")

        # Step 2: Fall back to opening the history dialog and parsing its table
        if df is None:
            try:
                _wisdomtree_open_history_modal_human(browser)
                df = _wisdomtree_parse_table_human(browser)
            except Exception as e:
                raise RuntimeError(f"{api_error}; history dialog: {e}") from e

        save_dataframe(df, base, sheet_name="Historical")
        print(f"[SUCCESS] ✓ WisdomTree processed ({name})")
        return True, None

    except Exception as e:
        msg = f"Error: {e}"
        print(f"[WISDOMTREE ERROR] {msg}")
        try:
            shot_err = os.path.join(OUTPUT_BASE_DIR, "debug_wisdomtree_error.png")
            if browser.screenshot(shot_err):
                print(f"[WISDOMTREE] Error screenshot saved: {shot_err}")
        except Exception:
            pass
        return False, msg


def _wisdomtree_process_with_selenium(etf, site_url):
    """Legacy path: dedicated undetected-chromedriver instance (kept as a fallback)."""
    name = etf["name"]
    base = os.path.splitext(etf["output_filename"])[0]
    print(f"\n[ETF] Processing {name} (WisdomTree – Modal NAV/Px/Discount) → output .{SAVE_FORMAT}")
    print("=" * 50)

    print("[WISDOMTREE] Creating dedicated undetected-chromedriver instance...")

    dedicated_driver = None
    try:
        headless = _wisdomtree_headless()

        # Use setup_driver from helpers to ensure Chrome version detection and anti-bot patches
        dedicated_driver = setup_driver(headless=headless)
        print(f"[WISDOMTREE] ✅ driver initialized via helpers (headless={headless})")

        dedicated_driver.get(site_url)
        polite_sleep()

        accept_cookies_wisdomtree(dedicated_driver)
        polite_sleep()

        got_clearance = _wait_for_cf_clearance(dedicated_driver, timeout=20)
        print(f"[WISDOMTREE] Cloudflare clearance cookie present: {got_clearance}")

        # Diagnostic: what the browser shows the site about itself
        try:
            info = dedicated_driver.execute_script(
                "return {webdriver: navigator.webdriver, userAgent: navigator.userAgent, "
                "language: navigator.language, url: location.href};")
            print(f"[WISDOMTREE] Browser as the site sees it: {info}")
        except Exception as e:
            print(f"[WISDOMTREE] Could not read browser info: {e}")

        # Diagnostic: Screen after cookies
        shot_path = os.path.join(OUTPUT_BASE_DIR, "debug_wisdomtree_after_cookies.png")
        dedicated_driver.save_screenshot(shot_path)
        print(f"[WISDOMTREE] Screenshot after cookies: {shot_path}")

        # Step 1: Try the JSON API directly (reuses the browser's Cloudflare clearance cookie)
        df = None
        api_error = None
        try:
            df = _wisdomtree_fetch_history_api(dedicated_driver)
        except Exception as e:
            api_error = str(e)
            print("[WISDOMTREE] Direct API fetch failed -> falling back to modal parsing")

        # Step 2: Fall back to opening the history dialog and parsing its table
        if df is None:
            try:
                _wisdomtree_open_history_modal(dedicated_driver)
                df = _wisdomtree_parse_table(dedicated_driver)
            except Exception as e:
                raise RuntimeError(f"{api_error}; history dialog: {e}") from e

        save_dataframe(df, base, sheet_name="Historical")
        print(f"[SUCCESS] ✓ WisdomTree processed ({name})")
        return True, None

    except ImportError:
        msg = "undetected-chromedriver not installed. Run: pip install undetected-chromedriver"
        print(f"[WISDOMTREE ERROR] {msg}")
        return False, msg
    except Exception as e:
        msg = f"Error: {e}"
        print(f"[WISDOMTREE ERROR] {msg}")
        # Diagnostic: Screen on error (one file, overwritten, so they don't pile up)
        try:
            shot_err = os.path.join(OUTPUT_BASE_DIR, "debug_wisdomtree_error.png")
            dedicated_driver.save_screenshot(shot_err)
            print(f"[WISDOMTREE] Error screenshot saved: {shot_err}")
        except:
            pass
        return False, msg
    finally:
        if dedicated_driver:
            try:
                dedicated_driver.quit()
                print("[WISDOMTREE] Dedicated driver closed")
            except:
                pass


def process_single_etf_wisdomtree(driver, etf, site_url):
    """
    Main process to scrape a single WisdomTree ETF.

    IMPORTANT: this ignores the passed driver and opens a real Chrome process
    (no chromedriver) controlled over a minimal DevTools connection. Cloudflare
    blocks the API as soon as it sees the automation surface, but lets a normal
    Chrome running on the same machine through. If that browser cannot be
    started, it falls back to the old undetected-chromedriver path.
    """
    try:
        from core.utils.human_browser import HumanBrowser
        browser = HumanBrowser(headless=_wisdomtree_headless()).start()
    except Exception as e:
        print(f"[WISDOMTREE] Human browser unavailable: {e}")
        print("[WISDOMTREE] Falling back to undetected-chromedriver...")
        return _wisdomtree_process_with_selenium(etf, site_url)

    try:
        return _wisdomtree_process_with_human(browser, etf, site_url)
    finally:
        try:
            browser.close()
            print("[WISDOMTREE] Human browser closed")
        except Exception:
            pass


def main():
    """Standalone execution entry point."""
    etf = {"name": "WisdomTree Bitcoin Fund (BTCW)", "output_filename": "btcw_dailynav.xlsx"}
    site_url = "https://www.wisdomtree.com/investments/etfs/crypto/btcw"

    ok, err = process_single_etf_wisdomtree(None, etf, site_url)
    if ok:
        print("[STANDALONE] WisdomTree processed successfully.")
    else:
        print(f"[STANDALONE] WisdomTree failed: {err}")


if __name__ == "__main__":
    main()
