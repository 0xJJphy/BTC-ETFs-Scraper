"""
human_browser.py
-------------------------------------------------------
A very small, deliberately "boring" Chrome driver.

Cloudflare no longer blocks WisdomTree by IP: a normal Chrome opened by hand
from the same machine gets the NAV history JSON without problems, while the
same Chromium launched through chromedriver/Selenium gets "Sorry, you have
been blocked" from /api. The difference is the automation surface, not Tor.

So instead of driving Chrome with webdriver we launch the real browser as a
plain OS process and talk to it over the DevTools protocol using only
Runtime.evaluate (plus real Input events for clicks and scrolling). No
Runtime.enable, no Page.enable, no Network.enable, no chromedriver.

The public API is intentionally tiny:
    browser = HumanBrowser()
    browser.open(url)
    status, text = browser.fetch_text(api_url)
    browser.click("selector") / browser.click_button_by_text("View NAV...")
    browser.rows("section[role='dialog'] table tr[data-key]")
    browser.close()
"""

from __future__ import annotations

import json
import os
import random
import shutil
import subprocess
import tempfile
import time
import urllib.request
from typing import Any, Optional

try:
    import websocket  # websocket-client
except ImportError:  # pragma: no cover - reported by callers
    websocket = None

_PREFIX = "[HUMAN]"

_CHROME_CANDIDATES = [
    os.environ.get("ETF_CHROME_BIN", ""),
    os.environ.get("CHROME_BIN", ""),
    "/usr/bin/google-chrome",
    "/usr/bin/google-chrome-stable",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/usr/local/bin/google-chrome",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
]


def find_chrome_binary() -> Optional[str]:
    """Returns the Chrome/Chromium executable, or None."""
    for cand in _CHROME_CANDIDATES:
        if cand and os.path.isfile(cand):
            return cand
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        path = shutil.which(name)
        if path:
            return path
    return None


class HumanBrowser:
    """A real Chrome process controlled through minimal CDP calls."""

    def __init__(
        self,
        profile_dir: Optional[str] = None,
        chrome_binary: Optional[str] = None,
        headless: bool = False,
        window_size: tuple[int, int] = (1366, 900),
        ephemeral_profile: bool = True,
    ):
        if websocket is None:
            raise RuntimeError("websocket-client is not installed (pip install websocket-client)")

        self.chrome_binary = chrome_binary or find_chrome_binary()
        if not self.chrome_binary:
            raise RuntimeError("Chrome/Chromium executable not found")

        profile_dir = profile_dir or os.environ.get("ETF_CHROME_PROFILE_DIR")
        self._ephemeral = ephemeral_profile
        if profile_dir:
            self.profile_dir = os.path.abspath(profile_dir)
            self._ephemeral = False
        else:
            base = os.environ.get("ETF_CHROME_PROFILE_ROOT", tempfile.gettempdir())
            self.profile_dir = tempfile.mkdtemp(prefix="btc-etf-chrome-", dir=base)
        os.makedirs(self.profile_dir, exist_ok=True)

        self.headless = headless
        self.window_size = window_size
        self.proc: Optional[subprocess.Popen] = None
        self.ws = None
        self._next_id = 0
        self._log_prefix = _PREFIX
        if headless:
            print(f"{self._log_prefix} WARNING: headless Chrome is usually blocked by Cloudflare")

    # ------------------------------------------------------------------ setup
    def _args(self) -> list[str]:
        width, height = self.window_size
        args = [
            self.chrome_binary,
            f"--user-data-dir={self.profile_dir}",
            "--remote-debugging-port=0",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-blink-features=AutomationControlled",
            "--disable-background-networking",
            f"--window-size={width},{height}",
            "--lang=en-US",
            "--hide-crash-restore-bubble",
            "about:blank",
        ]
        if self.headless:
            # Only used when there is no display at all (Docker uses Xvfb).
            args.insert(1, "--headless=new")
        proxy = os.environ.get("ETF_PROXY_SERVER", "").strip()
        if proxy:
            args.insert(1, f"--proxy-server={proxy}")
        if os.name != "nt":
            args[1:1] = ["--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu"]
        return args

    def start(self) -> "HumanBrowser":
        print(f"{self._log_prefix} launching {self.chrome_binary} (profile={self.profile_dir})")
        env = dict(os.environ)
        # Keep Chrome quiet and out of the way.
        env.setdefault("CHROME_HEADLESS", "0")
        creationflags = 0
        if os.name == "nt":
            creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        self.proc = subprocess.Popen(
            self._args(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
            creationflags=creationflags,
        )

        port = self._wait_for_devtools_port(timeout=40)
        if not port:
            raise RuntimeError("Chrome did not open its DevTools port")

        ws_url = self._wait_for_page_ws(port, timeout=20)
        if not ws_url:
            raise RuntimeError("Chrome did not expose a page target")

        try:
            self.ws = websocket.create_connection(
                ws_url, timeout=30, suppress_origin=True
            )
        except TypeError:
            self.ws = websocket.create_connection(ws_url, timeout=30)
        print(f"{self._log_prefix} Chrome ready on port {port}")
        return self

    def _wait_for_devtools_port(self, timeout: float) -> Optional[int]:
        port_file = os.path.join(self.profile_dir, "DevToolsActivePort")
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                raise RuntimeError(f"Chrome exited early (code {self.proc.returncode})")
            try:
                with open(port_file, "r", encoding="utf-8") as fh:
                    first = fh.readline().strip()
                if first.isdigit():
                    return int(first)
            except OSError:
                pass
            time.sleep(0.25)
        return None

    def _wait_for_page_ws(self, port: int, timeout: float) -> Optional[str]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/json", timeout=2) as resp:
                    tabs = json.loads(resp.read().decode("utf-8"))
                for tab in tabs:
                    if tab.get("type") == "page":
                        return tab.get("webSocketDebuggerUrl")
            except Exception:
                pass
            time.sleep(0.3)
        return None

    # ------------------------------------------------------------- CDP plumbing
    def send(self, method: str, params: Optional[dict] = None) -> dict:
        if not self.ws:
            raise RuntimeError("browser is not connected")
        self._next_id += 1
        msg_id = self._next_id
        self.ws.send(json.dumps({"id": msg_id, "method": method, "params": params or {}}))
        while True:
            raw = self.ws.recv()
            data = json.loads(raw)
            if data.get("id") != msg_id:
                continue  # event, ignore
            if "error" in data:
                raise RuntimeError(f"CDP {method} failed: {data['error']}")
            return data.get("result", {})

    def evaluate(self, expression: str, await_promise: bool = False) -> Any:
        result = self.send(
            "Runtime.evaluate",
            {
                "expression": expression,
                "returnByValue": True,
                "awaitPromise": await_promise,
            },
        )
        res = result.get("result", {})
        if result.get("exceptionDetails"):
            raise RuntimeError(str(result["exceptionDetails"])[:300])
        return res.get("value")

    # ------------------------------------------------------------------ helpers
    def pause(self, min_s: float = 0.6, max_s: float = 1.8) -> None:
        time.sleep(random.uniform(min_s, max_s))

    def open(self, url: str, timeout: float = 45) -> str:
        """Navigates to *url* like a person typing it in the address bar."""
        from urllib.parse import urlparse

        want_host = urlparse(url).netloc.lower()
        self.evaluate(f"location.href = {json.dumps(url)}")
        deadline = time.time() + timeout
        last_title = ""
        while time.time() < deadline:
            try:
                href = (self.evaluate("location.href") or "").lower()
                # Ignore the old document still being visible right after the
                # assignment: wait until the tab is actually on the new host.
                if want_host and want_host not in href:
                    time.sleep(0.3)
                    continue
                state = self.evaluate("document.readyState")
                title = self.evaluate("document.title") or ""
                last_title = title or last_title
                # Cloudflare's interstitial is titled "Just a moment..."
                if state == "complete" and title and "just a moment" not in title.lower():
                    self.pause(0.8, 1.8)
                    return title
            except Exception:
                pass
            time.sleep(0.5)
        return last_title

    def wait_for_text(self, needle: str, timeout: float = 25) -> bool:
        deadline = time.time() + timeout
        lowered = needle.lower()
        while time.time() < deadline:
            try:
                body = (self.evaluate("document.body ? document.body.innerText : ''") or "").lower()
                if lowered in body:
                    return True
            except Exception:
                pass
            time.sleep(0.5)
        return False

    def mouse_move(self, x: float, y: float, steps: int = 6) -> None:
        """Moves the real cursor in small steps (trusted CDP mouse events)."""
        for i in range(1, steps + 1):
            px = x + random.uniform(-2, 2)
            py = y + random.uniform(-2, 2)
            try:
                self.send(
                    "Input.dispatchMouseEvent",
                    {"type": "mouseMoved", "x": px, "y": py, "button": "none"},
                )
            except Exception:
                return
            time.sleep(random.uniform(0.02, 0.08))
        # The target position is reached on the last step.
        try:
            self.send(
                "Input.dispatchMouseEvent",
                {"type": "mouseMoved", "x": x, "y": y, "button": "none"},
            )
        except Exception:
            pass

    def human_activity(self) -> None:
        """Small random scrolls and mouse movement, like a person reading."""
        width, _ = self.window_size
        try:
            self.mouse_move(random.uniform(80, width - 80), random.uniform(120, 500))
        except Exception:
            pass
        for _ in range(random.randint(1, 2)):
            try:
                self.send(
                    "Input.dispatchMouseEvent",
                    {
                        "type": "mouseWheel",
                        "x": random.uniform(100, width - 100),
                        "y": random.uniform(150, 600),
                        "deltaX": 0,
                        "deltaY": random.randint(120, 320),
                    },
                )
            except Exception:
                pass
            self.pause(0.6, 1.4)
        try:
            self.mouse_move(random.uniform(80, width - 80), random.uniform(120, 500))
        except Exception:
            pass

    def _element_center(self, selector: str) -> Optional[dict]:
        js = """
        (() => {
          const els = Array.from(document.querySelectorAll(%s));
          for (const el of els) {
            const r = el.getBoundingClientRect();
            if (r.width < 2 || r.height < 2) continue;
            const s = getComputedStyle(el);
            if (s.display === 'none' || s.visibility === 'hidden' || s.pointerEvents === 'none') continue;
            el.scrollIntoView({block:'center', inline:'center'});
            const r2 = el.getBoundingClientRect();
            const x = r2.x + r2.width / 2;
            const y = r2.y + r2.height / 2;
            const top = document.elementFromPoint(x, y);
            if (top && (top === el || el.contains(top))) return {x: x, y: y};
          }
          return null;
        })()
        """ % json.dumps(selector)
        try:
            center = self.evaluate(js)
        except Exception:
            return None
        if not center:
            return None
        return center

    def click(self, selector: str, timeout: float = 12) -> bool:
        """Trusted mouse click on the first element matching *selector*."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            center = self._element_center(selector)
            if center:
                self.pause(0.3, 0.8)
                self.mouse_move(center["x"], center["y"])
                self.pause(0.15, 0.4)
                for etype in ("mousePressed", "mouseReleased"):
                    try:
                        self.send(
                            "Input.dispatchMouseEvent",
                            {
                                "type": etype,
                                "x": center["x"],
                                "y": center["y"],
                                "button": "left",
                                "clickCount": 1,
                            },
                        )
                    except Exception:
                        return False
                    time.sleep(random.uniform(0.05, 0.12))
                self.pause(0.5, 1.2)
                return True
            time.sleep(0.4)
        return False

    def click_js(self, selector: str) -> bool:
        """DOM click fallback for elements that ignore synthetic mouse events."""
        try:
            return bool(
                self.evaluate(
                    "(() => { const el = document.querySelector(%s);"
                    " if (!el) return false; el.click(); return true; })()"
                    % json.dumps(selector)
                )
            )
        except Exception:
            return False

    def is_present(self, selector: str) -> bool:
        try:
            return bool(self.evaluate("!!document.querySelector(%s)" % json.dumps(selector)))
        except Exception:
            return False

    def is_visible(self, selector: str) -> bool:
        js = """
        (() => {
          const el = document.querySelector(%s);
          if (!el) return false;
          const r = el.getBoundingClientRect();
          if (r.width < 2 || r.height < 2) return false;
          const s = getComputedStyle(el);
          return s.display !== 'none' && s.visibility !== 'hidden' && s.opacity !== '0';
        })()
        """ % json.dumps(selector)
        try:
            return bool(self.evaluate(js))
        except Exception:
            return False

    def click_button_by_text(self, text: str, timeout: float = 12) -> bool:
        """Clicks the first visible <button>/<a> whose visible text equals *text*."""
        js = """
        (() => {
          const wanted = %s;
          const candidates = Array.from(document.querySelectorAll('button, a'));
          for (const el of candidates) {
            if ((el.innerText || '').trim() !== wanted) continue;
            const r = el.getBoundingClientRect();
            if (r.width < 2 || r.height < 2) continue;
            const s = getComputedStyle(el);
            if (s.display === 'none' || s.visibility === 'hidden' || s.pointerEvents === 'none') continue;
            el.scrollIntoView({block:'center'});
            const r2 = el.getBoundingClientRect();
            const x = r2.x + r2.width / 2;
            const y = r2.y + r2.height / 2;
            const top = document.elementFromPoint(x, y);
            if (top && (top === el || el.contains(top))) return {x: x, y: y};
          }
          return null;
        })()
        """ % json.dumps(text)
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                center = self.evaluate(js)
            except Exception:
                center = None
            if center:
                self.pause(0.3, 0.8)
                self.mouse_move(center["x"], center["y"])
                self.pause(0.15, 0.4)
                for etype in ("mousePressed", "mouseReleased"):
                    try:
                        self.send(
                            "Input.dispatchMouseEvent",
                            {
                                "type": etype,
                                "x": center["x"],
                                "y": center["y"],
                                "button": "left",
                                "clickCount": 1,
                            },
                        )
                    except Exception:
                        return False
                    time.sleep(random.uniform(0.05, 0.12))
                self.pause(0.5, 1.2)
                return True
            time.sleep(0.4)
        return False

    def click_button_by_text_js(self, text: str) -> bool:
        """DOM click fallback for buttons/links whose text may be hard to hit."""
        js = """
        (() => {
          const wanted = %s;
          const el = Array.from(document.querySelectorAll('button, a'))
            .find(e => (e.innerText || '').trim() === wanted);
          if (!el) return false;
          el.scrollIntoView({block:'center'});
          el.click();
          return true;
        })()
        """ % json.dumps(text)
        try:
            return bool(self.evaluate(js))
        except Exception:
            return False

    def text(self) -> str:
        try:
            return self.evaluate("document.body ? document.body.innerText : ''") or ""
        except Exception:
            return ""

    def fetch_text(self, url: str, accept: str = "*/*") -> tuple[int, str]:
        """Performs a same-session fetch from inside the page, like the site does."""
        js = """
        (async () => {
          try {
            const r = await fetch(%s, {credentials: 'include', headers: {'accept': %s}});
            const t = await r.text();
            return JSON.stringify({status: r.status, text: t});
          } catch (e) {
            return JSON.stringify({status: -1, text: 'FETCH_ERROR: ' + (e && e.message ? e.message : String(e))});
          }
        })()
        """ % (json.dumps(url), json.dumps(accept))
        raw = self.evaluate(js, await_promise=True)
        data = json.loads(raw)
        return int(data.get("status", -1)), data.get("text", "")

    def rows(self, selector: str) -> list[list[str]]:
        """Returns the text cells of all elements matching *selector* (a table row)."""
        js = """
        (() => {
          const rows = Array.from(document.querySelectorAll(%s));
          return JSON.stringify(rows.map(r => Array.from(r.querySelectorAll('td')).map(td => (td.innerText || '').trim())));
        })()
        """ % json.dumps(selector)
        try:
            raw = self.evaluate(js)
            return json.loads(raw or "[]")
        except Exception:
            return []

    def screenshot(self, path: str) -> bool:
        try:
            result = self.send("Page.captureScreenshot", {"format": "png"})
            import base64

            with open(path, "wb") as fh:
                fh.write(base64.b64decode(result.get("data", "")))
            return True
        except Exception:
            return False

    # ------------------------------------------------------------------ cleanup
    def close(self) -> None:
        try:
            if self.ws:
                try:
                    self.send("Browser.close")
                except Exception:
                    pass
                try:
                    self.ws.close()
                except Exception:
                    pass
                self.ws = None
        finally:
            if self.proc:
                try:
                    self.proc.wait(timeout=10)
                except Exception:
                    try:
                        self.proc.terminate()
                        self.proc.wait(timeout=5)
                    except Exception:
                        try:
                            self.proc.kill()
                        except Exception:
                            pass
                self.proc = None
            if self._ephemeral:
                shutil.rmtree(self.profile_dir, ignore_errors=True)
                self.profile_dir = ""

    def __enter__(self) -> "HumanBrowser":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
