"""
keep_streamlit_awake.py — Streamlit Community Cloud app ko sone (hibernate) se bachao.

Streamlit free app 12 ghante bina visitor ke so jata hai. Sirf HTTP GET/ping kaam nahi karta
(wo sirf static HTML shell deta hai, app ka Python process start nahi hota). Isliye asli browser
(Playwright / headless Chromium) se app kholte hain:
  • app soya hua ho  → "Yes, get this app back up!" button dabate hain aur app ke jagne ka intezaar
  • app jaga hua ho  → page khulta hai, WebSocket connect hota hai (ye 'traffic' ginta hai)
Phir kuch second page khula rakhte hain.

Env:
  STREAMLIT_APP_URL   (zaroori)  jaise https://your-app.streamlit.app
  WAKE_TIMEOUT_SEC    (optional, default 300)  app ke jagne tak max intezaar
  HOLD_SECONDS        (optional, default 30)   app ready hone ke baad page kitni der khula rakhein
"""
import os
import re
import sys
import time
from datetime import datetime

from playwright.sync_api import sync_playwright

URL          = os.environ.get("STREAMLIT_APP_URL", "").strip().rstrip("/")
WAKE_TIMEOUT = int(os.environ.get("WAKE_TIMEOUT_SEC", "300"))
HOLD_SECONDS = int(os.environ.get("HOLD_SECONDS", "30"))

WAKE_BTN_RE  = re.compile(r"get this app back up", re.I)
APP_SELECTOR = '[data-testid="stApp"]'


def log(msg: str):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _frames(page):
    """Main page + saare iframes (Streamlit Cloud app kabhi iframe ke andar hota hai)."""
    return [page] + [f for f in page.frames if f != page.main_frame]


def _click_wake_button(page) -> bool:
    for fr in _frames(page):
        try:
            btn = fr.get_by_role("button", name=WAKE_BTN_RE)
            if btn.count() > 0 and btn.first.is_visible():
                btn.first.click(timeout=5000)
                return True
        except Exception:
            continue
    return False


def _app_ready(page) -> bool:
    for fr in _frames(page):
        try:
            if fr.locator(APP_SELECTOR).count() > 0:
                return True
        except Exception:
            continue
    return False


def main() -> int:
    if not URL:
        log("❌ STREAMLIT_APP_URL set nahi hai (GitHub → Settings → Secrets and variables → Actions → Variables).")
        return 1

    log(f"App URL: {URL}")
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1280, "height": 800})
        try:
            page.goto(URL, wait_until="domcontentloaded", timeout=60_000)

            if "/-/auth" in page.url or "share.streamlit.io/-/auth" in page.url:
                log("❌ App PRIVATE hai (Streamlit login maang raha hai). Is tarike se jaga nahi sakte — "
                    "app ko Public karo (App settings → Sharing) ya doosra tarika use karo.")
                return 1

            woke        = False
            deadline    = time.monotonic() + WAKE_TIMEOUT
            ready       = False
            while time.monotonic() < deadline:
                if _click_wake_button(page):
                    if not woke:
                        log("😴 App so raha tha → 'get this app back up' dabaya, jagne ka intezaar...")
                    woke = True
                    time.sleep(5)
                    continue
                if _app_ready(page):
                    ready = True
                    break
                time.sleep(3)

            if not ready:
                snippet = ""
                try:
                    snippet = page.inner_text("body")[:300].replace("\n", " ")
                except Exception:
                    pass
                log(f"❌ {WAKE_TIMEOUT}s mein app ready nahi hua. Page title: {page.title()!r} | text: {snippet!r}")
                return 1

            log("✅ App jaga hua hai" + (" (abhi jagaya)" if woke else " (pehle se jaga tha)")
                + f" — {HOLD_SECONDS}s page khula rakh raha hu (WebSocket traffic ke liye)")
            time.sleep(HOLD_SECONDS)
            log("Done.")
            return 0
        finally:
            browser.close()


if __name__ == "__main__":
    sys.exit(main())
