"""Open autoplius.lt and click the 'similar listings' checkbox on a listing page.

Uses nodriver (successor to undetected-chromedriver). Speaks CDP directly to
Chrome — no ChromeDriver binary, no WebDriver protocol. Keeps the RTX 4070
GPU path (Xvfb + --use-angle=gl) and a persistent profile for cookie reuse.

Run inside the Linux Airflow container with Xvfb :99 running and DISPLAY set.
"""
import os
import sys
import time
import subprocess
import importlib.util

# ---------------------------------------------------------------------------
# Import guard
# ---------------------------------------------------------------------------
def _check_imports():
    script_dir = os.path.dirname(os.path.abspath(__file__))

    for name in list(sys.modules):
        if name == "nodriver" or name.startswith("nodriver."):
            del sys.modules[name]

    clean = []
    for p in sys.path:
        base = os.path.realpath(p or os.getcwd())
        if os.path.exists(os.path.join(base, "nodriver.py")) or \
           os.path.isdir(os.path.join(base, "nodriver")):
            continue
        clean.append(p)
    sys.path[:] = clean

    spec = importlib.util.find_spec("nodriver")
    if spec is None or "site-packages" not in (spec.origin or ""):
        sys.exit(
            f"nodriver is not importable from site-packages.\n"
            f"  interpreter: {sys.executable}\n"
            f"  resolves to: {spec and spec.origin}\n"
            "Fix: python -m pip install --upgrade nodriver"
        )


# _check_imports()

import psutil
import nodriver as uc
from nodriver.core.connection import ProtocolException

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
HOMEPAGE = "https://www.autoplius.lt/"
LISTINGS_URL = "https://www.autoplius.lt/skelbimai/naudoti-automobiliai"

RATE_LIMIT_PHRASE = "viršijote leistiną šio puslapio peržiūros limitą"
RATE_LIMIT_FORM_SEL = "form.js-rate-limit-form"

SIMILAR_XPATHS = [
    "//div/div/div[1]/div/label/span[1]",
    "//label[contains(., 'Panaš')]//span[1]",
    "//input[@type='checkbox']/following-sibling::span[1]",
]

BROWSER_PATH = "/usr/local/bin/google-chrome"

PROFILE_DIR = os.environ.get(
    "CHROME_PROFILE_DIR",
    "/opt/airflow/chrome-profile",
)
PROFILE_READY_MARKER = os.path.join(PROFILE_DIR, ".profile_ready")

WARMUP_SITES = [
    "https://www.google.com",
    "https://www.wikipedia.org",
    "https://www.youtube.com",
]

XVFB_DISPLAY = ":99"


# ---------------------------------------------------------------------------
# Xvfb
# ---------------------------------------------------------------------------
def _xvfb_is_running():
    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            name = (proc.info["name"] or "").lower()
            if "xvfb" not in name:
                continue
            cmd = " ".join(proc.info["cmdline"] or [])
            if XVFB_DISPLAY in cmd:
                return True
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return False


def ensure_xvfb():
    if os.environ.get("DISPLAY"):
        print(f"DISPLAY already set to {os.environ['DISPLAY']}")
        return
    if not _xvfb_is_running():
        print(f"starting Xvfb on {XVFB_DISPLAY}...")
        subprocess.Popen(
            ["Xvfb", XVFB_DISPLAY, "-screen", "0", "1920x1080x24", "-ac"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(2)
    else:
        print(f"Xvfb already running on {XVFB_DISPLAY}")
    os.environ["DISPLAY"] = XVFB_DISPLAY
    print(f"DISPLAY set to {XVFB_DISPLAY}")


# ---------------------------------------------------------------------------
# Profile management
# ---------------------------------------------------------------------------
def _remove_profile_locks():
    if not os.path.isdir(PROFILE_DIR):
        return
    for name in ("SingletonLock", "SingletonSocket", "SingletonCookie"):
        p = os.path.join(PROFILE_DIR, name)
        try:
            if os.path.lexists(p):
                os.remove(p)
                print(f"  removed stale {name}")
        except OSError:
            pass


def _profile_is_ready():
    return os.path.exists(PROFILE_READY_MARKER)


def _mark_profile_ready():
    try:
        with open(PROFILE_READY_MARKER, "w") as f:
            f.write("ready\n")
        print(f"profile marked ready: {PROFILE_READY_MARKER}")
    except OSError as e:
        print(f"could not write profile marker: {e}")


def _prepare_profile_dir():
    try:
        os.makedirs(PROFILE_DIR, exist_ok=True)
    except PermissionError:
        sys.exit(f"cannot create/write {PROFILE_DIR}. Set CHROME_PROFILE_DIR.")
    if not os.access(PROFILE_DIR, os.W_OK):
        sys.exit(f"{PROFILE_DIR} not writable.")


# ---------------------------------------------------------------------------
# Page helpers (async)
# ---------------------------------------------------------------------------
async def _body_text(tab):
    try:
        return (await tab.evaluate("document.body ? document.body.innerText : ''")) or ""
    except Exception:
        return ""


async def _on_rate_limit_page(tab):
    text = (await _body_text(tab)).lower()
    if RATE_LIMIT_PHRASE in text:
        return True
    try:
        forms = await tab.select_all(RATE_LIMIT_FORM_SEL)
        return bool(forms)
    except Exception:
        return False


async def wait_for_turnstile_auto_submit(tab, timeout=60):
    if not await _on_rate_limit_page(tab):
        return True
    print("Waiting for Turnstile to auto-submit...")
    deadline = time.time() + timeout
    start_url = tab.url
    while time.time() < deadline:
        await tab.sleep(2)
        try:
            if tab.url != start_url:
                print("Escaped rate-limit page ->", tab.url)
                return True
            if not await _on_rate_limit_page(tab):
                print("Rate-limit form gone (page changed in place)")
                return True
        except Exception:
            continue
    print(f"Turnstile did not auto-submit within {timeout}s")
    return False


async def find_first_clickable(tab, xpaths, timeout=10):
    for xp in xpaths:
        try:
            el = await tab.xpath(xp, timeout=timeout)
            if el is not None:
                print(f"  found element for XPath: {xp}")
                return el, xp
        except Exception as e:
            print(f"  xpath error for {xp}: {type(e).__name__}: {e}")
    return None, None


async def click_element(el):
    try:
        await el.click()
        return True
    except Exception as e:
        print(f"  click failed: {type(e).__name__}: {e}")
        return False


async def check_and_click_similar_on_load(tab, timeout=30):
    el, xp = await find_first_clickable(tab, SIMILAR_XPATHS, timeout=timeout)
    if el is not None and await click_element(el):
        print(f"Clicked matching element: {xp}")
        return True
    print("No clickable 'similar' element found on this page.")
    return False


# ---------------------------------------------------------------------------
# Main (async)
# ---------------------------------------------------------------------------
async def main_async():
    ensure_xvfb()
    _prepare_profile_dir()
    _remove_profile_locks()

    fresh = not _profile_is_ready()
    print(f"profile: {PROFILE_DIR}  (fresh={fresh})")

    print("starting nodriver...")
    browser = await uc.start(
        headless=False,
        user_data_dir=PROFILE_DIR,
        browser_executable_path=BROWSER_PATH,
        browser_args=[
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--window-size=1920,1080",
            "--ignore-gpu-blocklist",
            "--enable-webgl",
            "--enable-gpu",
            "--use-angle=gl",           # → D3D12 → RTX 4070
        ],
        no_sandbox=True,
    )
    print("browser started")

    tab = await browser.get(HOMEPAGE)
    await tab.sleep(1)

    # Diagnostics
    try:
        wd = await tab.evaluate("navigator.webdriver")
        print(f"navigator.webdriver = {wd}")
    except Exception as e:
        print(f"could not read navigator.webdriver: {e}")
    try:
        renderer = await tab.evaluate(
            "(() => {"
            "  const c = document.createElement('canvas');"
            "  const gl = c.getContext('webgl');"
            "  if (!gl) return 'no-webgl';"
            "  const ext = gl.getExtension('WEBGL_debug_renderer_info');"
            "  if (!ext) return 'no-ext';"
            "  return gl.getParameter(ext.UNMASKED_RENDERER_WEBGL);"
            "})()"
        )
        print(f"webgl renderer = {renderer}")
    except Exception as e:
        print(f"could not read webgl renderer: {e}")

    # Profile warmup on first run
    if fresh:
        print("warming up new profile...")
        for url in WARMUP_SITES:
            try:
                print(f"  visiting {url}")
                await browser.get(url)
                await tab.sleep(2)
            except Exception as e:
                print(f"  warmup error for {url}: {e}")
        _mark_profile_ready()
        tab = await browser.get(HOMEPAGE)
        await tab.sleep(1)

    print("Opened:", tab.url)
    print("title:", await tab.evaluate("document.title"))

    if await _on_rate_limit_page(tab):
        if not await wait_for_turnstile_auto_submit(tab, timeout=60):
            print("Turnstile did not clear; aborting.")
            browser.stop()
            return

    print("navigating to", LISTINGS_URL)
    tab = await browser.get(LISTINGS_URL)
    await tab.sleep(1)
    print("Opened:", tab.url)
    print("title:", await tab.evaluate("document.title"))

    if await _on_rate_limit_page(tab):
        if not await wait_for_turnstile_auto_submit(tab, timeout=60):
            print("Turnstile did not clear on listing page; aborting.")
            browser.stop()
            return

    await check_and_click_similar_on_load(tab, timeout=30)
    await tab.sleep(5)

    browser.stop()
    print("Browser closed.")


def main():
    # nodriver specifically requires uc.loop(), NOT asyncio.run()
    uc.loop().run_until_complete(main_async())


if __name__ == "__main__":
    main()