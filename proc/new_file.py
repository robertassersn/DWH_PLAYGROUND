import os
import sys
import time
import importlib.util

# ---------------------------------------------------------------------------
# Robust import guard: drop any cached wrong `selenium` and remove any
# sys.path entry (script dir OR cwd OR anything) that shadows the real
# package with a local selenium.py / selenium/ folder.
# ---------------------------------------------------------------------------
def _fix_selenium_path():
    script_dir = os.path.dirname(os.path.abspath(__file__))

    # Remove cached bad modules
    for name in list(sys.modules):
        if name == "selenium" or name.startswith("selenium."):
            del sys.modules[name]

    # Drop sys.path entries that contain a local selenium.py / selenium/
    clean = []
    for p in sys.path:
        base = os.path.realpath(p or os.getcwd())
        if os.path.exists(os.path.join(base, "selenium.py")) or \
           os.path.isdir(os.path.join(base, "selenium")):
            continue
        clean.append(p)
    sys.path[:] = clean

    spec = importlib.util.find_spec("selenium")
    if spec is None or "site-packages" not in (spec.origin or ""):
        sys.exit(
            "selenium is not importable from site-packages.\n"
            f"  interpreter: {sys.executable}\n"
            f"  resolves to: {spec and spec.origin}\n"
            "Fix: rename any local selenium.py / selenium/ folder, then\n"
            "     python -m pip install --upgrade selenium psutil"
        )


_fix_selenium_path()

import psutil
from selenium import webdriver
from selenium.common.exceptions import (
    ElementNotInteractableException,
    NoSuchFrameException,
    StaleElementReferenceException,
    TimeoutException,
)
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

URL = "https://www.autoplius.lt/"
SIMILAR_XPATH = "//div/div/div[1]/div/label/span[1]"
RATE_LIMIT_PHRASE = "viršijote leistiną šio puslapio peržiūros limitą"
TURNSTILE_SEL = "iframe[src*='challenges.cloudflare.com']"


def get_other_python_jobs():
    current_pid = os.getpid()
    other_jobs = []

    for proc in psutil.process_iter(["pid", "name", "cmdline"]):
        try:
            if proc.info["pid"] == current_pid:
                continue

            name = (proc.info["name"] or "").lower()
            if "python" in name or name == "py.exe":
                cmdline = " ".join(proc.info["cmdline"] or [])
                other_jobs.append((proc.info["pid"], cmdline))
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue

    return other_jobs


def hit_rate_limit(driver):
    try:
        body_text = driver.find_element(By.TAG_NAME, "body").text.lower()
    except Exception:
        return False
    return RATE_LIMIT_PHRASE in body_text


def has_turnstile(driver):
    return bool(driver.find_elements(By.CSS_SELECTOR, TURNSTILE_SEL))


def click_first_similar_in_context(driver, xpath, timeout=3):
    try:
        matches = WebDriverWait(driver, timeout).until(
            EC.presence_of_all_elements_located((By.XPATH, xpath))
        )
    except TimeoutException:
        return False

    for el in matches:
        try:
            if el.is_displayed() and el.is_enabled():
                driver.execute_script(
                    "arguments[0].scrollIntoView({block: 'center'});", el
                )
                el.click()
                return True
        except (StaleElementReferenceException, ElementNotInteractableException):
            continue

    return False


def check_and_click_similar_on_load(driver, xpath=SIMILAR_XPATH, timeout=3):
    if click_first_similar_in_context(driver, xpath, timeout=timeout):
        print(f"Clicked matching element in [main] for {xpath}")
        return True

    frames = driver.find_elements(By.TAG_NAME, "iframe")
    for idx, frame in enumerate(frames):
        try:
            driver.switch_to.frame(frame)
        except NoSuchFrameException:
            # Cross-origin (e.g. Cloudflare Turnstile) — cannot enter.
            continue
        try:
            if click_first_similar_in_context(driver, xpath, timeout=1):
                print(f"Clicked matching element in [iframe[{idx}]] for {xpath}")
                return True
        except Exception:
            pass
        finally:
            driver.switch_to.default_content()

    print(f"No clickable matching element found for {xpath}.")
    return False


def main():
    jobs = get_other_python_jobs()
    if jobs:
        print("Other Python jobs currently running:")
        for pid, cmd in jobs:
            print(f"  PID {pid}: {cmd}")
    else:
        print("No other Python jobs running.")

    options = Options()
    options.add_argument("--start-maximized")
    # Reduce (not eliminate) the automation banner.
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])
    options.add_experimental_option("useAutomationExtension", False)

    driver = webdriver.Chrome(options=options)
    driver.execute_cdp_cmd(
        "Page.addScriptToEvaluateOnNewDocument",
        {"source": "Object.defineProperty(navigator,'webdriver',{get:()=>undefined})"},
    )

    try:
        print("navigating to", URL)
        driver.get(URL)
        WebDriverWait(driver, 15).until(
            EC.presence_of_element_located((By.TAG_NAME, "body"))
        )
        print("Opened:", driver.current_url)

        if has_turnstile(driver) or hit_rate_limit(driver):
            print(
                "Cloudflare rate-limit / Turnstile page reached. "
                "This is IP-level; change IP and wait before retrying."
            )
            time.sleep(10)
            return

        check_and_click_similar_on_load(driver, SIMILAR_XPATH, timeout=3)
        time.sleep(10)
    finally:
        driver.quit()
        print("Browser closed.")


if __name__ == "__main__":
    main()