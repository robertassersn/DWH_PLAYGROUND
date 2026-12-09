import os
import sys
import time
import importlib.util

# ---------------------------------------------------------------------------
# Import guard: drop shadowing modules, verify site-packages imports.
# ---------------------------------------------------------------------------
def _check_imports():
    script_dir = os.path.dirname(os.path.abspath(__file__))

    for name in list(sys.modules):
        if name == "selenium" or name.startswith("selenium."):
            del sys.modules[name]
        if name == "undetected_chromedriver" or name.startswith("undetected_chromedriver."):
            del sys.modules[name]

    clean = []
    for p in sys.path:
        base = os.path.realpath(p or os.getcwd())
        if os.path.exists(os.path.join(base, "selenium.py")) or \
           os.path.isdir(os.path.join(base, "selenium")):
            continue
        clean.append(p)
    sys.path[:] = clean

    for mod in ("selenium", "undetected_chromedriver"):
        spec = importlib.util.find_spec(mod)
        if spec is None or "site-packages" not in (spec.origin or ""):
            sys.exit(
                f"{mod} is not importable from site-packages.\n"
                f"  interpreter: {sys.executable}\n"
                f"  resolves to: {spec and spec.origin}\n"
                "Fix: python -m pip install --upgrade selenium psutil undetected-chromedriver"
            )


# _check_imports()

import psutil
import undetected_chromedriver as uc
from selenium.common.exceptions import (
    ElementClickInterceptedException,
    ElementNotInteractableException,
    NoSuchFrameException,
    StaleElementReferenceException,
    TimeoutException,
)
from selenium.webdriver.common.by import By
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait

URL = "https://www.autoplius.lt/"
SIMILAR_XPATH = "//div/div/div[1]/div/label/span[1]"
RATE_LIMIT_PHRASE = "viršijote leistiną šio puslapio peržiūros limitą"
RATE_LIMIT_FORM_SEL = "form.js-rate-limit-form"

# Your installed Chrome is 158 (from the error message).
CHROME_VERSION_MAIN = 158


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


def body_text(driver):
    try:
        return driver.find_element(By.TAG_NAME, "body").text.lower()
    except Exception:
        return ""


def on_rate_limit_page(driver):
    if RATE_LIMIT_PHRASE in body_text(driver):
        return True
    return bool(driver.find_elements(By.CSS_SELECTOR, RATE_LIMIT_FORM_SEL))


def wait_for_turnstile_auto_submit(driver, timeout=60):
    print("Waiting for Turnstile to auto-submit (cannot be clicked manually)...")
    deadline = time.time() + timeout
    start_url = driver.current_url
    while time.time() < deadline:
        time.sleep(2)
        try:
            cur = driver.current_url
        except Exception:
            continue
        if cur != start_url:
            print("Escaped rate-limit page ->", cur)
            return True
        if not on_rate_limit_page(driver):
            print("Rate-limit form gone (page changed in place)")
            return True
    print("Turnstile did not auto-submit within", timeout, "s")
    return False


def wait_and_click_similar(driver, xpath, timeout=30):
    print(f"Waiting up to {timeout}s for clickable element: {xpath}")

    try:
        WebDriverWait(driver, timeout).until(
            EC.presence_of_element_located((By.XPATH, xpath))
        )
        print("  element present in DOM")
    except TimeoutException:
        print("  TIMEOUT: element never appeared in DOM")
        return False

    try:
        WebDriverWait(driver, timeout).until(
            EC.visibility_of_element_located((By.XPATH, xpath))
        )
        print("  element visible")
    except TimeoutException:
        print("  TIMEOUT: element present but never became visible")
        return False

    try:
        el = WebDriverWait(driver, timeout).until(
            EC.element_to_be_clickable((By.XPATH, xpath))
        )
        driver.execute_script(
            "arguments[0].scrollIntoView({block: 'center'});", el
        )
        time.sleep(0.3)
        el.click()
        print("  native click succeeded")
        return True
    except (TimeoutException, ElementClickInterceptedException,
            ElementNotInteractableException, StaleElementReferenceException) as e:
        print(f"  native click failed: {type(e).__name__}: {e}")

    try:
        el = driver.find_element(By.XPATH, xpath)
        driver.execute_script(
            "arguments[0].scrollIntoView({block: 'center'});", el
        )
        time.sleep(0.2)
        driver.execute_script("arguments[0].click();", el)
        print("  JS click executed")
        return True
    except Exception as e:
        print(f"  JS click failed: {type(e).__name__}: {e}")
        return False


def check_and_click_similar_on_load(driver, xpath=SIMILAR_XPATH, timeout=30):
    if wait_and_click_similar(driver, xpath, timeout=timeout):
        print(f"Clicked matching element in [main] for {xpath}")
        return True

    frames = driver.find_elements(By.TAG_NAME, "iframe")
    for idx, frame in enumerate(frames):
        try:
            driver.switch_to.frame(frame)
        except NoSuchFrameException:
            continue
        try:
            if wait_and_click_similar(driver, xpath, timeout=10):
                print(f"Clicked matching element in [iframe[{idx}]] for {xpath}")
                return True
        except Exception:
            pass
        finally:
            driver.switch_to.default_content()

    print(f"No clickable matching element found for {xpath}.")
    return False

import shutil

def make_driver():
    options = uc.ChromeOptions()
    options.add_argument("--start-maximized")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--disable-gpu")
    options.add_argument("--window-size=1920,1080")
    options.add_argument("--headless=new")

    drv = "/tmp/chromedriver"
    if not os.path.exists(drv):
        shutil.copy("/usr/local/bin/chromedriver", drv)
        os.chmod(drv, 0o755)

    driver = uc.Chrome(
        options=options,
        use_subprocess=False,
        browser_executable_path="/usr/local/bin/google-chrome",
        driver_executable_path=drv,
        version_main=158,
    )
    return driver

def main():
    jobs = get_other_python_jobs()
    if jobs:
        print("Other Python jobs currently running:")
        for pid, cmd in jobs:
            print(f"  PID {pid}: {cmd}")
    else:
        print("No other Python jobs running.")

    driver = make_driver()

    try:
        print("navigating to", URL)
        driver.get(URL)
        print("driver.get returned; current_url =", driver.current_url)
        WebDriverWait(driver, 15).until(
            EC.presence_of_element_located((By.TAG_NAME, "body"))
        )
        print("Opened:", driver.current_url)
        print("title:", driver.title)

        if on_rate_limit_page(driver):
            print("On rate-limit page. Relying on Turnstile auto-submit.")
            if not wait_for_turnstile_auto_submit(driver, timeout=60):
                print(
                    "Turnstile did not pass within 60s. Even undetected-chromedriver "
                    "was detected. Options:\n"
                    "  1. Change IP (reconnect router / mobile hotspot / residential VPN).\n"
                    "  2. Use a persistent real Chrome profile:\n"
                    "     options.add_argument(r'--user-data-dir=C:\\Users\\sersn\\AppData\\Local\\Google\\Chrome\\User Data')\n"
                    "     options.add_argument('--profile-directory=Default')\n"
                    "  3. Open autoplius in normal Chrome first, solve Turnstile once,\n"
                    "     then reuse that profile from Selenium."
                )
                return

        print("On real page. URL:", driver.current_url)
        print("Similar matches:", len(driver.find_elements(By.XPATH, SIMILAR_XPATH)))
        check_and_click_similar_on_load(driver, SIMILAR_XPATH, timeout=30)
        time.sleep(10)
    finally:
        driver.quit()
        print("Browser closed.")


if __name__ == "__main__":
    main()