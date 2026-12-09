import os
import sys
import time

# Remove the script's own directory so `import selenium` finds the installed package,
# not a local file named `selenium.py` in `proc/`.
script_dir = os.path.dirname(os.path.abspath(__file__))
sys.path = [
    p for p in sys.path if os.path.abspath(p or os.getcwd()) != script_dir
]

import psutil
from selenium import webdriver
from selenium.common.exceptions import (
    ElementNotInteractableException,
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
    body_text = driver.find_element(By.TAG_NAME, "body").text.lower()
    return RATE_LIMIT_PHRASE in body_text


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
            if click_first_similar_in_context(driver, xpath, timeout=1):
                print(f"Clicked matching element in [iframe[{idx}]] for {xpath}")
                driver.switch_to.default_content()
                return True
        except Exception:
            pass
        finally:
            driver.switch_to.default_content()

    print(f"No clickable matching element found for {xpath}.")
    return False


jobs = get_other_python_jobs()
if jobs:
    print("Other Python jobs currently running:")
    for pid, cmd in jobs:
        print(f"  PID {pid}: {cmd}")
else:
    print("No other Python jobs running.")

options = Options()
options.add_argument("--start-maximized")
driver = webdriver.Chrome(options=options)

try:
    driver.get(URL)
    WebDriverWait(driver, 15).until(
        EC.presence_of_element_located((By.TAG_NAME, "body"))
    )
    print("Opened:", driver.current_url)

    check_and_click_similar_on_load(driver, SIMILAR_XPATH, timeout=3)

    # if hit_rate_limit(driver):
    #     print("Rate limit / verification challenge detected; stopping early.")
    time.sleep(10)
finally:
    driver.quit()
    print("Browser closed.")