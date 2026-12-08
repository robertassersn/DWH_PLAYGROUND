import base64
import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator
from urllib.parse import parse_qs, urlparse
import requests 
import xmltodict
import re
import dlt
import psycopg2
from selenium import webdriver
from selenium.webdriver.chrome.options import Options
from selenium.webdriver.common.by import By
from selenium.webdriver.common.keys import Keys
from selenium.webdriver.support import expected_conditions as EC
from selenium.webdriver.support.ui import WebDriverWait




URL = "https://autoplius.lt"
CATEGORY_ID = 2
HEADLESS = True            # set False to watch the browser

# Normal desktop Chrome user agent, so headless Chrome does not announce itself
# as "HeadlessChrome". Keep the version in line with your installed Chrome.
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
)

TIMEOUT = 15
PAUSE_AFTER_SELECT = 1.0   # seconds to let the site send its request
PAUSE_AFTER_OPEN = 0.5     # seconds to let the list render
RESPONSE_TIMEOUT = 10      # seconds to wait for the models response

MODELS_API_PATH = "/api/vehicle/models"

# Cookie consent dialog
CONSENT_BUTTON = (By.CSS_SELECTOR, "button.fc-cta-consent")
CONSENT_OVERLAY = (By.CSS_SELECTOR, ".fc-dialog-overlay")

# Category field and the "Automobiliai" option in its popup
CATEGORY_FIELD = (By.CSS_SELECTOR, "div.category-display-input")
CATEGORY_POPUP = (By.CSS_SELECTOR, "div.ap-popup")
AUTOMOBILIAI_OPTION = (By.XPATH, "//div[contains(@class,'ap-popup')]//*[normalize-space(text())='Automobiliai']")

# The "Markė" field: the first dropdown that comes after the "Markė" label
MARKE_FIELD = (By.XPATH, "//*[normalize-space(text())='Markė']/following::div[contains(@class,'display-input')][1]")

EMPTY_VALUES = ("", "–", "-")


# ---------- browser ----------

def create_driver():
    options = Options()
    add_window_options(options)
    add_stealth_options(options)
    add_network_logging(options)
    return webdriver.Chrome(options=options)


def add_window_options(options):
    if HEADLESS:
        options.add_argument("--headless=new")
        # Desktop size, so the site does not switch to its mobile layout
        options.add_argument("--window-size=1920,1080")
    else:
        options.add_argument("--start-maximized")


def add_stealth_options(options):
    options.add_argument(f"--user-agent={USER_AGENT}")
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_experimental_option("excludeSwitches", ["enable-automation"])


def add_network_logging(options):
    # Record network events so API responses can be read later
    options.set_capability("goog:loggingPrefs", {"performance": "ALL"})


def create_wait(driver):
    return WebDriverWait(driver, TIMEOUT)


@contextmanager
def browser_session():
    """Start Chrome and always close it afterwards."""
    driver = create_driver()
    try:
        yield driver, create_wait(driver)
    finally:
        driver.quit()


def open_site(driver):
    driver.get(URL)


def js_click(driver, element):
    driver.execute_script(
        "arguments[0].scrollIntoView({block: 'center'}); arguments[0].click();", element
    )


def wait_and_click(driver, wait, locator):
    element = wait.until(EC.element_to_be_clickable(locator))
    js_click(driver, element)


def press_keys(driver, keys):
    driver.switch_to.active_element.send_keys(keys)


# ---------- network capture ----------

def read_network_events(driver):
    """Return network events logged since the last call (reading clears the log)."""
    events = []
    for entry in driver.get_log("performance"):
        message = json.loads(entry["message"])["message"]
        if message["method"].startswith("Network."):
            events.append(message)
    return events


def clear_network_log(driver):
    read_network_events(driver)


def is_models_response(event):
    return (
        event["method"] == "Network.responseReceived"
        and MODELS_API_PATH in event["params"]["response"]["url"]
    )


def find_last_models_response(events):
    """Return (request_id, url, status) of the last models response in the events, or None."""
    found = None
    for event in events:
        if is_models_response(event):
            response = event["params"]["response"]
            found = (event["params"]["requestId"], response["url"], response.get("status"))
    return found


def wait_for_models_response(driver):
    """Collect network events until a models response shows up."""
    events = []
    deadline = time.time() + RESPONSE_TIMEOUT
    while time.time() < deadline:
        events.extend(read_network_events(driver))
        found = find_last_models_response(events)
        if found:
            return found
        time.sleep(0.3)
    return None


def read_response_text(driver, request_id):
    """Fetch a response body as text from Chrome, retrying while it finishes loading.
    Returns None if Chrome cannot give the body."""
    deadline = time.time() + RESPONSE_TIMEOUT
    while time.time() < deadline:
        try:
            result = driver.execute_cdp_cmd("Network.getResponseBody", {"requestId": request_id})
            return decode_body(result)
        except Exception:
            time.sleep(0.3)
    return None


def decode_body(result):
    body = result["body"]
    if result.get("base64Encoded"):
        body = base64.b64decode(body).decode("utf-8", errors="replace")
    return body


def parse_json(text):
    """Return (data, error). error is None when the text is valid JSON."""
    if text is None:
        return None, "body not available"
    try:
        return json.loads(text), None
    except json.JSONDecodeError as e:
        return None, f"not JSON ({e.msg})"


def make_id_from_url(url):
    value = parse_qs(urlparse(url).query).get("make_id", [None])[0]
    return int(value) if value and value.isdigit() else value


# ---------- cookie consent ----------

def close_consent(driver, wait):
    try:
        wait.until(EC.element_to_be_clickable(CONSENT_BUTTON)).click()
        wait.until(EC.invisibility_of_element_located(CONSENT_OVERLAY))
    except Exception:
        print("No consent popup found, continuing")


# ---------- category ----------

def choose_automobiliai(driver, wait):
    wait_and_click(driver, wait, CATEGORY_FIELD)
    wait_and_click(driver, wait, AUTOMOBILIAI_OPTION)
    wait.until(EC.invisibility_of_element_located(CATEGORY_POPUP))


def prepare_search_form(driver, wait):
    open_site(driver)
    close_consent(driver, wait)
    choose_automobiliai(driver, wait)


# ---------- makes (Markė) ----------

def open_marke_list(driver, wait):
    wait_and_click(driver, wait, MARKE_FIELD)
    time.sleep(PAUSE_AFTER_OPEN)


def current_make(driver):
    text = driver.find_element(*MARKE_FIELD).text.strip()
    return "" if text in EMPTY_VALUES else text


def select_make_by_steps(driver, wait, steps):
    """Open the list, move down `steps` rows, press Enter. Returns the selected make."""
    open_marke_list(driver, wait)
    press_keys(driver, Keys.ARROW_DOWN * steps)
    press_keys(driver, Keys.ENTER)
    time.sleep(PAUSE_AFTER_SELECT)
    return current_make(driver)


def is_new_make(name, seen):
    return name != "" and name not in seen


def select_next_make(driver, wait, seen):
    """Select the make after the last one.

    First tries one step down (works if the list opens at the current make).
    If that gives nothing new, counts down from the top instead
    (works if the list always opens at the top).
    Returns the new make, or None at the end of the list.
    """
    name = select_make_by_steps(driver, wait, 1)
    if is_new_make(name, seen):
        return name
    name = select_make_by_steps(driver, wait, len(seen) + 1)
    if is_new_make(name, seen):
        return name
    return None


# ---------- records ----------

def capture_models(driver, name):
    """Read the models response for the make that was just selected.
    Returns a record, or None if no response was seen."""
    found = wait_for_models_response(driver)
    if found is None:
        print(f"    no models request seen for {name}, skipping")
        return None
    request_id, url, status = found
    text = read_response_text(driver, request_id)
    models, error = parse_json(text)
    return build_record(name, url, status, models, error, text)


def build_record(name, url, status, models, error, text):
    record = {
        "make_id": make_id_from_url(url),
        "make": name,
        "category_id": CATEGORY_ID,
        "url": url,
        "status": status,
        "models": models if models is not None else [],
    }
    if error:
        record["error"] = error
        record["raw_body_start"] = (text or "")[:500]
    return record


def is_valid_record(record):
    return record is not None and "error" not in record


def print_record(record):
    if "error" in record:
        print(f"    make_id={record['make_id']}, status={record['status']}, ERROR: {record['error']}, skipping")
        print(f"    body starts with: {record['raw_body_start'][:150]!r}")
    else:
        print(f"    make_id={record['make_id']}, {len(record['models'])} models")


def add_run_metadata(record, job_run_id, extracted_at):
    record["job_run_id"] = job_run_id
    record["extracted_at"] = extracted_at
    return record


def iter_make_records(driver, wait) -> Iterator[dict]:
    """Select every make one by one and yield a record for each valid response."""
    seen = []
    clear_network_log(driver)
    while True:
        name = select_next_make(driver, wait, seen)
        if name is None:
            break
        seen.append(name)
        print(f"[{len(seen)}] selected {name}")
        record = capture_models(driver, name)
        if record is not None:
            print_record(record)
        if is_valid_record(record):
            yield record
    print(f"Done: {len(seen)} makes selected")


def utc_now():
    return datetime.now(timezone.utc).isoformat()

def get_make_ids(pipeline):
    import psycopg2
