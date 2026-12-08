"""Read car listings from an autoplius.lt search results page into dicts (JSON).

The listings are only available as HTML, so each listing card is turned into a dict:
    {
      "listing_id": 123456789,
      "url": "https://autoplius.lt/skelbimai/bmw-520-...-123456789.html",
      "title": "BMW 520, 2.0 l., sedanas",
      "price_eur": 8900,
      "year": 2012,
      "mileage_km": 210000,
      "fuel": "Dyzelinas",
      "gearbox": "Automatinė",
      "body_type": "Sedanas",
      "text": "full text of the card, for anything not parsed yet"
    }

How listings are found: every link to a listing page (/skelbimai/...-<id>.html) is a
listing; its card is the link itself or the nearest parent that also holds the price.
Fields are read from the card's text, so this works without knowing the site's CSS
classes. The first card's HTML is saved to FIRST_CARD_FILE: share it to replace the
text matching with exact selectors.

Pages: follows the "next page" link until there is none or MAX_PAGES is reached.

Output: listings.json

Setup:  pip install requests beautifulsoup4
Run:    python autoplius_listings.py
"""

import json
import logging
import re
import time
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

SEARCH_URL = "https://autoplius.lt/skelbimai/naudoti-automobiliai?make_id=97&model_id=1308"
BASE_URL = "https://autoplius.lt"
MAX_PAGES = 3
PAUSE_BETWEEN_PAGES = 1.0      # seconds, to be gentle with the site
OUTPUT_FILE = "listings.json"
FIRST_CARD_FILE = "first_card.html"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
}

LISTING_LINK = re.compile(r"/skelbimai/[^?#]*?-(\d+)\.html")
PRICE = re.compile(r"(\d[\d ]*)\s*€")
MILEAGE = re.compile(r"(\d[\d ]*)\s*km\b", re.I)
YEAR = re.compile(r"\b(19[5-9]\d|20[0-3]\d)\b")
MAX_CARD_LEVELS = 6            # how far up from the link to look for the card

# Option names from the data collector XML (lookup_values), longest first so that
# "Benzinas / elektra" wins over "Benzinas".
FUELS = ["Benzinas / elektra / dujos", "Benzinas / elektra", "Benzinas / dujos",
         "Dyzelinas / elektra", "Bioetanolis (E85)", "Dyzelinas", "Benzinas",
         "Elektra", "Vandenilis"]
GEARBOXES = ["Automatinė", "Mechaninė"]
BODY_TYPES = ["Visureigis / Krosoveris", "Keleivinis mikroautobusas", "Krovininis mikroautobusas",
              "Universalas", "Vienatūris", "Kabrioletas", "Limuzinas", "Hečbekas",
              "Kupė (Coupe)", "Komercinis", "Sedanas", "Pikapas"]

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("autoplius")


# ---------- loading pages ----------

def get_html(url):
    response = requests.get(url, headers=HEADERS, timeout=30)
    response.raise_for_status()
    return response.text


def find_next_page(soup, current_url):
    link = (
        soup.select_one("link[rel=next]")
        or soup.select_one("a[rel=next]")
        or soup.select_one("a.next, a[class*=next], li.next a")
    )
    if link and link.get("href"):
        return urljoin(current_url, link["href"])
    return None


# ---------- finding listing cards ----------

def clean_text(text):
    return re.sub(r"\s+", " ", text.replace("\xa0", " ").replace(" ", " ")).strip()


def card_for_link(link):
    """The link itself if it holds the price, otherwise the nearest parent that does."""
    element = link
    for _ in range(MAX_CARD_LEVELS):
        if PRICE.search(clean_text(element.get_text(" "))):
            return element
        if element.parent is None:
            break
        element = element.parent
    return link


def find_cards(soup):
    """Return {listing_id: (url, card_element)} for every listing on the page."""
    cards = {}
    for link in soup.find_all("a", href=LISTING_LINK):
        listing_id = int(LISTING_LINK.search(link["href"]).group(1))
        if listing_id not in cards:
            cards[listing_id] = (urljoin(BASE_URL, link["href"]), card_for_link(link))
    return cards


# ---------- reading fields ----------

def to_int(number_text):
    return int(number_text.replace(" ", ""))


def first_number(pattern, text):
    match = pattern.search(text)
    return to_int(match.group(1)) if match else None


def first_option(options, text):
    for option in options:
        if option.lower() in text.lower():
            return option
    return None


def find_title(card):
    heading = card.select_one("[class*=title], h1, h2, h3, h4")
    if heading:
        return clean_text(heading.get_text(" "))
    return card.get("title") or None


def parse_card(listing_id, url, card):
    text = clean_text(card.get_text(" "))
    year = YEAR.search(text)
    return {
        "listing_id": listing_id,
        "url": url,
        "title": find_title(card),
        "price_eur": first_number(PRICE, text),
        "year": int(year.group(1)) if year else None,
        "mileage_km": first_number(MILEAGE, text),
        "fuel": first_option(FUELS, text),
        "gearbox": first_option(GEARBOXES, text),
        "body_type": first_option(BODY_TYPES, text),
        "text": text,
    }


def parse_page(html):
    soup = BeautifulSoup(html, "html.parser")
    cards = find_cards(soup)
    listings = [parse_card(listing_id, url, card) for listing_id, (url, card) in cards.items()]
    return soup, cards, listings


# ---------- debugging help ----------

def save_first_card(cards):
    if not cards:
        return
    _, card = next(iter(cards.values()))
    with open(FIRST_CARD_FILE, "w", encoding="utf-8") as f:
        f.write(card.prettify())
    log.info("Saved HTML of the first listing card to %s", FIRST_CARD_FILE)


# ---------- crawling ----------

def iter_listings(search_url, max_pages=MAX_PAGES):
    """Yield listing dicts page by page. Ready to be used inside a dlt resource."""
    url, page = search_url, 1
    while url and page <= max_pages:
        soup, cards, listings = parse_page(get_html(url))
        log.info("Page %d: %d listings (%s)", page, len(listings), url)
        if page == 1:
            save_first_card(cards)
        if not listings:
            break
        yield from listings
        url = find_next_page(soup, url)
        page += 1
        time.sleep(PAUSE_BETWEEN_PAGES)


def save_listings(listings):
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(listings, f, ensure_ascii=False, indent=2)
    log.info("Saved %d listings to %s", len(listings), OUTPUT_FILE)


def main():
    listings = list(iter_listings(SEARCH_URL))
    save_listings(listings)


if __name__ == "__main__":
    main()