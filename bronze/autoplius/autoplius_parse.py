"""HTML parsing for autoplius.lt pages. Pure functions: HTML string in, plain data out (no HTTP, no dlt)."""
import re

from bs4 import BeautifulSoup

GEARBOXES = {"Automatinė", "Mechaninė"}
ID_RE = re.compile(r"-(\d+)\.html")
ENGINE_L_RE = re.compile(r"(\d+(?:[.,]\d+)?)\s*l\b")
KW_RE = re.compile(r"(\d+)\s*kW")


def _text(node):
    return " ".join(node.get_text(" ").split()) if node else None


def _int(text):
    digits = re.sub(r"\D", "", text or "")
    return int(digits) if digits else None


def _card_params(spans):
    """Card parameter spans carry no labels; classify each by its content."""
    out = dict(fuel=None, gearbox=None, engine_l=None, power_kw=None, mileage_km=None, city=None)
    for text in spans:
        if text.endswith("km"):
            out["mileage_km"] = _int(text)
        elif KW_RE.search(text) or ENGINE_L_RE.search(text):
            litres, kw = ENGINE_L_RE.search(text), KW_RE.search(text)
            out["engine_l"] = float(litres.group(1).replace(",", ".")) if litres else None
            out["power_kw"] = int(kw.group(1)) if kw else None
        elif text in GEARBOXES:
            out["gearbox"] = text
        elif out["fuel"] is None and not any(out[k] for k in ("gearbox", "engine_l", "power_kw", "mileage_km")):
            out["fuel"] = text
        else:
            out["city"] = text
    return out


def parse_cards(html):
    """One dict per regular result card (promoted announcement-top-item cards are skipped)."""
    soup = BeautifulSoup(html, "html.parser")
    cards = []
    for a in soup.select("a.announcement-item"):
        match = ID_RE.search(a.get("href", ""))
        if not match:
            continue
        head = [_text(s) for s in a.select(".announcement-title-parameters .announcement-parameters span")]
        first_reg = head[0] if head and re.match(r"^\d{4}(-\d{2})?$", head[0]) else None
        price = a.select_one(".announcement-pricing-info strong")
        price_text = _text(price) or ""
        owner = a.select_one(".js-announcement-owner[data-url]")
        spans = [_text(s) for s in a.select(".announcement-parameters-block .announcement-parameters span")]
        cards.append({
            "listing_id": int(match.group(1)),
            "url": a["href"],
            "title": _text(a.select_one(".announcement-title")),
            "price_eur": _int(price_text) if "€" in price_text else None,
            "year": int(first_reg[:4]) if first_reg else None,
            "first_reg": first_reg,
            "body_type": head[1] if first_reg and len(head) > 1 else None,
            **_card_params([s for s in spans if s]),
            "badges": [c[len("badge-"):] for el in a.select("[class*=badge-]")
                       for c in el.get("class", []) if c.startswith("badge-")],
            "dealer_slug": owner["data-url"].rstrip("/").rsplit("/", 1)[-1] if owner else None,
        })
    return cards


SKIP_LABELS = ("Kėbulo numeris (VIN)", "SDK", "Patikrinkite")   # VIN and SDK code are never stored; the history row is a link


def normalize_phone(raw):
    """'tel:+370 634 64668' -> '+37063464668'; None unless 8 to 15 digits."""
    digits = re.sub(r"\D", "", raw or "")
    return "+" + digits if 8 <= len(digits) <= 15 else None


def _detail_params(soup):
    params, last = {}, None
    for row in soup.select(".parameter-row"):
        label, value = _text(row.select_one(".parameter-label")), _text(row.select_one(".parameter-value"))
        if label is None or value is None:
            continue
        if not label:                           # sub-row (e.g. "Įkraunamas (Plug-in)" under fuel)
            if last:
                params[last] = f"{params[last]}; {value}"
            continue
        last = None
        if label.startswith(SKIP_LABELS):
            continue
        params[label], last = value, label
    return params


def parse_detail(html):
    """Fields from a listing page, or None when it has no labelled parameter rows (layout change, challenge page)."""
    soup = BeautifulSoup(html, "html.parser")
    params = _detail_params(soup)
    if not params:
        return None
    owner = soup.select_one(".owner-name") or soup.select_one(".seller-contact-name")
    dealer_link = owner.select_one("a[href]") if owner else None
    contacts = soup.select_one(".js-owner-contacts") or soup.select_one(".js-contacts-parameter") or soup
    call = soup.select_one('a.js-call-button[href^="tel:"]') or soup.select_one('a.js-contact-sheet-call[href^="tel:"]')
    price = soup.select_one(".announcement-price .price")
    return {
        "params": params,
        "features": [_text(f) for f in soup.select(".feature-item")],
        "price_eur": _int(price.find(string=True, recursive=False)) if price else None,
        "seller_type": "dealer" if dealer_link else "private",
        "dealer_name": _text(dealer_link) if dealer_link else None,
        "dealer_slug": dealer_link["href"].strip("/").rsplit("/", 1)[-1] if dealer_link else None,
        "seller_city": _text(soup.select_one(".seller-contact-location") or soup.select_one(".owner-location")),
        "identity_verified": contacts.select_one(".identity-badge.verified") is not None,
        "vin_given": soup.select_one(".js-show-vin") is not None,
        "phone": normalize_phone(call["href"]) if call else None,
    }
