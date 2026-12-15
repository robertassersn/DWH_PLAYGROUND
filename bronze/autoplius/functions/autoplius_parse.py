"""HTML parsing for autoplius.lt pages. Pure functions: HTML string in, plain data out (no HTTP, no dlt)."""
import re

from bs4 import BeautifulSoup

GEARBOXES = {"Automatinė", "Mechaninė"}
ID_RE = re.compile(r"-(\d+)\.html")
ENGINE_L_RE = re.compile(r"(\d+(?:[.,]\d+)?)\s*l\b")
KW_RE = re.compile(r"(\d+)\s*kW")


def _text(node):
    """Visible text of a BeautifulSoup node with whitespace collapsed, or None for a missing node.

    Used by: parse_cards, _detail_params, _features and parse_detail in this file.
    """
    return " ".join(node.get_text(" ").split()) if node else None


def _int(text):
    """All digits in the text as one int ('12 500 €' -> 12500), or None if there are none.

    Used by: _card_params and parse_cards (prices, mileage) and parse_detail (price) in this file.
    """
    digits = re.sub(r"\D", "", text or "")
    return int(digits) if digits else None


def _card_params(spans):
    """Card parameter spans carry no labels; classify each by its content into fuel, gearbox,
    engine_l, power_kw, mileage_km and city.

    Used by: parse_cards() in this file.
    """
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
    """One dict per regular result card on a search page (promoted announcement-top-item cards are skipped):
    listing_id, url, title, price, year, body type, card parameters, badges and dealer_slug.

    Used by: autoplius_api.fetch_listing_page (rows of autoplius.listing_urls); tests/test_parse_cards.py.
    """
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


SKIP_LABELS = ("Kėbulo numeris (VIN)", "SDK", "Patikrinkite", "Skelbimo ID")
# VIN and SDK code are never stored; the history row is a link; the listing id is already the key

NUMBER_RE = re.compile(r"\d[\d\s]*(?:[.,]\d+)?")


def _number(text):
    """First number in the text: '84 917 km' -> 84917, '173.04 €' -> 173.04, '~ 116 g/km' -> 116.

    Used by: _as_int and _as_float in this file.
    """
    match = NUMBER_RE.search(text or "")
    if not match:
        return None
    value = re.sub(r"\s", "", match.group(0)).replace(",", ".")
    return float(value) if "." in value else int(value)


def _as_int(text):
    """_number() as an int, or None.

    Used by: PARAM_COLUMNS converters in this file (mileage, seats, CO2, weights, range).
    """
    value = _number(text)
    return int(value) if value is not None else None


def _as_float(text):
    """_number() as a float, or None.

    Used by: PARAM_COLUMNS converters in this file (battery_kwh, registration_fee_eur).
    """
    value = _number(text)
    return float(value) if value is not None else None


def _engine(text):
    """'1998 cm³, 150 AG (110kW)' -> engine_cc, power_hp, power_kw.

    Used by: _detail_params() in this file, for the "Variklis" row.
    """
    cc, hp, kw = re.search(r"(\d+)\s*cm", text), re.search(r"(\d+)\s*AG", text), re.search(r"(\d+)\s*kW", text)
    return {"engine_cc": int(cc.group(1)) if cc else None,
            "power_hp": int(hp.group(1)) if hp else None,
            "power_kw": int(kw.group(1)) if kw else None}


# page label -> (column, converter); "Variklis" fills three columns
PARAM_COLUMNS = {
    "Pirma registracija": ("first_reg", str),
    "Rida": ("mileage_km", _as_int),
    "Kuro tipas": ("fuel", str),
    "Kėbulo tipas": ("body_type", str),
    "Durų skaičius": ("doors", str),
    "Varantieji ratai": ("drive", str),
    "Pavarų dėžė": ("gearbox", str),
    "Klimato valdymas": ("climate_control", str),
    "Spalva": ("colour", str),
    "Defektai": ("defects", str),
    "Tech. apžiūra iki": ("inspection_valid_to", str),
    "Ratlankių skersmuo": ("wheel_size", str),
    "Sėdimų vietų skaičius": ("seats", _as_int),
    "Pirmosios registracijos šalis": ("first_reg_country", str),
    "CO₂ emisija, g/km": ("co2_g_km", _as_int),
    "Euro standartas": ("euro_standard", str),
    "Nuosava masė, kg": ("kerb_weight_kg", _as_int),
    "Bendroji masė, kg": ("gross_weight_kg", _as_int),
    "Baterijos talpa, kWh": ("battery_kwh", _as_float),
    "Elektra nuvažiuojamas atstumas": ("electric_range_km", _as_int),
    "Pagaminimo data": ("manufacture_date", str),
    "Registracijos mokestis": ("registration_fee_eur", _as_float),
}


def normalize_phone(raw):
    """'tel:+370 634 64668' -> '+37063464668'; None unless 8 to 15 digits.

    Used by: parse_detail() in this file (the call button's tel: link); tests/test_parse_detail.py.
    """
    digits = re.sub(r"\D", "", raw or "")
    return "+" + digits if 8 <= len(digits) <= 15 else None


def _detail_params(soup):
    """Typed columns from the parameter rows, plus [{label, value}] for labels not in PARAM_COLUMNS.

    A row without a label continues the row above it (e.g. "Įkraunamas (Plug-in)" under fuel)
    and goes to <column>_detail. VIN, SDK and the history link (SKIP_LABELS) are never kept.
    Returns (columns, other) or (None, None) when there are no labelled rows.

    Used by: parse_detail() in this file.
    """
    columns, other, last, seen = {}, [], None, False
    for row in soup.select(".parameter-row"):
        label, value = _text(row.select_one(".parameter-label")), _text(row.select_one(".parameter-value"))
        if label is None or value is None:
            continue
        if not label:
            if last:
                columns[f"{last}_detail"] = value
            continue
        seen, last = True, None
        if label.startswith(SKIP_LABELS):
            continue
        if label == "Variklis":
            columns.update(_engine(value))
        elif label in PARAM_COLUMNS:
            column, convert = PARAM_COLUMNS[label]
            columns[column] = convert(value)
            last = column
        else:
            other.append({"label": label, "value": value})
    return (columns, other) if seen else (None, None)


def _features(soup):
    """[{group, name}] from the equipment lists, e.g. {"group": "Salonas", "name": "Šildomos sėdynės"}.

    Used by: parse_detail() in this file; the result ends up in autoplius.listing_features via
    autoplius_db.write_listing_features.
    """
    features = []
    for row in soup.select(".feature-row"):
        group = _text(row.select_one(".feature-label"))
        features.extend({"group": group, "name": _text(item)} for item in row.select(".feature-item"))
    return features


# Lithuanian phone numbers as sellers type them in free text: +370 6xx xxxxx, 8 6xx xxxxx, 86xxxxxxx, ...
TEXT_PHONE_RE = re.compile(r"(?<![\d+])(?:\+\s*370|370|8)(?:[\s\-().]*\d){7,8}(?!\d)")


def _description(soup):
    """The seller's free text, line breaks kept, phone numbers replaced by [phone] (numbers live only in
    listing_phones); "" when the page has no description, so the backfill knows the page was read.

    Used by: parse_detail() in this file; tests/test_parse_detail.py.
    """
    node = soup.select_one(".announcement-description")
    if node is None:
        return ""
    for br in node.find_all("br"):
        br.replace_with("\n")
    lines = (" ".join(line.split()) for line in node.get_text().splitlines())
    text = "\n".join(line for line in lines if line)
    return TEXT_PHONE_RE.sub("[phone]", text)


def parse_detail(html):
    """Everything we keep from one listing page as a dict, or None when it has no labelled parameter rows
    (fetch_detail then records parse_empty).

    Keys: the typed parameter columns, other_params (list: dlt child table), features (list: written to
    listing_features by the job, not dlt), price, seller fields, description and phone (split off into
    listing_phones by the listing_details resource).

    Used by: autoplius_api.fetch_detail; tests/test_parse_detail.py and tests/test_fetch_detail.py.
    """
    soup = BeautifulSoup(html, "html.parser")
    columns, other = _detail_params(soup)
    if columns is None:
        return None
    owner = soup.select_one(".owner-name") or soup.select_one(".seller-contact-name")
    dealer_link = owner.select_one("a[href]") if owner else None
    contacts = soup.select_one(".js-owner-contacts") or soup.select_one(".js-contacts-parameter") or soup
    call = soup.select_one('a.js-call-button[href^="tel:"]') or soup.select_one('a.js-contact-sheet-call[href^="tel:"]')
    price = soup.select_one(".announcement-price .price")
    return {
        **columns,
        "other_params": other,
        "features": _features(soup),
        "price_eur": _int(price.find(string=True, recursive=False)) if price else None,
        "seller_type": "dealer" if dealer_link else "private",
        "dealer_name": _text(dealer_link) if dealer_link else None,
        "dealer_slug": dealer_link["href"].strip("/").rsplit("/", 1)[-1] if dealer_link else None,
        "seller_city": _text(soup.select_one(".seller-contact-location") or soup.select_one(".owner-location")),
        "identity_verified": contacts.select_one(".identity-badge.verified") is not None,
        "vin_given": soup.select_one(".js-show-vin") is not None,
        "description": _description(soup),
        "phone": normalize_phone(call["href"]) if call else None,
    }
