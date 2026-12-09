from autoplius_parse import parse_cards


def card_html(params, listing_id=123, title="Tesla Model 3", price="25 000 &euro;", head=("2021-03", "Sedanas")):
    spans = "".join(f"<span>{p}</span>" for p in params)
    head_spans = "".join(f"<span>{h}</span>" for h in head)
    return f"""<a href="https://autoplius.lt/skelbimai/x-{listing_id}.html" class="announcement-item js-hideable-item">
      <div class="announcement-title"> {title} </div>
      <div class="announcement-title-parameters"><div class="announcement-parameters">{head_spans}</div></div>
      <div class="announcement-pricing-info"><strong> {price} </strong></div>
      <div class="announcement-parameters-block"><div class="announcement-parameters">{spans}</div></div>
    </a>"""


def by_id(html):
    return {c["listing_id"]: c for c in parse_cards(html)}


def test_private_card_fields(load):
    c = by_id(load("search_page.html"))[33081940]
    assert c["url"].endswith("-33081940.html")
    assert c["title"] == "Volkswagen Passat"
    assert (c["price_eur"], c["year"], c["first_reg"]) == (8888, 2015, "2015-12")
    assert (c["body_type"], c["fuel"], c["gearbox"]) == ("Universalas", "Dyzelinas", "Automatinė")
    assert (c["engine_l"], c["power_kw"], c["mileage_km"], c["city"]) == (2.0, 110, 275146, "Klaipėda")
    assert "updated" in c["badges"]
    assert c["dealer_slug"] is None


def test_dealer_card_has_slug(load):
    assert by_id(load("search_page.html"))[33328644]["dealer_slug"] == "carnation"


def test_promoted_cards_skipped(load):
    cards = by_id(load("search_page.html"))
    assert 99999999 not in cards
    assert len(cards) == 4


def test_missing_params_stay_none():
    c = parse_cards(card_html(["Elektra", "Automatinė", "150 kW", "Vilnius"]))[0]
    assert (c["engine_l"], c["power_kw"], c["mileage_km"], c["city"]) == (None, 150, None, "Vilnius")
    assert (c["fuel"], c["gearbox"]) == ("Elektra", "Automatinė")


def test_no_city_and_no_gearbox():
    c = parse_cards(card_html(["Benzinas", "1.6 l., 85 kW", "120 000 km"]))[0]
    assert (c["fuel"], c["gearbox"], c["engine_l"], c["power_kw"], c["mileage_km"], c["city"]) == (
        "Benzinas", None, 1.6, 85, 120000, None)


def test_year_only_and_no_price():
    c = parse_cards(card_html(["Dyzelinas"], head=("2009",), price="Kaina sutartinė"))[0]
    assert (c["year"], c["first_reg"], c["body_type"], c["price_eur"]) == (2009, "2009", None, None)
