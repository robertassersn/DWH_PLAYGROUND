from autoplius_parse import normalize_phone, parse_detail


def test_private_detail(load):
    d = parse_detail(load("detail_private.html"))
    assert d["params"]["Pirma registracija"] == "2015-12"
    assert d["params"]["Durų skaičius"] == "4/5"
    assert d["params"]["Varantieji ratai"] == "Priekiniai"
    assert d["params"]["Spalva"] == "Pilka / sidabrinė"
    assert "Kėbulo numeris (VIN)" not in d["params"]
    assert not any(k.startswith("Patikrinkite") for k in d["params"])
    assert "Šildomos sėdynės" in d["features"]
    assert (d["price_eur"], d["seller_type"], d["dealer_name"], d["dealer_slug"]) == (8888, "private", None, None)
    assert (d["seller_city"], d["identity_verified"], d["vin_given"]) == ("Klaipėda, Lietuva", True, False)
    assert d["phone"] == "+37060000001"


def test_dealer_detail(load):
    d = parse_detail(load("detail_dealer.html"))
    assert (d["seller_type"], d["dealer_name"], d["dealer_slug"], d["vin_given"]) == ("dealer", "CAR NATION", "carnation", True)
    assert d["phone"] == "+37060000002"
    assert "WVGZZZ" not in str(d)


def test_unlabeled_row_joins_previous(load):
    d = parse_detail(load("detail_dealer.html"))
    assert d["params"]["Kuro tipas"] == "Benzinas / elektra; Įkraunamas (Plug-in)"
    assert "" not in d["params"]


def test_helpdesk_number_never_taken():
    html = ('<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div>'
            '<div class="contact-phone">Tel. +370 669 00066</div>')
    assert parse_detail(html)["phone"] is None


def test_no_parameter_rows_is_empty():
    assert parse_detail("<html><body>Just a moment...</body></html>") is None


def test_normalize_phone():
    assert normalize_phone("tel:+370 634 64668") == "+37063464668"
    assert normalize_phone("abc") is None


def test_sdk_code_never_stored(load):
    assert "SDK" not in parse_detail(load("detail_dealer.html"))["params"]


def test_price_with_leading_child_element():
    html = ('<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div>'
            '<div class="announcement-price"><div class="price"><span class="old">9 999 €</span> 8 888 €</div></div>')
    assert parse_detail(html)["price_eur"] is not None
