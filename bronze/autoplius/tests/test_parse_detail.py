from autoplius_parse import normalize_phone, parse_detail


def test_private_detail(load):
    d = parse_detail(load("detail_private.html"))
    assert (d["first_reg"], d["mileage_km"], d["engine_cc"], d["power_hp"], d["power_kw"]) == ("2015-12", 275146, 1998, 150, 110)
    assert (d["fuel"], d["body_type"], d["doors"], d["drive"], d["gearbox"]) == (
        "Dyzelinas", "Universalas", "4/5", "Priekiniai", "Automatinė")
    assert (d["colour"], d["inspection_valid_to"], d["wheel_size"], d["seats"]) == ("Pilka / sidabrinė", "2027-08", "R17", 5)
    assert (d["co2_g_km"], d["first_reg_country"], d["registration_fee_eur"]) == (116, "Vokietija", 0.0)
    assert {"group": "Salonas", "name": "Šildomos sėdynės"} in d["features"]
    assert (d["price_eur"], d["seller_type"], d["dealer_name"], d["dealer_slug"]) == (8888, "private", None, None)
    assert (d["seller_city"], d["identity_verified"], d["vin_given"]) == ("Klaipėda, Lietuva", True, False)
    assert d["phone"] == "+37060000001"
    assert d["other_params"] == []


def test_no_json_values(load):
    for name in ("detail_private.html", "detail_dealer.html"):
        d = parse_detail(load(name))
        for key, value in d.items():
            if key in ("features", "other_params"):          # lists of flat dicts: dlt child tables
                assert all(isinstance(v, dict) and all(not isinstance(x, (dict, list)) for x in v.values()) for v in value)
            else:
                assert not isinstance(value, (dict, list)), key


def test_dealer_detail(load):
    d = parse_detail(load("detail_dealer.html"))
    assert (d["seller_type"], d["dealer_name"], d["dealer_slug"], d["vin_given"]) == ("dealer", "CAR NATION", "carnation", True)
    assert (d["battery_kwh"], d["electric_range_km"], d["kerb_weight_kg"], d["euro_standard"]) == (13.0, 50, 1736, "Euro 6")
    assert (d["engine_cc"], d["power_hp"], d["power_kw"]) == (1395, 245, 180)
    assert d["phone"] == "+37060000002"


def test_vin_and_sdk_never_stored(load):
    d = parse_detail(load("detail_dealer.html"))
    assert "WVGZZZ" not in str(d)
    assert "SDK" not in str(d)
    assert not any(k.startswith("sdk") for k in d)


def test_unlabeled_row_goes_to_detail_column(load):
    d = parse_detail(load("detail_dealer.html"))
    assert (d["fuel"], d["fuel_detail"]) == ("Benzinas / elektra", "Įkraunamas (Plug-in)")


def test_unknown_label_goes_to_other_params():
    html = ('<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div>'
            '<div class="parameter-row"><div class="parameter-label">Naujas laukas</div><div class="parameter-value">X</div></div>'
            '<div class="parameter-row"><div class="parameter-label">Skelbimo ID</div><div class="parameter-value">A1</div></div>')
    d = parse_detail(html)
    assert d["mileage_km"] == 1
    assert d["other_params"] == [{"label": "Naujas laukas", "value": "X"}]


def test_number_parsing():
    html = ('<div class="parameter-row"><div class="parameter-label">CO₂ emisija, g/km</div><div class="parameter-value">~ 116 g/km</div></div>'
            '<div class="parameter-row"><div class="parameter-label">Registracijos mokestis</div><div class="parameter-value">173.04 €</div></div>'
            '<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">84 917 km</div></div>')
    d = parse_detail(html)
    assert (d["co2_g_km"], d["registration_fee_eur"], d["mileage_km"]) == (116, 173.04, 84917)


def test_helpdesk_number_never_taken():
    html = ('<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div>'
            '<div class="contact-phone">Tel. +370 669 00066</div>')
    assert parse_detail(html)["phone"] is None


def test_no_parameter_rows_is_empty():
    assert parse_detail("<html><body>Just a moment...</body></html>") is None


def test_normalize_phone():
    assert normalize_phone("tel:+370 634 64668") == "+37063464668"
    assert normalize_phone("abc") is None


def test_price_with_leading_child_element():
    html = ('<div class="parameter-row"><div class="parameter-label">Rida</div><div class="parameter-value">1 km</div></div>'
            '<div class="announcement-price"><div class="price"><span class="old">9 999 €</span> 8 888 €</div></div>')
    assert parse_detail(html)["price_eur"] is not None


def test_description_keeps_lines_and_hides_phones():
    from bs4 import BeautifulSoup
    from autoplius_parse import _description
    html = ('<div class="announcement-description js-comment-body">Puiki būklė ,  dokumentai vokiški.<br/>\n\n'
            'Skambinkite +370 612 34567 arba 8 612 34567, 861234567.<br/>Rida 180000 km, kaina 8500 Eur</div>')
    assert _description(BeautifulSoup(html, "html.parser")) == (
        "Puiki būklė , dokumentai vokiški.\n"
        "Skambinkite [phone] arba [phone], [phone].\n"
        "Rida 180000 km, kaina 8500 Eur")


def test_description_missing_is_empty_string():
    from bs4 import BeautifulSoup
    from autoplius_parse import _description
    assert _description(BeautifulSoup("<div></div>", "html.parser")) == ""
