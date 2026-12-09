import requests

import autoplius_api as api

URL = "https://autoplius.lt/skelbimai/volkswagen-passat-33081940.html"


class FakeResponse:
    def __init__(self, status=200, text="", url=URL):
        self.status_code, self.text, self.url = status, text, url


def http_error(status):
    return requests.HTTPError(f"{status}", response=FakeResponse(status))


def patch_get(monkeypatch, result):
    def fake_get(url):
        if isinstance(result, Exception):
            raise result
        return result
    monkeypatch.setattr(api, "get", fake_get)


def test_ok(monkeypatch, load):
    patch_get(monkeypatch, FakeResponse(text=load("detail_private.html")))
    status, outcome, parsed = api.fetch_detail(33081940, URL)
    assert (status, outcome) == (200, "ok")
    assert parsed["params"]["Spalva"] == "Pilka / sidabrinė"


def test_404_is_gone(monkeypatch):
    patch_get(monkeypatch, http_error(404))
    assert api.fetch_detail(33081940, URL) == (404, "gone", None)


def test_410_is_gone(monkeypatch):
    patch_get(monkeypatch, http_error(410))
    assert api.fetch_detail(33081940, URL) == (410, "gone", None)


def test_redirect_away_is_gone(monkeypatch, load):
    patch_get(monkeypatch, FakeResponse(text=load("detail_private.html"),
                                        url="https://autoplius.lt/skelbimai/naudoti-automobiliai"))
    assert api.fetch_detail(33081940, URL) == (200, "gone", None)


def test_empty_page(monkeypatch):
    patch_get(monkeypatch, FakeResponse(text="<html>Just a moment...</html>"))
    assert api.fetch_detail(33081940, URL) == (200, "parse_empty", None)


def test_server_error_after_retries(monkeypatch):
    patch_get(monkeypatch, http_error(503))
    assert api.fetch_detail(33081940, URL) == (503, "error", None)


def test_connection_error(monkeypatch):
    patch_get(monkeypatch, requests.ConnectionError("down"))
    assert api.fetch_detail(33081940, URL) == (None, "error", None)


def test_block_give_up_is_error(monkeypatch):
    patch_get(monkeypatch, RuntimeError("Blocked for over 240 min"))
    assert api.fetch_detail(33081940, URL) == (None, "error", None)


def test_iter_details_yields_every_listing(monkeypatch):
    monkeypatch.setattr(api, "fetch_detail", lambda lid, url: (200, "ok", {"id": lid}))
    got = sorted(api.iter_details([(1, "u1"), (2, "u2"), (3, "u3")], max_workers=2))
    assert got == [(1, 200, "ok", {"id": 1}), (2, 200, "ok", {"id": 2}), (3, 200, "ok", {"id": 3})]


def test_parse_exception_is_error(monkeypatch):
    patch_get(monkeypatch, FakeResponse(text="<html></html>"))
    def boom(html):
        raise TypeError("layout surprise")
    monkeypatch.setattr(api, "parse_detail", boom)
    assert api.fetch_detail(33081940, URL) == (200, "error", None)
