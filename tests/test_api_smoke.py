"""Felületes smoke teszt: elérhetők-e az adatforrások, és a projekt teljes időszakára
(az Olist rendelések kb. 2016-09 és 2018-10 között vannak) adnak-e adatot.

Futtatás:  python -m unittest tests.test_api_smoke -v
Csak standard könyvtárat használ, nem kell hozzá semmit telepíteni.
"""
import json
import unittest
import urllib.request

TIMEOUT = 30
YEARS = (2016, 2017, 2018)


def open_url(url):
    req = urllib.request.Request(url, headers={"User-Agent": "bi-hw-smoke-test"})
    return urllib.request.urlopen(req, timeout=TIMEOUT)


def get_json(url):
    with open_url(url) as resp:
        assert resp.status == 200, f"{url} -> HTTP {resp.status}"
        return json.loads(resp.read().decode("utf-8"))


class KaggleTest(unittest.TestCase):
    def check_dataset(self, ref):
        data = get_json(f"https://www.kaggle.com/api/v1/datasets/view/{ref}")
        self.assertIn("olist", json.dumps(data).lower())

    def test_olist_ecommerce(self):
        self.check_dataset("olistbr/brazilian-ecommerce")

    def test_olist_marketing_funnel(self):
        self.check_dataset("olistbr/marketing-funnel-olist")

    def test_download_without_login(self):
        # Csak a fejléceket nézzük, a ~45 MB-os zipet nem töltjük le.
        url = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
        with open_url(url) as resp:
            self.assertEqual(resp.status, 200)
            self.assertIn("zip", resp.headers.get("Content-Type", ""))


class IbgeSidraTest(unittest.TestCase):
    # Az első sor a fejléc, utána államonként egy sor (27 szövetségi egység).
    def check_states(self, table, variable):
        for year in YEARS:
            with self.subTest(year=year):
                rows = get_json(f"https://apisidra.ibge.gov.br/values/t/{table}/n3/all/v/{variable}/p/{year}")
                self.assertEqual(len(rows) - 1, 27)
                self.assertTrue(rows[1]["V"].isdigit())

    def test_population_by_state(self):
        self.check_states(6579, 9324)

    def test_gdp_by_state(self):
        self.check_states(5938, 37)


class BcbSgsTest(unittest.TestCase):
    BASE = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{}/dados?formato=json&dataInicial=01/09/2016&dataFinal=31/10/2018"

    def test_usd_brl_rate(self):
        rows = get_json(self.BASE.format(1))
        self.assertGreater(len(rows), 500)  # kb. 26 hónapnyi munkanap
        self.assertEqual(rows[0]["data"], "01/09/2016")
        self.assertTrue(2.0 < float(rows[0]["valor"]) < 6.0)

    def test_ipca_inflation(self):
        rows = get_json(self.BASE.format(433))
        self.assertEqual(len(rows), 26)  # havi adat, 2016-09 .. 2018-10
        self.assertEqual(set(rows[0]), {"data", "valor"})


class NagerDateTest(unittest.TestCase):
    def test_brazil_holidays(self):
        for year in YEARS:
            with self.subTest(year=year):
                rows = get_json(f"https://date.nager.at/api/v3/PublicHolidays/{year}/BR")
                self.assertGreater(len(rows), 5)
                self.assertIn(f"{year}-12-25", {r["date"] for r in rows})


if __name__ == "__main__":
    unittest.main(verbosity=2)
