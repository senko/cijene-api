import datetime
import logging
import re
from typing import Generator, NamedTuple
from urllib.parse import parse_qs, urljoin, urlparse

from bs4 import BeautifulSoup

from common.barcodes import is_restricted
from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

PRICE_COLUMN = "MaloprodajnaCijena"


class ShellFile(NamedTuple):
    """A station's goods price list, as its link on the page describes it."""

    code: str
    time: str  # YYYYMMDDHHMM, local export time
    url: str


class ShellCrawler(BaseCrawler):
    """
    Crawler for Shell (fuel station shops, run by Coral Croatia).

    One page links the last ~26 files of every station: per station a goods
    list, a services list and (in most) a café menu. All stations are exported
    once a day, at a time that drifts between about 06:00 and 13:00 local
    time; some days have no export, some have more than one. The link gives
    the station code and the export time. Store details come from
    enrichment/stores.csv.

    The CSVs are in the rulebook 1584 format: UTF-8 with a BOM,
    semicolon-separated, one price column and a DA/NE sale flag. The EAN
    column can hold a list of EANs. Fuel prices are not published.
    """

    CHAIN = "shell"
    INDEX_URL = "https://www.coralenergy.hr/services/retail-stations/"

    # The goods list of a station; services ("BenzinskiServis-USLUGE") and the
    # café menu ("Restoran-USLUGE") are skipped
    GOODS_TYPE = "BenzinskiServis-ROBA"

    # The link's "date" parameter: export time
    EXPORT_TIME = re.compile(r"^\d{12}$")

    # 38 requests per crawl
    REQUEST_DELAY = 0.25

    PRICE_MAP = {
        "price": (PRICE_COLUMN, True),
        "unit_price": ("CijenaZaJedinicuMjere", False),
        "anchor_price": ("BaznaCijena", False),
    }

    # "Barkod" has other codes (UPC-A, ITF-14) and is not used
    FIELD_MAP = {
        "product": ("Naziv", True),
        "product_id": ("Sifra", True),
        "brand": ("Marka", False),
        "quantity": ("NetoKolicina", False),
        "unit": ("JedinicaMjere", False),
        "barcode": ("EANBarkod", False),
        "category": ("", False),
    }

    BOOL_MAP = {
        "on_special": ("PosebniOblikProdaje", False),
    }

    # Without the flag, sale prices would pass as regular prices
    REQUIRED_COLUMNS = [
        "Naziv",
        "Sifra",
        "Marka",
        "JedinicaMjere",
        PRICE_COLUMN,
        "PosebniOblikProdaje",
        "EANBarkod",
        "BaznaCijena",
    ]

    # Rulebook 1584: net quantity and unit price only where they apply
    OPTIONAL_COLUMNS = ["NetoKolicina", "CijenaZaJedinicuMjere"]

    # The "BaznaCijena" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_price = 0

    def get_files(self, date: datetime.date) -> dict[str, ShellFile]:
        """
        Find each station's goods price list for the date.

        A list exported on the date is that date's list. There is no
        carry-forward: before the day's export the date has no files.

        Args:
            date: The date of the price lists

        Returns:
            The file by station code; empty if no station has a file for the
            date

        Raises:
            ValueError: The page has no goods price lists, or none of their
                links has the known format.
        """
        soup = BeautifulSoup(self.fetch_text(self.INDEX_URL), "html.parser")

        day = f"{date:%Y%m%d}"
        stations: set[str] = set()
        repeated: set[str] = set()
        files: dict[str, ShellFile] = {}
        bad = 0
        for link in soup.select("a.price-list__link[href]"):
            href = str(link["href"])
            params = parse_qs(urlparse(href).query)
            if params.get("type") != [self.GOODS_TYPE]:
                continue

            code = params.get("station", [""])[0]
            time = params.get("date", [""])[0]
            if not (code and self.EXPORT_TIME.match(time)):
                bad += 1
                continue

            stations.add(code)
            if time[:8] != day:
                continue

            known = files.get(code)
            if known:
                repeated.add(code)
                if known.time > time:
                    continue
            files[code] = ShellFile(code, time, urljoin(self.INDEX_URL, href))

        # Links of a changed format would otherwise look like a day without data
        if not stations:
            if bad:
                raise ValueError(f"Unexpected Shell link format in {bad} goods links")
            raise ValueError("No goods price lists on the Shell page")
        if bad:
            logger.warning(f"Shell: {bad} goods links with an unexpected format")
        if repeated:
            logger.info(
                f"Shell: more than one file for {date} in {len(repeated)} "
                "station(s), using the latest"
            )

        missing = sorted(stations - files.keys())
        if files and missing:
            # A partial export at crawl time, or a closed station
            logger.info(
                f"Shell: no price list for {date} in {len(missing)} station(s): "
                f"{', '.join(missing)}"
            )
        return files

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        self._skipped_price = 0
        files = self.get_files(date)
        if not files:
            logger.info(f"No Shell price list for {date}")
            return

        empty = []
        for code, file in sorted(files.items()):
            try:
                content = self.fetch_text(file.url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Shell {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.get_mapped_store(code, f"Shell {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Shell: empty price list for {date} in {len(empty)} station(s): "
                f"{', '.join(empty)}"
            )
        logger.info(f"Shell: skipped {self._skipped_price:,} rows with price <= 0")

    def keep_row(self, row: dict[str, str]) -> bool:
        # GLAS ISTRE (newspaper) at 0,00 in some stations. An empty or
        # unreadable price is kept, so parse_csv_row reports it.
        price = self.parse_price(row.get(PRICE_COLUMN), required=False)
        if price is not None and price <= 0:
            self._skipped_price += 1
            return False
        return True

    @staticmethod
    def pick_ean(eans: str) -> str:
        """
        Choose one EAN from the list in the EAN column.

        "3850120470057, 3858891590226": several EANs for one product, in a
        different order each day and station. The lowest EAN-13, else the
        lowest EAN-8, so the barcode stays the same. In-store and regional
        codes (GS1 restricted circulation, such as 2000000006062) are never
        chosen.

        Returns:
            The EAN, or "" if the list has no global EAN
        """
        candidates = sorted(
            ean
            for ean in (part.strip() for part in eans.split(","))
            if ean.isdigit() and len(ean) in (8, 13) and not is_restricted(ean)
        )
        ean13 = [ean for ean in candidates if len(ean) == 13]
        return (ean13 or candidates or [""])[0]

    def fix_product_data(self, data: dict) -> dict:
        data["barcode"] = self.pick_ean(data["barcode"])

        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = ShellCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
