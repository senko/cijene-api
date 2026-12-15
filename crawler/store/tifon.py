import datetime
import logging
import re
from typing import Generator, NamedTuple
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

CODE_COLUMN = "Šifra"


class TifonFile(NamedTuple):
    """A station's goods price list, as its name on the page describes it."""

    code: str
    sequence: str  # "000"; probably the list's number within the day
    time: str  # HHMM, local export time
    url: str


class TifonCrawler(BaseCrawler):
    """
    Crawler for Tifon (fuel station shops, MOL Group).

    The price-list page shows the files of one date: per station a goods
    list, exported every day at about 06:00 local time. Earlier dates use the
    same page with another date (from 2026-11-17). The file name carries the
    station code; the store details come from enrichment/stores.csv.

    The CSVs are UTF-8 with a BOM, semicolon-separated, with the columns of
    the repealed NN 101/2026 rules: one price column, a DA/NE sale flag with
    the sale name, and availability. Rulebook 1584 does not require the last
    two. Fuel prices are not published.
    """

    CHAIN = "tifon"
    INDEX_URL = "https://tifon.hr/hr/vozite-se-s-nama/popis-maloprodajnih-cijena/"

    # 55 requests per crawl
    REQUEST_DELAY = 0.25

    # Link text: Benzinska postaja_Banići Slano_054T_000_12.12.2026_0600
    # (station code, sequence number, date, time)
    FILE_PATTERN = re.compile(r"_(\d{3}T)_(\d{3})_(\d\d\.\d\d\.\d{4})_(\d{4})$")

    # Tifon writes "no brand" in three ways
    NO_BRAND = frozenset({"NEMA BRENDA", "NEMA BRANDA", "NEMA"})

    # HL ISPLATA DOBITKA 1 EUR: lottery payout, not a product
    SKIPPED_CODES = frozenset({"26829"})

    PRICE_MAP = {
        "price": ("Maloprodajna cijena", True),
        "unit_price": ("Cijena za jedinicu mjere (ako je primjenjivo)", False),
        "anchor_price": ("Bazna cijena", False),
    }

    FIELD_MAP = {
        "product": ("Naziv proizvoda", True),
        "product_id": (CODE_COLUMN, True),
        "brand": ("Marka", False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("Barkod (ako ima)", False),
        "category": ("", False),
        "special_sale_type": ("Naziv posebnog oblika prodaje", False),
    }

    BOOL_MAP = {
        "on_special": ("Poseban oblik prodaje (DA / NE)", False),
        "available": ("Dostupnost (dostupan ili nedostupan)", False),
    }

    # Without the flag, sale prices would pass as regular prices
    REQUIRED_COLUMNS = [
        "Naziv proizvoda",
        CODE_COLUMN,
        "Marka",
        "Jedinica mjere",
        "Maloprodajna cijena",
        "Poseban oblik prodaje (DA / NE)",
        "Bazna cijena",
        "Barkod (ako ima)",
    ]

    # Not in rulebook 1584 (sale name, availability), or only where they apply
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Cijena za jedinicu mjere (ako je primjenjivo)",
        "Naziv posebnog oblika prodaje",
        "Dostupnost (dostupan ili nedostupan)",
    ]

    # The "Bazna cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_rows = 0

    def get_files(self, date: datetime.date) -> dict[str, TifonFile]:
        """
        Find each station's goods price list for the date.

        Args:
            date: The date of the price lists

        Returns:
            The file by station code; empty if the page has no files for the
            date

        Raises:
            ValueError: The page has neither a file list nor the "no price
                lists" message, or none of its file names has the known format.
        """
        url = f"{self.INDEX_URL}?tab=proizvodi&date={date:%Y-%m-%d}"
        soup = BeautifulSoup(self.fetch_text(url), "html.parser")

        items = soup.select("li.mdf-file-item")
        if not items:
            if soup.select_one("p.mdf-message"):
                return {}
            raise ValueError("Unexpected Tifon price-list page")

        day = f"{date:%d.%m.%Y}"
        files: dict[str, TifonFile] = {}
        for item in items:
            name_tag = item.select_one("span.mdf-file-name")
            link = item.select_one("a.mdf-file-button[href]")
            name = name_tag.get_text(strip=True) if name_tag else ""
            m = self.FILE_PATTERN.search(name)
            if not (m and link):
                logger.warning(f"Unexpected Tifon file entry: {name!r}")
                continue

            code, sequence, file_day, time = m.groups()
            if file_day != day:
                logger.warning(f"Tifon file for {file_day} listed for {day}: {name}")
                continue

            file = TifonFile(code, sequence, time, urljoin(url, str(link["href"])))
            known = files.get(code)
            if known:
                logger.info(f"Tifon {code} has more than one file for {date}")
                if (known.sequence, known.time) == (sequence, time):
                    logger.warning(
                        f"Tifon {code}: two files named alike, using {known.url}"
                    )
                    continue
                if (known.sequence, known.time) > (sequence, time):
                    continue
            files[code] = file

        # A list without a usable entry is a format change, not a day without data
        if not files:
            raise ValueError(
                f"None of the {len(items)} Tifon file entries is a price list for {date}"
            )
        return files

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        self._skipped_rows = 0
        files = self.get_files(date)
        if not files:
            logger.info(f"No Tifon price list for {date}")
            return

        empty = []
        for code, file in sorted(files.items()):
            try:
                content = self.fetch_text(file.url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Tifon {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.get_mapped_store(code, f"Tifon {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Tifon: empty price list for {date} in {len(empty)} station(s): "
                f"{', '.join(empty)}"
            )
        logger.info(f"Tifon: skipped {self._skipped_rows:,} lottery payout rows")

    def keep_row(self, row: dict[str, str]) -> bool:
        if row.get(CODE_COLUMN) in self.SKIPPED_CODES:
            self._skipped_rows += 1
            return False
        return True

    def fix_product_data(self, data: dict) -> dict:
        if data["brand"].upper() in self.NO_BRAND:
            data["brand"] = ""

        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = TifonCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
