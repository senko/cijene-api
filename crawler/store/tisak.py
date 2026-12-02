import datetime
import logging
import re
from typing import Generator, NamedTuple
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)


class TisakFile(NamedTuple):
    """A store's goods price list, as its name on the index describes it."""

    code: str
    address: str  # street, postcode and city with "_" for spaces
    day: str  # YYYYMMDD
    time: str  # HHMM, local export time
    url: str


class TisakCrawler(BaseCrawler):
    """
    Crawler for Tisak (newsstands).

    The index lists the files of all stores, newest first, 300 per page: per
    store and day a goods list (ROBA) and a services list (USLUGA), exported
    at about 03:00-04:00 local time on the day they are for. The file name
    carries the store code and its address, postcode and city; there is no
    other store data.

    The CSVs are in the rulebook 1584 format, the same export as iNovine:
    UTF-8 with a BOM, semicolon-separated, one price column and a DA/NE sale
    flag.
    """

    CHAIN = "tisak"
    INDEX_URL = "https://www.tisak.hr/cjenici/"
    PAGE_URL = INDEX_URL + "?cjenici_page={page}"

    # 776 files per crawl; Cloudflare did not challenge this pace. It
    # challenges a faked browser User-Agent on the HTML pages, so USER_AGENT
    # stays unset.
    REQUEST_DELAY = 0.25

    # 32497003047#KIOSK#MIROSLAVA_KRLEŽE_8_47104_KARLOVAC#930340#ROBA#26335#20261201_0406.csv
    # "ROBA" is the goods list; the services list ("USLUGA") does not match.
    FILE_PATTERN = re.compile(r"#([^#]+)#(\d+)#ROBA#\d+#(\d{8})_(\d{4})\.csv$")

    # MIROSLAVA_KRLEŽE_8_47104_KARLOVAC, PULA,_STOJA_14a_52100_PULA_(POLA)
    ADDRESS_PATTERN = re.compile(r"^(.+)_(\d{5})_(.+)$")

    PRICE_MAP = {
        "price": ("MP cijena", False),
        "unit_price": ("Cijena za jedinicu mj.", False),
        "anchor_price": ("Bazna cijena", False),
    }

    # "EAN barkod" has the same values as "Barkod"
    FIELD_MAP = {
        "product": ("Naziv artikla", True),
        "product_id": ("Šifra artikla", True),
        "brand": ("Marka", False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("Barkod", False),
        "category": ("", False),
    }

    # DA/NE. There is no separate special price and no name for the sale.
    BOOL_MAP = {
        "on_special": ("Akcija", False),
    }

    # Without the flag, sale prices would pass as regular prices.
    REQUIRED_COLUMNS = [
        "Naziv artikla",
        "Šifra artikla",
        "Marka",
        "Jedinica mjere",
        "MP cijena",
        "Akcija",
        "Barkod",
        "Bazna cijena",
    ]

    # Rulebook 1584: net quantity and unit price only where they apply
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Cijena za jedinicu mj.",
    ]

    # The "Bazna cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def get_files(self, soup: BeautifulSoup) -> list[TisakFile]:
        """
        Read the goods price lists linked on one index page.

        Args:
            soup: An index page

        Returns:
            The goods price lists, in page order
        """
        files = []
        for link in soup.select("ul.tisak-price-list a[href]"):
            # The link text is the file name; the URL is the name, URL-encoded
            m = self.FILE_PATTERN.search(link.get_text(strip=True))
            if m:
                address, code, day, time = m.groups()
                url = urljoin(self.INDEX_URL, str(link["href"]))
                files.append(TisakFile(code, address, day, time, url))
        return files

    def get_store_files(self, date: datetime.date) -> dict[str, TisakFile]:
        """
        Find each store's goods price list for the date.

        The index is sorted newest first, so the pages are read until one
        has only files older than the date, or there are no more pages. A
        single older file (a re-upload) does not end the scan.

        Args:
            date: The date of the price lists

        Returns:
            The file by store code
        """
        day = f"{date:%Y%m%d}"
        files: dict[str, TisakFile] = {}
        seen_urls: set[str] = set()
        page = 1
        while True:
            url = self.INDEX_URL if page == 1 else self.PAGE_URL.format(page=page)
            soup = BeautifulSoup(self.fetch_text(url), "html.parser")
            page_files = self.get_files(soup)
            if not page_files:
                if page == 1:
                    raise ValueError("No goods price lists on the Tisak page")
                logger.warning(f"No goods price lists on Tisak index page {page}")
                break

            # If the page parameter stopped working, every page would be page 1
            page_urls = {f.url for f in page_files}
            if page_urls <= seen_urls:
                logger.warning(f"Tisak index page {page} repeats earlier files")
                break
            seen_urls |= page_urls

            for file in page_files:
                if file.day != day:
                    continue
                known = files.get(file.code)
                if known:
                    logger.info(f"Tisak {file.code} has more than one file for {date}")
                    if known.time > file.time:
                        continue
                files[file.code] = file

            if max(f.day for f in page_files) < day:
                break
            if not soup.select_one("a.next.page-numbers"):
                break
            page += 1

        return files

    def make_store(self, code: str, address: str) -> Store:
        """
        Build a store from the address part of its file name.

        Args:
            code: Store code
            address: Street, postcode and city with "_" for spaces

        Returns:
            The store, without products
        """
        store = Store(
            chain=self.CHAIN,
            store_id=code,
            name=f"Kiosk {code}",
            store_type="kiosk",
            city="",
            street_address="",
        )

        m = self.ADDRESS_PATTERN.match(address)
        if not m:
            logger.warning(
                f"Unexpected Tisak address {address!r} for {code}, "
                "keeping the store without details"
            )
            return store

        street, zipcode, city = (part.replace("_", " ") for part in m.groups())
        # All-caps in most file names: TRG_BANA_JELAČIĆA_17 -> Trg Bana Jelačića 17
        store.street_address = " ".join(street.split()).title()
        store.zipcode = zipcode
        # PULA_(POLA) -> PULA; normalize_city in output.py makes it "Pula"
        store.city = re.sub(r"\s*\(.*\)$", "", city)
        return store

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        files = self.get_store_files(date)
        if not files:
            logger.info(f"No Tisak price list for {date}")
            return

        empty = []
        for code, file in sorted(files.items()):
            try:
                content = self.fetch_text(file.url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Tisak {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.make_store(code, file.address)
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Tisak: empty goods list for {date} in {len(empty)} store(s): "
                f"{', '.join(empty)}"
            )

    def fix_product_data(self, data: dict) -> dict:
        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = TisakCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
