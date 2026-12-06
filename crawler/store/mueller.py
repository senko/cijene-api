import datetime
import logging
import re
import subprocess
from decimal import Decimal
from time import sleep
from typing import Generator
from urllib.parse import unquote, urljoin, urlsplit

from bs4 import BeautifulSoup

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)


class MuellerCrawler(BaseCrawler):
    """
    Crawler for Müller (drugstores).

    One index page links a CSV per store for each day still online. The links
    are signed Google Cloud Storage URLs, valid for 24 hours, so the crawler
    reads the index page on every run. The file names carry the store's street
    and city with no separator between the two, so the store details come
    from enrichment/stores.csv, keyed by the store code in the file name.
    """

    CHAIN = "mueller"
    BASE_URL = "https://www.mueller.hr"
    INDEX_URL = BASE_URL + "/usluge/popis-maloprodajnih-cijena/"
    DAY_PATH = "/{date:%Y/%m/%d}/"

    # 84698789700_prodavaonica_Zvonimirova 3 Rijeka_4967_cjenik roba_1733_20261126_0609.csv
    # "cjenik roba" is the goods list; a services list ("cjenik usluga") would
    # not match.
    FILE_PATTERN = re.compile(r"_(\d{4})_cjenik roba_(\d+)_(\d{8})_(\d{4})\.csv$")

    # Testers (0,01-0,03 €), gift card carriers, displays
    MIN_PRICE = Decimal("0.05")

    # TEMPORARY, remove when Müller lets non-browser clients read the index
    # page. See get_links_from_browser.
    INDEX_SCRIPT = "mueller-index"
    INDEX_SCRIPT_TIMEOUT = 120

    PRICE_MAP = {
        "price": ("MALOPRODAJNA CIJENA", False),
        "unit_price": ("CIJENA ZA JEDINICU MJERE", False),
        "anchor_price": ("BAZNA CIJENA", False),
    }

    # EAN BARKOD is the same as BARKOD in every row
    FIELD_MAP = {
        "product": ("NAZIV ROBE", True),
        "product_id": ("ŠIFRA", True),
        "brand": ("MARKA", False),
        "quantity": ("NETO KOLIČINA", False),
        "unit": ("JEDINICA MJERE", False),
        "barcode": ("BARKOD", False),
        "category": ("", False),
    }

    # DA/NE. There is no separate special price and no name for the sale.
    BOOL_MAP = {
        "on_special": ("POSEBAN OBLIK PRODAJE (DA/NE)", False),
    }

    # Without the flag, sale prices would pass as regular prices.
    REQUIRED_COLUMNS = [
        "NAZIV ROBE",
        "ŠIFRA",
        "MARKA",
        "JEDINICA MJERE",
        "MALOPRODAJNA CIJENA",
        "POSEBAN OBLIK PRODAJE (DA/NE)",
        "BARKOD",
        "BAZNA CIJENA",
    ]

    OPTIONAL_COLUMNS = [
        "NETO KOLIČINA",
        "CIJENA ZA JEDINICU MJERE",
        "EAN BARKOD",
    ]

    # The "BAZNA CIJENA" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_low_price = 0

    def fetch_index(self) -> str | None:
        """
        Download the index page.

        Returns:
            The page, or None if the bot protection answered instead
        """

        def send() -> str | None:
            logger.debug(f"Fetching {self.INDEX_URL}")
            response = self.client.get(self.INDEX_URL)
            # The bot protection answers with a 403: an empty one to httpx, a
            # challenge page to curl (2026-12-06). Caught before
            # raise_for_status, which would mark the crawler blocked and
            # refuse the CSV downloads too.
            if response.status_code in self.BLOCKED_STATUS:
                return None
            response.raise_for_status()
            return response.text

        return self._with_retry(self.INDEX_URL, send)

    def get_links_from_browser(self) -> list[str]:
        """
        Read the CSV links on the index page with a headless browser.

        TEMPORARY, remove when Müller lets non-browser clients read the index
        page. Since 2026-11-26 the page answers them with HTTP 403 (Fastly).
        The CSV files are on Google Cloud Storage, without the check.

        mueller-index is not in this repository and must be in PATH. It prints
        the CSV links on the page, one per line. It finds no links in some runs
        (3 of 21 on 2026-12-06), so a failed run is tried once more.

        Returns:
            Link URLs

        Raises:
            CrawlerBlocked: mueller-index found no links in either run. That is
                the outcome without the fallback, too.
        """
        logger.warning(
            f"Mueller: HTTP 403 on {self.INDEX_URL}, "
            f"reading the page with {self.INDEX_SCRIPT}"
        )

        links = self.run_index_script()
        if not links:
            logger.warning(f"Mueller: trying {self.INDEX_SCRIPT} again in 15 s")
            sleep(15)
            links = self.run_index_script()

        if not links:
            self.blocked = True
            raise CrawlerBlocked(
                f"{self.CHAIN}: HTTP 403 on {self.INDEX_URL}, "
                f"and {self.INDEX_SCRIPT} found no links"
            )

        return links

    def run_index_script(self) -> list[str]:
        """Run mueller-index once and return its links; empty on failure."""
        try:
            result = subprocess.run(
                [self.INDEX_SCRIPT],
                capture_output=True,
                text=True,
                timeout=self.INDEX_SCRIPT_TIMEOUT,
                check=True,
            )
        except (OSError, subprocess.SubprocessError) as err:
            logger.warning(f"Mueller: {self.INDEX_SCRIPT} failed: {err}")
            return []

        # The script exits with 0 also when the page doesn't load
        links = result.stdout.split()
        if not links:
            logger.warning(f"Mueller: {self.INDEX_SCRIPT} found no links")
        return links

    def get_index_links(self) -> list[str]:
        """Return the URLs of all links on the index page."""
        content = self.fetch_index()
        if content is None:
            return self.get_links_from_browser()

        soup = BeautifulSoup(content, "html.parser")
        return [
            urljoin(self.INDEX_URL, str(link["href"]))
            for link in soup.select("a[href]")
        ]

    def get_store_urls(self, date: datetime.date) -> dict[str, str]:
        """
        Find the CSV of each store for the date on the index page.

        Args:
            date: The date of the price lists

        Returns:
            CSV URL by store code; empty if the date has no price lists
        """
        day_path = self.DAY_PATH.format(date=date)
        expected_date = f"{date:%Y%m%d}"

        latest: dict[str, tuple[tuple[str, int], str]] = {}
        other_dates = 0
        for url in self.get_index_links():
            # The links are signed, so the URL ends with the query string
            path = urlsplit(url).path
            if day_path not in path or not path.endswith(".csv"):
                continue

            filename = unquote(path.rsplit("/", 1)[-1])
            m = self.FILE_PATTERN.search(filename)
            if not m:
                logger.warning(f"Skipping {filename}: unexpected file name")
                continue

            store_id, number, file_date, time = m.groups()

            # A day's folder can hold the files of other days: 2026/11/17
            # held 12.11. to 17.11.
            if file_date != expected_date:
                other_dates += 1
                continue

            version = (time, int(number))

            # A changed price list for the same day replaces the earlier one
            if store_id in latest:
                logger.info(f"Mueller {store_id} has more than one file for {date}")
                if version < latest[store_id][0]:
                    continue
            latest[store_id] = (version, url)

        if other_dates:
            logger.warning(
                f"Mueller: skipped {other_dates} file(s) in {day_path} "
                f"that are not for {date}"
            )

        return {store_id: url for store_id, (_, url) in latest.items()}

    def keep_row(self, row: dict[str, str]) -> bool:
        # Testers, gift card carriers, displays. An empty or unreadable price
        # is kept, so parse_csv_row reports it.
        price = self.parse_price(row.get("MALOPRODAJNA CIJENA"), required=False)
        if price is not None and price < self.MIN_PRICE:
            self._skipped_low_price += 1
            return False

        return True

    def fix_product_data(self, data: dict) -> dict:
        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        store_urls = self.get_store_urls(date)
        if not store_urls:
            logger.info(f"No Mueller price list for {date}")
            return

        for store_id, url in sorted(store_urls.items()):
            try:
                content = self.fetch_text(url, encodings=["utf-8"])
                # Names and brands contain NUL bytes (3,763 rows in one store
                # on 2026-11-26), and PostgreSQL rejects NUL in text.
                products = self.parse_csv(content.replace("\x00", ""), delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(
                    f"Error processing Mueller store {store_id}: {e}", exc_info=True
                )
                continue

            store = self.get_mapped_store(store_id, f"Mueller {store_id}")
            store.items = products
            yield store

        logger.info(
            f"Mueller: skipped {self._skipped_low_price} rows priced below "
            f"{self.MIN_PRICE} € (testers, gift card carriers, displays)"
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = MuellerCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
