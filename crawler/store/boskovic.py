import datetime
import json
import logging
import re
from typing import Generator, NamedTuple

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

PRICE_COLUMN = "MPC_Cijena"

# The header has " Status " with spaces; "Status" in case they fix it
STATUS_COLUMN = ["Status", " Status "]


class BoskovicFile(NamedTuple):
    """A store's price list, as its name in the file list describes it."""

    code: str
    time: str  # HHMM, local export time
    url: str


class BoskovicCrawler(BaseCrawler):
    """
    Crawler for Slavonija Bošković (grocery stores in eastern Slavonia).

    The price-list page loads its file list from a JSON API, one date at a
    time. One file per store and day, exported at about 04:00 local time,
    also on weekends; the API has the last 15 days. The file name has the
    store number and address, but no postcode, so the store details come
    from enrichment/stores.csv.

    The CSVs have their own layout, not the rulebook 1584 columns: UTF-8,
    semicolon-separated, one price column with a DA/NE sale flag and a sale
    name, an availability column, no net quantity.
    """

    CHAIN = "boskovic"
    LIST_URL = "https://slavonija-boskovic.hr/wp-json/slavonija/v1/cjenici"

    # The API caps per_page at 100
    PER_PAGE = 100

    # 147 requests per crawl
    REQUEST_DELAY = 0.25

    # Oib:70158661792PJ150 VUKOVAR_ULICA HRVATSKOG ZRAKOPLOVSTVA 8_VUKOVAR_150_cjenik_robe20261212_0412.CSV
    FILE_PATTERN = re.compile(
        r"^Oib:\d{11}PJ(\d+) .+_cjenik_robe(\d{8})_(\d{4})\.CSV$", re.IGNORECASE
    )

    PRICE_MAP = {
        "price": (PRICE_COLUMN, True),
        "unit_price": ("Cijena_za_Jm", False),
        "anchor_price": ("Sidrena_cijena", False),
    }

    FIELD_MAP = {
        "product": ("Naziv_proizvoda", True),
        "product_id": ("Šifra_proizvoda", True),
        "brand": ("Marka_proizvoda", False),
        # Not published; the net quantity is only in the name
        "quantity": ("", False),
        "unit": ("Jm", False),
        "barcode": ("Barkod_robe", False),
        "category": ("", False),
        # "posebno", not "posebnog", as published
        "special_sale_type": ("Naziv_posebno_oblika_prodaje", False),
    }

    BOOL_MAP = {
        "on_special": ("Posebni_oblik_prodaje", False),
        "available": (STATUS_COLUMN, False),
    }

    # Without the flag, sale prices would pass as regular prices
    REQUIRED_COLUMNS = [
        "Naziv_proizvoda",
        "Šifra_proizvoda",
        "Marka_proizvoda",
        "Jm",
        PRICE_COLUMN,
        "Posebni_oblik_prodaje",
        "Sidrena_cijena",
        "Barkod_robe",
    ]

    # Not in rulebook 1584 (sale name, availability), or only where it applies
    OPTIONAL_COLUMNS = ["Cijena_za_Jm", "Naziv_posebno_oblika_prodaje", STATUS_COLUMN]

    # The "Sidrena_cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_price = 0
        self._sale_unit_price = 0

    def get_files(self, date: datetime.date) -> dict[str, BoskovicFile]:
        """
        Find each store's price list for the date.

        Args:
            date: The date of the price lists

        Returns:
            The file by store number; empty if the API lists no files for
            the date

        Raises:
            ValueError: Files are listed, but none is a price list for the
                date (unknown name format, or files of other dates).
        """
        day = f"{date:%Y%m%d}"
        items = []
        total = 0
        page = 1
        pages = 1
        while page <= pages:
            url = f"{self.LIST_URL}?date={day}&page={page}&per_page={self.PER_PAGE}"
            data = json.loads(self.fetch_text(url))
            # A page after the last one returns the last page again, so the
            # loop stops at total_pages, not at an empty page
            pages = data["total_pages"]
            total = data["total"]
            items.extend(data["items"])
            page += 1

        # The list is not sorted by store, so a lost or repeated page would go
        # unnoticed
        listed = len({item["filename"] for item in items})
        if listed != total:
            logger.warning(
                f"Bošković: {listed} distinct files listed for {date}, "
                f"the API says {total}"
            )

        files: dict[str, BoskovicFile] = {}
        repeated: set[str] = set()
        bad = 0
        other_day = 0
        for item in items:
            m = self.FILE_PATTERN.match(item["filename"])
            if not m:
                bad += 1
                continue
            number, file_day, time = m.groups()
            if file_day != day:
                other_day += 1
                continue

            # PJ09 and PJ01 are "09" and "1" after the address: use the number
            code = str(int(number))
            known = files.get(code)
            if known:
                repeated.add(code)
                if known.time > time:
                    continue
            files[code] = BoskovicFile(code, time, item["url"])

        # A changed name format or date filter would otherwise look like a day
        # without data
        if items and not files:
            raise ValueError(
                f"None of the {len(items)} Bošković files listed for {date} is a "
                f"price list for that date, such as {items[0]['filename']!r}"
            )
        if bad:
            logger.warning(f"Bošković: {bad} file names with an unexpected format")
        if other_day:
            logger.warning(
                f"Bošković: {other_day} files for other dates listed for {date}"
            )
        if repeated:
            logger.info(
                f"Bošković: more than one file for {date} in {len(repeated)} "
                "store(s), using the latest"
            )
        return files

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        self._skipped_price = 0
        self._sale_unit_price = 0
        files = self.get_files(date)
        if not files:
            logger.info(f"No Bošković price list for {date}")
            return

        empty = []
        for code, file in sorted(files.items(), key=lambda item: int(item[0])):
            try:
                content = self.fetch_text(file.url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Bošković {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.get_mapped_store(code, f"Bošković {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Bošković: empty price list for {date} in {len(empty)} store(s): "
                f"{', '.join(empty)}"
            )
        logger.info(f"Bošković: skipped {self._skipped_price:,} rows with price <= 0")
        if self._sale_unit_price:
            logger.warning(
                f"Bošković: {self._sale_unit_price:,} sale rows have unit price = "
                "price; the export may be fixed, check the sale-row unit price "
                "in fix_product_data"
            )

    def keep_row(self, row: dict[str, str]) -> bool:
        # A few rows at 0,00. An empty or unreadable price is kept, so
        # parse_csv_row reports it.
        price = self.parse_price(row.get(PRICE_COLUMN), required=False)
        if price is not None and price <= 0:
            self._skipped_price += 1
            return False
        return True

    def fix_product_data(self, data: dict) -> dict:
        on_special = data.pop("on_special", None)
        if on_special:
            # On sale rows "Cijena_za_Jm" is not a price (LAYS ČIPS 130 g at
            # 1,99: 153,85), and never equals the price, not even for KG
            # items, where it must. Dropped, so the base class uses the price.
            # A sale row with unit price = price means Bošković has probably
            # fixed the export.
            if data["unit_price"] == data["price"]:
                self._sale_unit_price += 1
            data["unit_price"] = None

        # Not an EAN: produce codes (65, 50054) and codes with letters
        # (A602762). Cleared, so the base class writes boskovic:<code>, as
        # the importer does.
        barcode = data["barcode"]
        if not (barcode.isdigit() and len(barcode) >= 8):
            data["barcode"] = ""

        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = BoskovicCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
