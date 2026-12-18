import datetime
import json
import logging
import re
from collections import Counter
from typing import Generator
from urllib.parse import quote

from common.barcodes import is_restricted
from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

PRICE_COLUMN = "Maloprodajna cijena"

DATE_FORMAT = re.compile(r"^\d{4}-\d{2}-\d{2}$")
STORE_CODE = re.compile(r"^[0-9]+$")


class BakmazCrawler(BaseCrawler):
    """
    Crawler for Bakmaz (grocery stores in Zadar county, NTL group).

    The price-list page loads its file list from a JSON API: one entry per
    store and day for the last 31 days, with the store code and the file
    name. One file per store and day, exported at about 06:00-08:00 local
    time, also on Sunday. Store details come from enrichment/stores.csv.

    The export is NTL's (file names, columns, Windows-1250, semicolons), with
    its own item master. One price column and a sale name: on sale rows the
    price is the sale price. Each file lists almost the whole item master with
    an availability flag; most rows are unavailable.
    """

    CHAIN = "bakmaz"
    LIST_URL = "https://www.bakmaz.hr/api/cjenici.php"
    FILE_URL = "https://www.bakmaz.hr/cjenik/"

    # 107 requests per crawl: the list and 106 files of 2-3 MB
    REQUEST_DELAY = 0.25

    # End of the file name, with the store code and the date:
    # 27391110825_Minimarket_Put Biliga 7_ZADAR_2101_cjenik_robe_16701_20261218_0602.csv
    FILE_TAIL = re.compile(r"_(\d+)_cjenik_robe_\d+_(\d{8})_\d{4}\.csv$", re.IGNORECASE)

    PRICE_MAP = {
        "price": (PRICE_COLUMN, True),
        "unit_price": ("Cijena za jedinicu mjere", False),
        "anchor_price": ("Bazna cijena", False),
    }

    FIELD_MAP = {
        "product": ("Naziv proizvoda", True),
        "product_id": ("Šifra proizvoda", True),
        # The supplier, not the brand (as NTL)
        "brand": ("Marka proizvoda", False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("Barkod", False),
        "category": ("Kategorija proizvoda", False),
        "special_sale_type": ("Naziv posebnog oblika prodaje", False),
    }

    BOOL_MAP = {
        "available": ("Dostupnost", False),
    }

    REQUIRED_COLUMNS = [
        "Naziv proizvoda",
        "Šifra proizvoda",
        "Marka proizvoda",
        "Jedinica mjere",
        PRICE_COLUMN,
        "Cijena za jedinicu mjere",
        "Barkod",
        "Bazna cijena",
    ]

    # Not in rulebook 1584 (sale name, category, availability), or not needed
    # for a price (net quantity); as NTL
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Naziv posebnog oblika prodaje",
        "Kategorija proizvoda",
        "Dostupnost",
    ]

    # The "Bazna cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_price = 0

    def check_entry(self, entry: dict, file_day: str) -> str | None:
        """
        Check a file list entry for the date.

        The server fills the entry from the file name (and gets the store type
        wrong), so the store code and date are compared with the name's when
        the name has the known format. A name in another format is taken on
        the entry's fields, so a renamed file does not stop the crawler.

        Args:
            entry: The entry, listed for the date
            file_day: The date as in the file name (YYYYMMDD)

        Returns:
            Why the entry is not usable, or None if it is
        """
        code = entry.get("store_code")
        name = entry.get("file_name")
        if not (isinstance(code, str) and STORE_CODE.match(code)):
            return "store code is not a number"
        if not (isinstance(name, str) and name.lower().endswith(".csv")):
            return "file name is not a CSV file"

        m = self.FILE_TAIL.search(name)
        if m and (m[1] != code or m[2] != file_day):
            return "file name has another store code or date"
        return None

    def get_files(self, date: datetime.date) -> dict[str, str]:
        """
        Find each store's price list for the date.

        Args:
            date: The date of the price lists

        Returns:
            The file URL by store code; empty if the list has no files for the
            date

        Raises:
            ValueError: The file list is not a list of dated entries, or it has
                entries for the date and none is usable.
        """
        entries = json.loads(self.fetch_text(self.LIST_URL))
        if not isinstance(entries, list):
            raise ValueError("Unexpected Bakmaz file list: not a list")

        day = date.isoformat()
        listed = []
        undated = 0
        for entry in entries:
            entry_day = entry.get("published_for") if isinstance(entry, dict) else None
            if not (isinstance(entry_day, str) and DATE_FORMAT.match(entry_day)):
                undated += 1
            elif entry_day == day:
                listed.append(entry)

        # The list always has other dates, so a changed date format would
        # otherwise look like a day without data
        if entries and undated == len(entries):
            raise ValueError(
                f"None of the {len(entries)} Bakmaz file list entries has a date, "
                f"such as {entries[0]!r}"
            )
        if undated:
            logger.warning(f"Bakmaz: {undated} file list entries without a date")

        # Store code -> (export time, URL)
        files: dict[str, tuple[str, str]] = {}
        repeated: set[str] = set()
        skipped: Counter[str] = Counter()
        file_day = f"{date:%Y%m%d}"
        for entry in listed:
            reason = self.check_entry(entry, file_day)
            if reason:
                skipped[reason] += 1
                continue

            code = entry["store_code"]
            # ISO timestamps in UTC; a missing one counts as the earliest
            published = entry.get("published_at")
            if not isinstance(published, str):
                published = ""
            known = files.get(code)
            if known:
                repeated.add(code)
                if known[0] > published:
                    continue
            url = self.FILE_URL + quote(entry["file_name"], safe="")
            files[code] = (published, url)

        if listed and not files:
            raise ValueError(
                f"None of the {len(listed)} Bakmaz files listed for {date} is "
                f"usable, such as {listed[0]!r}"
            )
        for reason, count in skipped.items():
            logger.warning(f"Bakmaz: {count} files for {date} skipped: {reason}")
        if repeated:
            logger.warning(
                f"Bakmaz: more than one file for {date} in {len(repeated)} "
                "store(s), using the latest"
            )
        return {code: url for code, (_, url) in files.items()}

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        self._skipped_price = 0
        files = self.get_files(date)
        if not files:
            logger.info(f"No Bakmaz price list for {date}")
            return

        empty = []
        no_availability = []
        availability: Counter[bool | None] = Counter()
        for code, url in sorted(files.items()):
            try:
                # Windows-1250 now; UTF-8 if they move to it, as rulebook 1584
                # requires
                content = self.fetch_text(url, encodings=["utf-8-sig", "windows-1250"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Bakmaz {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            # The service counts a row without availability as available, and
            # most Bakmaz rows are unavailable. A missing column and unknown
            # values log warnings already; empty values log nothing.
            flags = Counter(product.available for product in products)
            availability.update(flags)
            if flags[None] == len(products):
                no_availability.append(code)

            store = self.get_mapped_store(code, f"Bakmaz {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Bakmaz: empty price list for {date} in {len(empty)} store(s): "
                f"{', '.join(empty)}"
            )
        if no_availability:
            logger.warning(
                f"Bakmaz: no availability for {date} in {len(no_availability)} "
                f"store(s), rows count as available: {', '.join(no_availability)}"
            )
        logger.info(
            f"Bakmaz: {availability[True]:,} available, {availability[False]:,} "
            f"unavailable, {availability[None]:,} without availability"
        )
        logger.info(f"Bakmaz: skipped {self._skipped_price:,} rows with price <= 0")

    def keep_row(self, row: dict[str, str]) -> bool:
        # Sticker packs and reduced items at 0, with no other price. An empty
        # or unreadable price is kept, so parse_csv_row reports it.
        price = self.parse_price(row.get(PRICE_COLUMN), required=False)
        if price is not None and price <= 0:
            self._skipped_price += 1
            return False
        return True

    def fix_product_data(self, data: dict) -> dict:
        # Not a global EAN: PLU codes (3, 8156) and in-store codes
        # (2000011000028). Cleared, so the base class writes bakmaz:<code>.
        barcode = data["barcode"]
        if not (barcode.isdigit() and len(barcode) >= 8) or is_restricted(barcode):
            data["barcode"] = ""

        data = super().fix_product_data(data)

        # One price column plus a sale name ("Akcija"): on sale rows the
        # published price is the sale price, and the regular price is not
        # published.
        if data["special_sale_type"]:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = BakmazCrawler()
    count = 0
    for store in crawler.iter_stores(datetime.date.today()):
        if not count:
            print(store)
            print(store.items[0])
        count += 1
    print(f"{count} stores")
