import datetime
import json
import logging
import re
from pathlib import Path
from typing import Generator, NamedTuple

import httpx

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

# INA's goods files list almost the whole catalog for every station, and since
# 2026-12-02 they have no availability column. In the last files with one
# (2026-11-19 to 2026-12-01) only 8% of the rows were available. We keep the
# codes in ina-codes.csv, which were available in at least 10 stations then,
# plus all codes above CODE_THRESHOLD: codes are assigned in sequence, so these
# are products added later. Tested on 11-26..12-01 with a list from
# 11-19..11-25: 43% of the kept rows were available (precision) and 99.7% of
# the available rows were kept (recall).
AVAILABLE_CODES = frozenset(
    (Path(__file__).parent / "ina-codes.csv").read_text(encoding="utf-8").split()
)

# The largest code in the files of 2026-11-19 to 2026-12-01
CODE_THRESHOLD = 4239822

CODE_COLUMN = "Šifra proizvoda"


class InaFile(NamedTuple):
    """A station's goods price list, as its name in the listing describes it."""

    code: str
    time: str  # HHMM, local export time
    url: str


class InaCrawler(BaseCrawler):
    """
    Crawler for INA (fuel station shops).

    A JSON API lists the files of one day, 20 per page: per station a goods
    list (ROBA) and a services list (USLUGE), exported at about 06:30-07:00
    local time. It has the last 15 days and answers HTTP 400 for other dates.
    The file name carries the station code; the store details come from
    enrichment/stores.csv.

    The CSVs are in the rulebook 1584 format: UTF-8 with a BOM,
    semicolon-separated, one price column and a named sale (AKCIJA). Fuel
    prices are not in the files.
    """

    CHAIN = "ina"
    API_URL = "https://www.ina.hr/wp-json/ina/v1/price-lists"

    # ~430 requests per crawl; no bot protection seen at 0.15 s
    REQUEST_DELAY = 0.2

    # 27759560625_Benzinska_postaja_i_prodavaonica_Josipa_Blazekovica_2a_32276_Babina_Greda_S302_ROBA_17_20261203_0648.csv
    # "ROBA" is the goods list; the services list ("USLUGE") does not match.
    FILE_PATTERN = re.compile(r"_(S\d{3})_ROBA_\d+_(\d{8})_(\d{4})\.csv$")

    # Fuel Corner restaurants and mobile food trucks, not fuel stations. Only
    # the old file names (to 2026-12-01) marked them; the current names don't,
    # so the list is fixed. S470: FC restaurant at the Zagreb-Dubrava station.
    SKIPPED_STATIONS = frozenset(
        {"S462", "S463", "S469", "S470", "S476", "S477", "S478", "S484"}
    )

    PRICE_MAP = {
        "price": ("Maloprodajna cijena", True),
        "unit_price": ("Cijena za jed. mjere", False),
        "anchor_price": ("Bazna cijena", False),
    }

    FIELD_MAP = {
        "product": ("Naziv proizvoda", True),
        "product_id": (CODE_COLUMN, True),
        "brand": ("Marka", False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("EAN Barkod", False),
        "category": ("", False),
        "special_sale_type": ("Poseban oblik prodaje", False),
    }

    # Without the sale column, sale prices would pass as regular prices
    REQUIRED_COLUMNS = [
        "Naziv proizvoda",
        CODE_COLUMN,
        "Marka",
        "Jedinica mjere",
        "Maloprodajna cijena",
        "Poseban oblik prodaje",
        "EAN Barkod",
        "Bazna cijena",
    ]

    # Rulebook 1584: net quantity and unit price only where they apply
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Cijena za jed. mjere",
    ]

    # The "Bazna cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._kept_rows = 0
        self._skipped_rows = 0

    def get_files(self, date: datetime.date) -> dict[str, InaFile]:
        """
        Find each station's goods price list for the date.

        Args:
            date: The date of the price lists

        Returns:
            The file by station code; empty if the API has no files for the
            date, or none of them is a goods price list
        """
        day = f"{date:%Y%m%d}"
        files: dict[str, InaFile] = {}
        listed = 0
        page = 1
        pages = 1
        while page <= pages:
            url = f"{self.API_URL}?date={day}&page={page}"
            try:
                data = json.loads(self.fetch_text(url))
            except httpx.HTTPStatusError as e:
                # The API answers 400 for dates outside its 15-day window
                if page == 1 and e.response.status_code == 400:
                    return {}
                raise

            pages = data["pages"]
            listed += len(data["files"])
            for entry in data["files"]:
                m = self.FILE_PATTERN.search(entry["name"])
                if not m:
                    continue
                code, file_day, time = m.groups()
                if file_day != day:
                    logger.warning(
                        f"INA file for {file_day} listed for {day}: {entry['name']}"
                    )
                    continue
                known = files.get(code)
                if known:
                    logger.info(f"INA {code} has more than one file for {date}")
                    if known.time > time:
                        continue
                files[code] = InaFile(code, time, entry["url"])
            page += 1

        if listed and not files:
            logger.warning(
                f"INA: {listed} files listed for {date}, none is a goods price list"
            )
        return files

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        files = self.get_files(date)
        if not files:
            logger.info(f"No INA price list for {date}")
            return

        empty = []
        for code, file in sorted(files.items()):
            if code in self.SKIPPED_STATIONS:
                continue
            try:
                content = self.fetch_text(file.url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing INA {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.get_mapped_store(code, f"INA {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"INA: empty goods list for {date} in {len(empty)} station(s): "
                f"{', '.join(empty)}"
            )
        logger.info(
            f"INA: kept {self._kept_rows:,} of {self._kept_rows + self._skipped_rows:,} "
            f"goods rows (code list or code above {CODE_THRESHOLD})"
        )

    def keep_row(self, row: dict[str, str]) -> bool:
        # A short row has None for the missing fields
        code = row.get(CODE_COLUMN) or ""
        # Set lookup first: almost all kept rows match it. isdigit: keep_row
        # runs outside parse_csv's per-row error handling.
        if code in AVAILABLE_CODES or (code.isdigit() and int(code) > CODE_THRESHOLD):
            self._kept_rows += 1
            return True
        self._skipped_rows += 1
        return False

    def fix_product_data(self, data: dict) -> dict:
        data = super().fix_product_data(data)

        # One price column plus the sale name (AKCIJA): on sale rows the
        # published price is the sale price.
        if data["special_sale_type"]:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = InaCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
