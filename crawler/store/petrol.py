import datetime
import logging
import re
from typing import Generator, NamedTuple

from bs4 import BeautifulSoup

from crawler.store.models import Product, Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

TYPE_COLUMN = "TIP"
PRICE_COLUMN = "MALOPRODAJNA CIJENA"
UNIT_PRICE_COLUMN = "MALOPRODAJNA CIJENA NA JEDINICO MJERE"
AVAILABILITY_COLUMN = "DOSTUPNOST"


class PetrolFile(NamedTuple):
    """A station's current price list, as the price-list page shows it."""

    name: str  # station name, "PM PUŠĆINE"
    day: str  # YYYY-MM-DD, from the file name
    url: str


class PetrolCrawler(BaseCrawler):
    """
    Crawler for Petrol (fuel station shops, with fuel prices).

    The price-list page lists every station with its current file. Petrol
    exports all stations at about 02:00-03:30 local time, every day. Earlier
    files come from a GraphQL archive request per station, which also gives
    the date each list is valid from. Store details come from
    enrichment/stores.csv.

    The CSVs are UTF-8 with a BOM, semicolon-separated: one price column, a
    named sale ("Akcijska prodaja"), an anchor price with its date per row,
    and availability ("Na zalihi" or empty).
    """

    CHAIN = "petrol"
    INDEX_URL = "https://www.petrol.hr/maloprodajni-cjenici"
    ARCHIVE_URL = "https://www.petrol.hr/restservices/graphql/fresh/sales-locations-retail-prices/archived"

    # Per host: 1 page + 202 files today, plus 202 archive POSTs for a past
    # date. petrol.hr stopped answering after an unpaced past-date crawl.
    REQUEST_DELAY = 0.5

    # PM_PUŠĆINE_3612_2026-11-26T03-06-50.csv: station code, date, export time
    FILE_PATTERN = re.compile(r"_(\d+)_(\d{4}-\d{2}-\d{2})T(\d{2}-\d{2}-\d{2})\.csv$")

    # The page's own archive query, copied with its whitespace
    ARCHIVE_QUERY = """query GetSalesLocationsRetailPricesById(
                  $filter: SalesLocationFilterType!
                  $filterValue: SalesLocationFilterValue!
                ) {
                  salesLocations(filterType: $filter, filterValue: $filterValue) {
                    items {
                      originId
                      name
                      archivedPriceLists {
                        name
                        externalUrl
                        type
                        validFrom
                      }
                    }
                  }
                }"""

    PRICE_MAP = {
        "price": (PRICE_COLUMN, True),
        "unit_price": (UNIT_PRICE_COLUMN, False),
        "anchor_price": ("SIDRENA CIJENA", False),
    }

    FIELD_MAP = {
        "product": ("NAZIV", True),
        "product_id": ("ŠIFRA", True),
        "brand": ("MARKA", False),
        "quantity": ("", False),  # not published, part of the name
        "unit": ("JEDINICA MJERE", False),
        "barcode": ("BARKOD", False),
        "category": ("", False),
        "special_sale_type": ("POSEBAN OBLIK PRODAJE", False),
        "anchor_price_date": ("DATUM SIDRENE CIJENE", False),
    }

    BOOL_MAP = {
        "available": (AVAILABILITY_COLUMN, False),
    }

    # "Na zalihi" = in stock
    TRUE_VALUES = BaseCrawler.TRUE_VALUES | {"na zalihi"}

    # Without the sale column, sale prices would pass as regular prices
    REQUIRED_COLUMNS = [
        "NAZIV",
        "ŠIFRA",
        "MARKA",
        "JEDINICA MJERE",
        PRICE_COLUMN,
        "POSEBAN OBLIK PRODAJE",
        "SIDRENA CIJENA",
        "BARKOD",
    ]

    # Not required by rulebook 1584 (TIP, DOSTUPNOST), or only where they apply
    OPTIONAL_COLUMNS = [
        TYPE_COLUMN,
        UNIT_PRICE_COLUMN,
        "DATUM SIDRENE CIJENE",
        AVAILABILITY_COLUMN,
    ]

    # "SIDRENA CIJENA" states no date; each row has one in DATUM SIDRENE CIJENE
    ANCHOR_PRICE_DATE = None

    def __init__(self):
        super().__init__()
        self._skipped_services = 0
        self._skipped_price = 0
        self._skipped_duplicates = 0

    def get_current_files(self) -> dict[str, PetrolFile]:
        """
        Read each station's current price list from the price-list page.

        Returns:
            The file by station code
        """
        soup = BeautifulSoup(self.fetch_text(self.INDEX_URL), "html.parser")
        files: dict[str, PetrolFile] = {}
        for item in soup.select("li[data-location-item]"):
            button = item.select_one("button[data-archive-toggle]")
            link = item.select_one("a.list-documents__link[href]")
            title = item.select_one("span.list-documents__title")
            if not (button and link and title):
                logger.warning(
                    f"Unexpected Petrol page entry: {item.get_text(' ', strip=True)}"
                )
                continue

            code = str(button.get("data-origin-id", ""))
            m = self.FILE_PATTERN.search(title.get_text(strip=True))
            if not m or m.group(1) != code:
                logger.warning(
                    f"Unexpected Petrol file {title.get_text(strip=True)!r} for {code}"
                )
                continue

            name = str(item.get("data-location-search", "")).rsplit(" | ", 1)[0]
            files[code] = PetrolFile(name, m.group(2), str(link["href"]))

        if not files:
            raise ValueError("No price lists on the Petrol page")
        return files

    def get_archived_url(self, code: str, date: datetime.date) -> str | None:
        """
        Find a station's archived price list for the date.

        A list's date is its validFrom: on 2026-11-23 Petrol published the
        lists for 11-21 and 11-22, with 11-23 in their file names. An entry
        without validFrom uses the date in its name.

        Args:
            code: Station code
            date: The date of the price list

        Returns:
            The file URL, or None if the archive has no list for the date
        """
        data = self.post_json(
            self.ARCHIVE_URL,
            {
                "query": self.ARCHIVE_QUERY,
                "variables": {"filter": "ORIGIN_ID", "filterValue": {"originId": code}},
            },
        )
        # GraphQL errors come with HTTP 200
        if data.get("errors"):
            raise ValueError(f"Petrol archive error for {code}: {data['errors']}")

        items = data["data"]["salesLocations"]["items"]
        if not items:
            return None

        day = date.isoformat()
        found: tuple[str, str] | None = None  # export time, URL
        for entry in items[0]["archivedPriceLists"] or []:
            m = self.FILE_PATTERN.search(entry["name"])
            if not m:
                continue
            valid_from = (entry.get("validFrom") or "")[:10] or m.group(2)
            if valid_from != day:
                continue
            if found:
                logger.info(f"Petrol {code} has more than one file for {date}")
                if found[0] > m.group(3):
                    continue
            found = (m.group(3), entry["externalUrl"])

        return found[1] if found else None

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        files = self.get_current_files()
        day = date.isoformat()
        if all(file.day < day for file in files.values()):
            logger.info(f"No Petrol price list for {date}")
            return

        missing = []
        empty = []
        for code, file in sorted(files.items()):
            try:
                if file.day == day:
                    url = file.url
                elif file.day > day:
                    url = self.get_archived_url(code, date)
                else:
                    url = None
                if url is None:
                    missing.append(code)
                    continue

                content = self.fetch_text(url, encodings=["utf-8-sig"])
                products = self.dedupe(self.parse_csv(content, delimiter=";"))
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Petrol {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            name = file.name.removeprefix("PM ").title()
            store = self.get_mapped_store(code, f"Petrol {name}")
            store.items = products
            yield store

        if missing:
            logger.info(
                f"Petrol: no price list for {date} in {len(missing)} station(s): "
                f"{', '.join(missing)}"
            )
        if empty:
            logger.info(
                f"Petrol: empty price list for {date} in {len(empty)} station(s): "
                f"{', '.join(empty)}"
            )
        logger.info(
            f"Petrol: skipped {self._skipped_services:,} service rows, "
            f"{self._skipped_price:,} rows with price <= 0 and "
            f"{self._skipped_duplicates:,} duplicate rows"
        )

    def keep_row(self, row: dict[str, str]) -> bool:
        # Services: lottery, vouchers, top-ups, fees, refunds
        if row.get(TYPE_COLUMN) == "Usluga":
            self._skipped_services += 1
            return False

        # Parcel-service steps, display stands, booklets at 0,00
        price = self.parse_price(row.get(PRICE_COLUMN), required=False)
        if price is None or price <= 0:
            self._skipped_price += 1
            return False

        return True

    def parse_csv_row(self, row: dict) -> Product:
        # "20,82 EUR/KG": the unit price carries the currency and unit
        unit_price = row.get(UNIT_PRICE_COLUMN)
        if unit_price:
            row[UNIT_PRICE_COLUMN] = unit_price.split(" ", 1)[0]

        product = super().parse_csv_row(row)

        # The column is "Na zalihi" or empty, and empty means not in stock
        availability = row.get(AVAILABILITY_COLUMN)
        if availability is not None and not availability.strip():
            product.available = False
        return product

    def fix_product_data(self, data: dict) -> dict:
        # "BREZ" is Slovene for "none"
        if data.get("brand") == "BREZ":
            data["brand"] = ""
        data = super().fix_product_data(data)

        # One price column plus the sale name: on sale rows the published
        # price is the sale price.
        if data["special_sale_type"]:
            data["special_price"] = data["price"]

        return data

    def dedupe(self, products: list[Product]) -> list[Product]:
        """
        Keep one row per product code.

        The same code comes twice in some files, identical except that one
        row has "Akcijska prodaja"; that row is kept. Otherwise the first.
        """
        by_id: dict[str, Product] = {}
        for product in products:
            kept = by_id.get(product.product_id)
            if kept is None or (
                product.special_sale_type and not kept.special_sale_type
            ):
                by_id[product.product_id] = product
        self._skipped_duplicates += len(products) - len(by_id)
        return list(by_id.values())


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = PetrolCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
