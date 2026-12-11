import datetime
import logging
import re
from urllib.parse import unquote

from bs4 import BeautifulSoup

from crawler.store.models import Store

from .base import BaseCrawler

logger = logging.getLogger(__name__)

# (file name pattern, date format). The groups are the store name part, the
# store ID and the date.
CSV_PATTERNS = [
    # Minimarket_A.Cesarca_13a_SISAK_470_21118_10122026_10_27_42.csv
    (
        re.compile(r"^([A-Za-z]+_.+)_(\d+)_\d+_(\d{8})_\d{2}_\d{2}_\d{2}\.csv$"),
        "%d%m%Y",
    ),
    # Since 2026-12-11, with the company OIB:
    # 62423481209_Minimarket_A.Cesarca_13a_SISAK_470_cjenik_robe_21317_20261211_1020.csv
    (
        re.compile(r"^\d{11}_([A-Za-z]+_.+)_(\d+)_cjenik_robe_\d+_(\d{8})_\d{4}\.csv$"),
        "%Y%m%d",
    ),
]


class GavranovicCrawler(BaseCrawler):
    """
    Crawler for Gavranović store prices.

    Gavranović publishes daily CSV pricelists on an nginx directory listing at
    gavranoviccjenik.com.hr. Each CSV file contains products for a single store
    on a single date. The filename encodes the store name, ID, and date.
    """

    CHAIN = "gavranovic"
    BASE_URL = "https://gavranovic.hr"
    INDEX_URL = "https://gavranoviccjenik.com.hr/"

    ANCHOR_PRICE_DATE = datetime.date(2026, 9, 10)

    # Since 2026-12-11 the anchor column is "Bazna cijena" (NN 132/2026). Its
    # values equal the "Sidrena cijena na 10.09.2026" ones of the day before,
    # but the header states no date, so these rows get no date.
    BASE_PRICE_COLUMN = "Bazna cijena"

    PRICE_MAP = {
        "price": ("Maloprodajna cijena", True),
        "unit_price": ("Cijena za jedinicu mjere", True),
        "special_price": ("MPC za vrijeme posebnog oblika prodaje", False),
        "best_price_30": ("Najniža cijena u poslj.30 dana", False),
        # Renamed on 2026-09-25 when the chain moved to the NN 101/2026 format.
        # The values did not change with the header, so the column name says
        # nothing reliable about which reference date a given row refers to.
        "anchor_price": (
            ["Sidrena cijena na 2.5.2025", "Sidrena cijena na 10.09.2026"],
            False,
        ),
        "base_price": (BASE_PRICE_COLUMN, False),
    }

    FIELD_MAP = {
        "product": ("Naziv proizvoda", True),
        "product_id": ("Šifra proizvoda", True),
        "brand": ("Marka proizvoda", False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("Barkod", True),
        "category": ("Kategorija proizvoda", False),
        "special_sale_type": ("Naziv posebnog oblika prodaje", False),
    }

    BOOL_MAP = {
        "available": ("Dostupnost", False),
    }

    REQUIRED_COLUMNS = [
        "Maloprodajna cijena",
        "Cijena za jedinicu mjere",
        [
            "Sidrena cijena na 2.5.2025",
            "Sidrena cijena na 10.09.2026",
            BASE_PRICE_COLUMN,
        ],
        "Naziv proizvoda",
        "Šifra proizvoda",
        "Marka proizvoda",
        "Jedinica mjere",
        "Barkod",
    ]

    # On 2026-09-25 the chain dropped the special price and 30-day low columns
    # and added the sale name and availability ones. Files from either side of
    # the switch must keep parsing, since the index keeps several days of files.
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Kategorija proizvoda",
        "MPC za vrijeme posebnog oblika prodaje",
        "Najniža cijena u poslj.30 dana",
        "Naziv posebnog oblika prodaje",
        "Dostupnost",
    ]

    def get_csv_urls(
        self, html: str, date: datetime.date
    ) -> list[tuple[str, str, str]]:
        """
        Parse the index page HTML and find CSV URLs for the given date.

        Args:
            html: HTML content of the index page.
            date: The target date to filter files by.

        Returns:
            List of (url, store_name_part, store_id) tuples for matching files.
        """
        soup = BeautifulSoup(html, "html.parser")
        results = []

        for anchor in soup.select("a[href$='.csv']"):
            href = anchor.get("href")
            if not isinstance(href, str):
                continue

            parsed = self.parse_file_name(href)
            if not parsed:
                continue

            name_part, store_id, file_date = parsed
            if file_date == date:
                url = f"{self.INDEX_URL}{href}"
                # Some addresses carry a percent-encoded comma (%2C)
                results.append((url, unquote(name_part), store_id))

        return results

    @staticmethod
    def parse_file_name(name: str) -> tuple[str, str, datetime.date] | None:
        """
        Read a price list file name.

        Returns:
            (store name part, store ID, date), or None for another file name
        """
        for pattern, date_format in CSV_PATTERNS:
            m = pattern.match(name)
            if not m:
                continue
            name_part, store_id, day = m.groups()
            try:
                file_date = datetime.datetime.strptime(day, date_format).date()
            except ValueError:
                return None
            return name_part, store_id, file_date
        return None

    def parse_store_info(self, name_part: str, store_id: str) -> Store:
        """
        Extract store information from the filename name part.

        The name part has the format: {Type}_{Address}_{CITY}
        where underscores replace spaces in the address.

        Args:
            name_part: The store name portion of the filename
                (e.g. "Supermarket_Brace_Gojaka_4_KARLOVAC").
            store_id: The numeric store identifier.

        Returns:
            A Store object with parsed location info and no items.
        """
        # Drop empty tokens from doubled underscores ("Kraljevec__na_Sutli")
        parts = [p for p in name_part.split("_") if p]
        # Store type is the first token (e.g. "Supermarket", "Minimarket")
        store_type = parts[0]

        # City tokens are the trailing all-uppercase tokens (e.g. KARLOVAC,
        # or SV_KRIZ_ZACRETJE for multi-word cities). Address is in between.
        # A single uppercase letter is a house number suffix, not part of the
        # city ("Stubicka_349_A_DONJA_BISTRA"), and a lone "-" joins two city
        # tokens ("SESVETE_-_KRALJEVEC").
        city_start = len(parts)
        for i in range(len(parts) - 1, 0, -1):
            token = parts[i]
            if (token.isupper() and len(token) > 1) or token == "-":
                city_start = i
            else:
                break
        while city_start < len(parts) and parts[city_start] == "-":
            city_start += 1

        city = " ".join(parts[city_start:]).title()
        address = " ".join(parts[1:city_start])

        return Store(
            chain=self.CHAIN,
            store_type=store_type.lower(),
            store_id=store_id,
            name=f"Gavranović {address}, {city}",
            street_address=address,
            city=city,
            zipcode="",
            items=[],
        )

    def get_all_products(self, date: datetime.date) -> list[Store]:
        """
        Fetch and parse all product and price data for the given date.

        Downloads the index page, finds CSV files matching the date,
        then downloads and parses each one into Store objects with products.

        Args:
            date: The date to fetch pricelists for.

        Returns:
            List of Store objects, one per store location, each containing
            the parsed product list.
        """
        html = self.fetch_text(self.INDEX_URL)
        csv_urls = self.get_csv_urls(html, date)

        if not csv_urls:
            logger.info(f"No price lists found for {date}")
            return []

        stores = []
        for url, name_part, store_id in csv_urls:
            try:
                logger.info(f"Fetching CSV from: {url}")
                csv_content = self.fetch_text(url, encodings=["windows-1250"])

                if not csv_content:
                    logger.warning(f"No content found at {url}")
                    continue

                products = self.parse_csv(csv_content, delimiter=";")

                if not products:
                    logger.warning(f"No products parsed from {url}")
                    continue

                store = self.parse_store_info(name_part, store_id)
                store.items = products
                stores.append(store)

            except Exception as e:
                logger.error(f"Error processing {url}: {e}", exc_info=True)
                continue

        return stores

    def fix_product_data(self, data: dict) -> dict:
        """
        Read "Bazna cijena" as the anchor price, without a date, and mirror
        the promotional price for the NN 101/2026 format.
        """
        base_price = data.pop("base_price", None)
        data = super().fix_product_data(data)

        # A base price of 0 means none is published, as for the other prices
        if data.get("anchor_price") is None and base_price:
            data["anchor_price"] = base_price
            data["anchor_price_date"] = None

        # Since 2026-09-25 the chain publishes one price column plus the name of
        # the special form of sale, having dropped the separate special price
        # column. When a sale name is present the published price is the
        # promotional one, so mirror it into special_price to keep the "on sale"
        # signal. The regular pre-promo price is no longer published.
        if data.get("special_sale_type") and data.get("special_price") is None:
            data["special_price"] = data.get("price")

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = GavranovicCrawler()
    stores = crawler.crawl(datetime.date.today())
    print(f"Found {len(stores)} stores")
    for store in stores:
        print(f"  {store.name} ({store.store_id}): {len(store.items)} products")
    if stores and stores[0].items:
        print(f"  Sample product: {stores[0].items[0]}")
