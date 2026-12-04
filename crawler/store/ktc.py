import datetime
import logging
import re
from typing import List
from urllib.parse import urlparse, unquote

from bs4 import BeautifulSoup
from crawler.store.models import Product, Store

from .base import BaseCrawler

logger = logging.getLogger(__name__)


class KtcCrawler(BaseCrawler):
    """Crawler for KTC store prices."""

    CHAIN = "ktc"
    BASE_URL = "https://www.ktc.hr"
    INDEX_URL = f"{BASE_URL}/cjenici"

    # Since 2026-12-02 the files have the columns of rulebook NN 132/2026-1584:
    # "Šifra robe", "Marka robe" and "Bazna cijena" replace the code, brand and
    # anchor price columns of the same values, "EAN Barkod" repeats "Barkod",
    # and the category, special price and 30-day low columns are gone. Each
    # pair below is (column until 2026-12-01, column since 2026-12-02).
    PRODUCT_ID_COLUMNS = ("Šifra proizvoda", "Šifra robe")
    BRAND_COLUMNS = ("Marka proizvoda", "Marka robe")
    ANCHOR_PRICE_COLUMNS = (
        "Dodatna cijena na referentni datum sidrenja",
        "Bazna cijena",
    )

    PRICE_COLUMN = "Maloprodajna cijena"

    # Rulebook 1584 puts the DA/NE flag of the special form of sale next to
    # the MPC. Since 2026-12-02 KTC writes it into the MPC cell as text, such
    # as "10.99 Posebni oblik prodaje". parse_csv_row compares it in lower case.
    SALE_MARKER = "posebni oblik prodaje"

    # CSV fields mapping
    PRICE_MAP = {
        # field: (column, is_required)
        "price": (PRICE_COLUMN, True),
        "unit_price": ("Cijena za jedinicu mjere", True),
        "special_price": ("MPC za vrijeme posebnog oblika prodaje", False),
        "best_price_30": ("Najniža cijena u posljednjih 30 dana", False),
        # Added 2026-11-17. The header gives no date, and the values mix the
        # 2.5.2025 and 10.9.2026 reference dates, so ANCHOR_PRICE_DATE stays None.
        "anchor_price": (ANCHOR_PRICE_COLUMNS, False),
    }

    # Mapping for other fields
    FIELD_MAP = {
        "product": ("Naziv proizvoda", True),
        "product_id": (PRODUCT_ID_COLUMNS, True),
        "brand": (BRAND_COLUMNS, False),
        "quantity": ("Neto količina", False),
        "unit": ("Jedinica mjere", False),
        "barcode": ("Barkod", False),
        "category": ("Kategorija", False),
    }

    REQUIRED_COLUMNS = [
        PRICE_COLUMN,
        "Cijena za jedinicu mjere",
        "Naziv proizvoda",
        PRODUCT_ID_COLUMNS,
        BRAND_COLUMNS,
        "Jedinica mjere",
        "Barkod",
    ]

    # The first four aren't required by NN 101/2026, so the chain may drop
    # them; the 2026-12-02 files have only the first. The anchor price was
    # added on 2026-11-17; older files don't have it.
    OPTIONAL_COLUMNS = [
        "Neto količina",
        "Kategorija",
        "MPC za vrijeme posebnog oblika prodaje",
        "Najniža cijena u posljednjih 30 dana",
        ANCHOR_PRICE_COLUMNS,
    ]

    # Store type is the first part of the CSV file name.
    STORE_TYPES = {"trgovina"}

    # Since 2026-11-17 KTC also publishes price lists for points of sale that
    # are not grocery shops. The source writes "č" as "^", so the beauty salon
    # is "kozmeti^ki salon"; matched by prefix in case that gets fixed.
    SKIPPED_STORE_TYPES = (
        "poljoljekarna",
        "benzinska",
        "autopraona",
        "kozmeti",
        "frizerski salon",
    )

    # Points of sale skipped by their name on the index, before their page is
    # fetched: restaurants, which are listed but have no price lists, the
    # travel agency and the car washes. The file names of the agency and of
    # one car wash contain "/", which hides the store type
    # ("PUTNICKA AGENCIJA PJ-37/-NIKOLE TESLE 18 ...").
    SKIPPED_POINTS_OF_SALE = ("RESTORAN ", "PUTNICKA AGENCIJA", "AUTOPRAONICA")

    # Since 2026-11-27 a store lists goods ("roba") and services ("usluge")
    # files, some exported twice a day. The earlier export can be header-only.
    # The time is HHMMSS until 2026-12-03 and HHMM since 2026-12-04.
    FILE_DATE_PATTERN = re.compile(r"-(?P<date>\d{8})-(?P<time>\d{4}(?:\d{2})?)\.csv$")

    CITIES = [
        "KRIZEVCI",
        "VARAZDIN",
        "BJELOVAR",
        "CAKOVEC",
        "DARUVAR",
        "DUGO SELO",
        "DURDEVAC",
        "GRUBISNO POLJE",
        "IVANEC",
        "JALZABET",
        "KARLOVAC",
        "KOPRIVNICA",
        "KRAPINA",
        "KUTINA",
        "MURSKO SREDISCE",
        "PAKRAC",
        "PETRINJA",
        "PITOMACA",
        "POZEGA",
        "PRELOG",
        "SISAK II",
        "SISAK",
        "SLATINA",
        "VELIKA GORICA",
        "VIROVITICA",
        "VRBOVEC",
        "ZABOK",
        "CAZMA",
    ]

    def parse_index(self) -> list[str]:
        """
        Parse the KTC index page to extract store pages.

        Returns:
            List of store page URLs
        """
        content = self.fetch_text(self.INDEX_URL)
        soup = BeautifulSoup(content, "html.parser")

        store_urls = []
        store_links = soup.select('a[href^="cjenici?poslovnica="]')

        for link in store_links:
            href = link.get("href")
            if not href:
                continue
            name = unquote(str(href).split("poslovnica=", 1)[1]).upper()
            if name.startswith(self.SKIPPED_POINTS_OF_SALE):
                logger.debug(f"Skipping point of sale {name}")
                continue
            store_urls.append(f"{self.BASE_URL}/{href}")

        return list(set(store_urls))

    def get_store_csv_url(self, store_url: str, date: datetime.date) -> str:
        """
        Fetch the store page and extract the CSV URL for the specified date.

        Args:
            store_url: URL to the store's price list page
            date: The date to search for in the CSV filename

        Returns:
            CSV URL for the specified store and date, or None if not found
        """
        content = self.fetch_text(store_url)
        soup = BeautifulSoup(content, "html.parser")

        date_str = date.strftime("%Y%m%d")
        candidates = []
        for link in soup.select('a[href$=".csv"]'):
            href = str(link.get("href"))
            m = self.FILE_DATE_PATTERN.search(href)
            if m and m["date"] == date_str and "-usluge-" not in href:
                candidates.append((m["time"], href))

        if not candidates:
            raise ValueError(f"No CSV found for date {date} at {store_url}")

        # The latest goods file of the date
        href = max(candidates)[1]
        if href.startswith("/"):
            return f"{self.BASE_URL}{href}"
        return f"{self.BASE_URL}/{href}"

    def parse_store_info(self, csv_url: str) -> Store:
        """
        Extracts store information from a CSV download URL.


        Format examples (URL path basename), until and since 2026-11-27:
            `TRGOVINA-SENJSKA ULICA 118 KARLOVAC-PJ8A-1-20250515-071626.csv`
            `95970838122_TRGOVINA-NIKOLE TESLE 18 KRIZEVCI-PJ93-roba-1-20261127-071725.csv`

        Args:
            csv_url: CSV download URL with store information

        Returns:
            Store object with parsed store information
        """
        logger.debug(f"Parsing store information from URL: {csv_url}")

        parsed_url = urlparse(csv_url)
        path_parts = parsed_url.path.split("/")

        # Get the last two parts of the path
        csv_filename = unquote(path_parts[-1])

        # Try to guess the city if possible
        for city in self.CITIES:
            if city in csv_filename:
                break
        else:
            city = ""

        # Parse csv_filename to get store type and address
        parts = csv_filename.split("-")
        if len(parts) < 3:
            raise ValueError(f"Invalid CSV filename format: {csv_filename}")

        # Without the company's OIB prefix
        store_type = re.sub(r"^\d+_", "", parts[0]).lower()
        store_id = parts[2]

        # Address is the second part, but might contain the city name too
        street_address = parts[1].strip()
        if city:
            # Remove the city name to get just the street address
            street_address = street_address.replace(city, "").strip()
            street_address = re.sub(r"\s+", " ", street_address)

        # Create the store object
        store = Store(
            chain=self.CHAIN,
            store_type=store_type,
            store_id=f"PJ{store_id}",
            name=f"{self.CHAIN.upper()} {city}",
            street_address=street_address.title(),
            zipcode="",  # No ZIP code in the URL
            city=city.title(),
            items=[],
        )

        logger.info(
            f"Parsed store: {store.store_type}, {store.street_address}, {store.city}"
        )
        return store

    def get_store_prices(self, csv_url: str) -> List[Product]:
        """
        Fetch and parse CSV content to extract product prices.

        Args:
            csv_url: URL of the CSV file to download

        Returns:
            List of Product objects
        """
        try:
            # Windows-1250 so far; rulebook 1584 asks for UTF-8
            content = self.fetch_text(csv_url, encodings=["utf-8-sig", "windows-1250"])
            return self.parse_csv(content, delimiter=";")
        except Exception as e:
            logger.error(
                f"Failed to get store prices from {csv_url}: {e}",
                exc_info=True,
            )
            return []

    def parse_csv_row(self, row: dict) -> Product:
        price = (row.get(self.PRICE_COLUMN) or "").strip()
        on_special = price.lower().endswith(self.SALE_MARKER)
        if on_special:
            row[self.PRICE_COLUMN] = price[: -len(self.SALE_MARKER)]

        product = super().parse_csv_row(row)

        # Until 2026-12-01 a sale row had MPC 0 and the sale price in the
        # special price column, so price and special_price were both the sale
        # price; this keeps that.
        if on_special and product.special_price is None:
            product.special_price = product.price
        return product

    def get_all_products(self, date: datetime.date) -> list[Store]:
        """
        Main method to fetch and parse all store, product and price info.

        Args:
            date: The date to search for in the price list.

        Returns:
            List of Store objects with their products.

        Raises:
            ValueError: If no price list is found for the given date.
        """
        store_urls = self.parse_index()
        stores = []

        for store_url in store_urls:
            try:
                csv_url = self.get_store_csv_url(store_url, date)
                if not csv_url:
                    logger.warning(f"No CSV found for date {date} at {store_url}")
                    continue

                store = self.parse_store_info(csv_url)
                if store.store_type not in self.STORE_TYPES:
                    if not store.store_type.startswith(self.SKIPPED_STORE_TYPES):
                        logger.warning(
                            f"Unknown KTC store type {store.store_type!r}, "
                            f"skipping {csv_url}"
                        )
                    continue

                products = self.get_store_prices(csv_url)

                if not products:
                    logger.warning(f"No products found in {csv_url}, skipping")
                    continue

                store.items = products
                stores.append(store)

            except Exception as e:
                logger.error(
                    f"Error processing store from {store_url}: {e}", exc_info=True
                )
                continue

        return stores


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = KtcCrawler()
    stores = crawler.crawl(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
