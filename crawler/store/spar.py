import datetime
import logging
import re
from json import loads
from typing import Any, Optional

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)


class SparCrawler(BaseCrawler):
    """
    Crawler for Spar/InterSpar store prices.

    This class handles downloading and parsing price data from Spar's website.
    It fetches the JSON index file, extracts CSV links, downloads and parses
    the CSVs, and returns a list of products.
    """

    CHAIN = "spar"
    BASE_URL = "https://www.spar.hr"
    # [OIB_]type_city_address_id_brand_..., matched lazily so that the first
    # store ID ends the address: newer file names repeat the ID after the brand.
    # File names start with the company OIB since 2026-12-10.
    ADDRESS_PATTERN = re.compile(
        r"^(?:\d{11}_)?([a-z]+)_(.+?)_(\d{4,5})_([a-z]+)_", re.IGNORECASE
    )
    CITIES = [
        "varazdin",
        "valpovo",
        "sibenik",
        "zadar",
        "zagreb",
        "cakovec",
        "rijeka",
        "split",
        "kastav",
        "selce",
        "bibinje",
        "labin",
        "buje",
        "krizevci",
        "pozega",
        "jastrebarsko",
        "sesvetski_kraljevec",
        "krapinske_toplice",
        "novi_marof",
        "ivanic_grad",
        "vukovar",
        "marija_bistrica",
        "zapresic",
        "velika_gorica",
        "slavonski_brod",
        "osijek",
        "koprivnica",
        "bjelovar",
        "vinkovci",
        "dakovo",
        "orahovica",
        "pakrac",
        "suhopolje",
        "daruvar",
        "nasice",
        "pula",
        "opatija",
        "porec",
        "knin",
        "zlatar",
        "ivanec",
        "popovaca",
        "nin",
        "donja_stubica",
        "donji_stupnik",
        "pregrada",
        "cepin",
        "ozalj",
        "dugo_selo",
        "gospic",
        "sv._ivan_zelina",
        "kastel_sucurac",
        "grubisno_polje",
    ]

    # Renamed on 2026-11-16, when the chain moved to the NN 101/2026 format and
    # added ~13k non-food products. Values for the products already listed did
    # not change with the header, so neither spelling tells us which reference
    # date (2.5.2025 or 10.9.2026) a given row refers to. No ANCHOR_PRICE_DATE.
    ANCHOR_PRICE_COLUMN = ["sidrena cijena na 2.5.2025. (EUR)", "sidrena cijena (EUR)"]

    PRICE_MAP = {
        "price": ("MPC (EUR)", False),
        "unit_price": ("cijena za jedinicu mjere (EUR)", False),
        "special_price": ("MPC za vrijeme posebnog oblika prodaje (EUR)", False),
        "best_price_30": ("Najniža cijena u posljednjih 30 dana (EUR)", False),
        "anchor_price": (ANCHOR_PRICE_COLUMN, False),
    }

    FIELD_MAP = {
        "barcode": ("barkod", False),
        "product": ("naziv", True),
        "product_id": ("šifra", True),
        "brand": ("marka", False),
        "quantity": ("neto količina", False),
        "unit": ("jedinica mjere", False),
        "category": ("kategorija proizvoda", False),
        "special_sale_type": ("Naziv posebnog oblika prodaje", False),
        # Raw text of the special price column, which holds a DA/NE flag since
        # 2026-11-25. Not in BOOL_MAP: the prices in older files would each be
        # logged as an unknown boolean value. See fix_product_data.
        "special_flag": ("MPC za vrijeme posebnog oblika prodaje (EUR)", False),
    }

    REQUIRED_COLUMNS = [
        "MPC (EUR)",
        "cijena za jedinicu mjere (EUR)",
        ANCHOR_PRICE_COLUMN,
        "barkod",
        "naziv",
        "šifra",
        "marka",
        "jedinica mjere",
    ]

    # Not required by NN 101/2026, so the chain may drop them when it switches.
    OPTIONAL_COLUMNS = [
        "neto količina",
        "kategorija proizvoda",
        "MPC za vrijeme posebnog oblika prodaje (EUR)",
        "Najniža cijena u posljednjih 30 dana (EUR)",
        "Naziv posebnog oblika prodaje",
    ]

    # Required to detect text encoding
    CSV_PREFIX = "naziv;šifra;marka;neto količina;jedinica mjere;"

    def fix_product_data(self, data: dict[str, Any]) -> dict[str, Any]:
        special_flag = data.pop("special_flag", "")
        data = super().fix_product_data(data)

        # Since 2026-11-25 the files have the column order of rulebook
        # NN 132/2026-1584, but keep the old header: the special price column
        # holds the DA/NE flag of the special form of sale, and the sale name
        # and 30-day low are gone. On sale rows the published price is the sale
        # price: in the file of store 8701, 2017 of the 2056 products that were
        # on sale on 2026-11-24 and flagged on 2026-11-25 have the 11-24
        # special price. The regular price of a product on sale was not
        # published before either: those rows left MPC empty.
        if data.get("special_price") is None and self.parse_bool(special_flag):
            data["special_price"] = data["price"]

        return data

    def fetch_price_list_index(self, date: datetime.date) -> dict[str, str]:
        """
        Fetch the JSON index file with list of CSV files.

        Args:
            date: The date for which to fetch the price list index

        Returns:
            A dictionary with filename → URL mappings for CSV files.

        Raises:
            httpx.RequestError: If the request fails
        """
        url = f"{self.BASE_URL}/datoteke_cjenici/Cjenik{date:%Y%m%d}.json"
        content = self.fetch_text(url)

        json_data = loads(content)
        files = json_data.get("files")
        if not files:
            logger.error("Price list index doesn't contain any files")
            return {}

        return {info.get("name", ""): info.get("URL", "") for info in files}

    def parse_store_from_filename(self, filename: str) -> Optional[Store]:
        """
        Extract store information from CSV filename using regex.

        Supported filename patterns:
            `46108893754_hipermarket_zadar_bleiburskih_zrtava_18_8701_interspar_8701_zd_bleib._roba_0588_20261210_0330.csv`
            `hipermarket_zadar_bleiburskih_zrtava_18_8701_interspar_8701_zd_bleib._0564_20261116_0330.csv`
            `hipermarket_zadar_bleiburskih_zrtava_18_8701_interspar_zadar_0017_20250518_0330.csv`

        Args:
            filename: Name of the CSV file with store information

        Returns:
            Store object with parsed store information, or None if parsing fails
        """
        logger.debug(f"Parsing store information from filename: {filename}")

        match = self.ADDRESS_PATTERN.match(filename)

        if not match:
            logger.warning(f"Failed to match filename pattern: {filename}")
            return None

        store_type, city_and_address, store_id, brand = match.groups()

        for city in self.CITIES:
            if city_and_address.lower().startswith(city):
                store_city = city
                store_address = city_and_address[len(city) + 1 :]
                break
        else:
            # Assume city is the first word
            store_city, store_address = city_and_address.split("_", 1)

        store = Store(
            chain="spar",
            store_id=store_id,
            name=f"{brand} {store_city}".replace("_", " ").title(),
            store_type=store_type.lower(),
            city=store_city.replace("_", " ").title(),
            # Some names have a doubled underscore, e.g. "kolakova_14__dubrava"
            street_address=" ".join(store_address.replace("_", " ").split()).title(),
            items=[],
        )

        logger.debug(
            f"Parsed store: {store.name} ({store.store_id}), {store.store_type}, {store.city}, {store.street_address}"
        )
        return store

    def get_all_products(self, date: datetime.date) -> list[Store]:
        """
        Main method to fetch and parse all products from Spar's price lists.

        Args:
            date: The date for which to fetch the price list

        Returns:
            Tuple with the date and the list of Store objects,
            each containing its products.

        Raises:
            ValueError: If the price list index cannot be fetched or parsed
        """
        # Fetch the price list index
        csv_files = self.fetch_price_list_index(date)

        logger.info(f"Found {len(csv_files)} CSV files in the price list index")

        stores = []

        for filename, url in csv_files.items():
            store = self.parse_store_from_filename(filename)
            if not store:
                logger.warning(f"Skipping CSV from {url} due to store parsing failure")
                continue

            # A store that fails after the retries is skipped, not the chain
            try:
                csv_content = self.fetch_text(
                    url, ["iso-8859-2", "windows-1250"], self.CSV_PREFIX
                )
                if not csv_content:
                    logger.warning(f"Skipping CSV from {url} due to download failure")
                    continue

                store.items = self.parse_csv(csv_content, ";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing CSV from {url}: {e}", exc_info=True)
                continue

            stores.append(store)

        return stores


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = SparCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
