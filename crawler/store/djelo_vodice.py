import datetime
import logging

from .djelo_base import BaseDjeloCrawler


class DjeloVodiceCrawler(BaseDjeloCrawler):
    """
    Crawler for Djelo Vodice store prices.

    Until 2026-11-13 the listing had only the Vodice supermarket (02010). From
    2026-11-14 it has about 38 points of sale, mostly shops around Šibenik.
    Store details come from the file names. See BaseDjeloCrawler for the
    format.
    """

    CHAIN = "djelo_vodice"
    BASE_URL = "https://dv10.djelo-vodice.hr"
    STORE_NAME = "Djelo Vodice"

    # Store metadata keyed by store_id. Overrides what the file name says, for
    # stores whose name lacks the address or spells it wrong.
    STORES: dict[str, dict[str, str]] = {
        "02010": {
            "name": "Dućan 10 Vodice",
            "store_type": "supermarket",
            "city": "Vodice",
            "street_address": "Put Gaćeleza 5A",
            "zipcode": "22211",
        },
        # File name: "PUT BILOSTANA 1", no place.
        "02066": {
            "city": "Krković",
            "street_address": "Put Bilostanova 1",
            "zipcode": "22214",
        },
    }

    # Their file names carry no address.
    SKIPPED_STORES = {
        "05075": "Restoran Vodice",
        "08001": "Frizerski salon Vodice",
    }

    def store_details(self, info: dict[str, str]) -> dict[str, str]:
        return {**info, **self.STORES.get(info["store_id"], {})}


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = DjeloVodiceCrawler()
    count = 0
    for store in crawler.iter_stores(datetime.date.today()):
        if not count:
            print(store)
            print(store.items[0])
        count += 1
    print(f"{count} stores")
