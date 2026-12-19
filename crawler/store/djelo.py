import datetime
import logging

from .djelo_base import BaseDjeloCrawler
from .utils import load_store_map

logger = logging.getLogger(__name__)


class DjeloCrawler(BaseDjeloCrawler):
    """
    Crawler for Djelo (Šibenik) store prices.

    Djelo d.o.o. publishes with the same export as Djelo Vodice d.o.o., on the
    same server: one CSV per store and day in a directory listing, since
    2026-12-04 (the listing keeps 15 days). The two are separate companies
    with separate prices, and some store codes are in both. See
    BaseDjeloCrawler for the format.

    Store details come from enrichment/stores.csv (settlement and coordinates
    from the store locator on djelo.hr). A store that is not there keeps the
    details from its file name.
    """

    CHAIN = "djelo"
    BASE_URL = "https://cjenik.djelo.hr"
    STORE_NAME = "Djelo"

    def store_details(self, info: dict[str, str]) -> dict[str, str]:
        row = load_store_map(self.CHAIN).get(info["store_id"])
        if row is None:
            logger.warning(
                f"Unknown {self.CHAIN} store {info['store_id']}, add it to "
                "enrichment/stores.csv; using the details from the file name"
            )
            return info

        return {
            **info,
            "store_type": row["type"],
            "street_address": row["address"],
            "city": row["city"],
            "zipcode": row["zipcode"],
        }


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = DjeloCrawler()
    count = 0
    for store in crawler.iter_stores(datetime.date.today()):
        if not count:
            print(store)
            print(store.items[0])
        count += 1
    print(f"{count} stores")
