import datetime
import logging
import re
import time
import urllib.parse
from typing import Any, Generator, List

import httpx
from bs4 import BeautifulSoup

from crawler.store.models import Product, Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)


class KonzumCrawler(BaseCrawler):
    """Crawler for Konzum store prices."""

    CHAIN = "konzum"
    BASE_URL = "https://www.konzum.hr"
    INDEX_URL = f"{BASE_URL}/cjenici"

    # Konzum bans the crawler's IP for over an hour when hit unpaced, and fails
    # ~60% of price list requests at random rather than per URL. Repeated slow
    # passes recover them; deep retries on one URL do not.

    REQUEST_DELAY = 1.0
    """1 req/s: 4.7 req/s earned an hour-long ban, 1.6 req/s did not."""

    RETRY_STATUS = BaseCrawler.RETRY_STATUS | {404}
    """
    Konzum answers 404 for price lists its own index is advertising, and the
    same URL succeeds on a later attempt. Dropping 404 here halves the chain.
    The index is still listed verbatim when this happens, so it is a transient
    on their side rather than a stale link on ours.
    """

    CSV_ATTEMPTS = 2
    """Attempts per price list per round; SWEEP_ROUNDS supplies the depth."""

    SWEEP_ROUNDS = 6
    """Extra passes over the price lists still missing; 6 reached 188/188."""

    SWEEP_PAUSE = 15.0
    """Seconds between sweep rounds, to spread the retries out in time."""

    REQUEST_BUDGET = 800
    """
    Runaway guard on price list requests per run; a full recovery cost ~490
    requests for 188 lists. A bigger index raises it to REQUEST_BUDGET_PER_LIST
    per listed price list.
    """

    REQUEST_BUDGET_PER_LIST = 4

    MAX_INDEX_PAGES = 30
    """Runaway guard on index pages; 2026-11-17 had 12 pages of 50 stores."""

    ANCHOR_PRICE_DATE = datetime.date(2025, 5, 2)

    # Since 2026-11-17 the anchor price column is "BAZNA CIJENA". Its values
    # match the old 2.5.2025 anchor prices, but the header states no date and
    # the new non-food products have one too, so these rows get no date.
    NEW_ANCHOR_PRICE_COLUMN = "BAZNA CIJENA"

    # Mapping for price fields
    PRICE_MAP = {
        # field: (column, is_required)
        "price": ("MALOPRODAJNA CIJENA", False),
        "unit_price": ("CIJENA ZA JEDINICU MJERE", True),
        "special_price": ("MPC ZA VRIJEME POSEBNOG OBLIKA PRODAJE", False),
        "best_price_30": ("NAJNIŽA CIJENA U POSLJEDNIH 30 DANA", False),
        "anchor_price": ("SIDRENA CIJENA NA 2.5.2025", False),
        "new_anchor_price": (NEW_ANCHOR_PRICE_COLUMN, False),
    }

    # Mapping for other fields
    FIELD_MAP = {
        "product": ("NAZIV PROIZVODA", True),
        "product_id": ("ŠIFRA PROIZVODA", True),
        "brand": ("MARKA PROIZVODA", False),
        "quantity": ("NETO KOLIČINA", False),
        "unit": ("JEDINICA MJERE", False),
        "barcode": ("BARKOD", False),
        "category": ("KATEGORIJA PROIZVODA", False),
        "special_sale_type": ("NAZIV POSEBNOG OBLIKA PRODAJE", False),
    }

    BOOL_MAP = {
        "on_special": ("POSEBAN OBLIK PRODAJE", False),
    }

    REQUIRED_COLUMNS = [
        "MALOPRODAJNA CIJENA",
        "CIJENA ZA JEDINICU MJERE",
        ("SIDRENA CIJENA NA 2.5.2025", NEW_ANCHOR_PRICE_COLUMN),
        "NAZIV PROIZVODA",
        "ŠIFRA PROIZVODA",
        "MARKA PROIZVODA",
        "JEDINICA MJERE",
        "BARKOD",
    ]

    # The first four aren't required by NN 101/2026, so the chain may drop
    # them. The last two were added on 2026-11-17; older files don't have them.
    OPTIONAL_COLUMNS = [
        "NETO KOLIČINA",
        "KATEGORIJA PROIZVODA",
        "MPC ZA VRIJEME POSEBNOG OBLIKA PRODAJE",
        "NAJNIŽA CIJENA U POSLJEDNIH 30 DANA",
        "POSEBAN OBLIK PRODAJE",
        "NAZIV POSEBNOG OBLIKA PRODAJE",
    ]

    ADDRESS_PATTERN = re.compile(r"(.*) (\d{5}) (.*)")

    FILE_DATE_PREFIX = re.compile(r"^\d{8}-")
    """Price list file names start with the date, e.g. "20261127-SUPER,..."."""

    OIB_PATTERN = re.compile(r"\d{11}")
    """Since 2026-12-09 the file name continues with Konzum's OIB."""

    TYPED_STORE_CODE_PATTERN = re.compile(r"([A-Z]+)-(\d+)")
    """Since 2026-12-09 the store code starts with the store type, e.g. "SUPER-0204"."""

    def fix_product_data(self, data: dict[str, Any]) -> dict[str, Any]:
        new_anchor_price = data.pop("new_anchor_price", None)
        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        if data.get("anchor_price") is None and new_anchor_price is not None:
            data["anchor_price"] = new_anchor_price
            data["anchor_price_date"] = None

        # Since 2026-11-17 the chain publishes one price column plus a DA/NE
        # flag and the name of the special form of sale, without a separate
        # special price. On sale rows the published price is the sale price:
        # checked against the 2026-11-14 file of one store, it equals the old
        # special price for 663 of 681 rows. The regular price is no longer
        # published.
        on_sale = on_special or data.get("special_sale_type")
        if on_sale and data.get("special_price") is None:
            data["special_price"] = data["price"]

        return data

    def parse_index(self, content: str) -> list[str]:
        """
        Parse the Konzum index page to extract the price date and CSV links.

        Args:
            content: HTML content of the index page

        Returns:
            List of CSV urls on the page
        """

        soup = BeautifulSoup(content, "html.parser")

        # Since 2026-11-27 the links point to the files on CloudFront. Each
        # price list has two links (the title and the download button).
        urls = []
        for link in soup.select("a[href]"):
            url = urllib.parse.urljoin(self.BASE_URL, str(link.get("href")))
            if urllib.parse.urlparse(url).path.lower().endswith(".csv"):
                urls.append(url)

        return list(set(urls))

    def parse_store_info(self, url: str) -> Store:
        """
        Extracts store information from a price list URL.

        Args:
            url: Price list URL; its file name is the date and the store info

        Returns:
            Store object with parsed store information

        Raises:
            ValueError: The file name has no store info that can be parsed.
        """

        logger.debug(f"Parsing store information from URL: {url}")

        file_name = urllib.parse.unquote(urllib.parse.urlparse(url).path)
        title = self.FILE_DATE_PREFIX.sub("", file_name.rsplit("/", 1)[-1])

        if not title:
            raise ValueError(f"No file name found in URL: {url}")

        logger.debug(f"Decoded title: {title}")

        parts = [part.strip() for part in title.split(",")]
        if len(parts) < 6:
            raise ValueError(f"Invalid CSV title format: {title}")

        # In both formats the store code is the fourth part from the end. The
        # address before it may contain a comma:
        #   SUPER,ŽITNA 1A 10310 IVANIĆ GRAD,0204,113814,27.11.2026, 05-23.CSV
        #   SUPERMARKET,CARLOTTA GRISI 5, SVETI ANTON 52466 NOVIGRAD,3274,1332,19.05.2025, 05-52.CSV
        # Since 2026-12-09 the names start with the OIB and a store kind, and
        # the old store type is a prefix of the code. The crawler takes the type
        # from the prefix, so the stores keep the types they have in the
        # database (super, mali, maxi, webshop); the store kind is not used:
        #   62226620908,SUPERMARKET,ŽITNA 1A 10310 IVANIĆ GRAD,SUPER-0204,ROBA,120687,20261209_0522.CSV
        if self.OIB_PATTERN.fullmatch(parts[0]):
            m = self.TYPED_STORE_CODE_PATTERN.fullmatch(parts[-4])
            store_type, store_id = m.groups() if m else ("", "")
            address = " ".join(parts[2:-4])
        else:
            store_type, store_id = parts[0], parts[-4]
            address = " ".join(parts[1:-4])

        # Store codes are digits in both formats. Anything else means the file
        # name format changed again.
        if not (store_id.isdigit() and address):
            raise ValueError(f"Invalid CSV title format: {title}")

        # "INTERNET" is the web shop's regional price list (5 regions since
        # 2026-11-17); other chains call it "webshop".
        store_type = store_type.lower()
        if store_type == "internet":
            store_type = "webshop"

        m = self.ADDRESS_PATTERN.match(address)
        if not m:
            raise ValueError(f"Could not parse address from: {address}")

        # Extract address components
        street_address = m.group(1).strip().title()
        zipcode = m.group(2).strip()
        city = m.group(3).strip().title()

        store = Store(
            chain=self.CHAIN,
            store_type=store_type,
            store_id=store_id,
            name=f"{self.CHAIN.capitalize()} {city}",
            street_address=street_address,
            zipcode=zipcode,
            city=city,
            items=[],
        )

        logger.info(
            f"Parsed store: {store.store_type}, {store.street_address}, {store.zipcode}, {store.city}"
        )
        return store

    def get_index(self, date: datetime.date) -> list[str]:
        """
        Collect price list URLs from every page of the index.

        An unreadable page costs its ~50 stores, not the whole chain.

        Raises:
            CrawlerBlocked: Upstream is refusing our requests.
            ValueError: Not one page could be read.
        """
        url = f"{self.INDEX_URL}?date={date:%Y-%m-%d}"

        csv_urls = []
        pages_read = 0
        pages_failed = 0

        for page in range(1, self.MAX_INDEX_PAGES + 1):
            page_url = f"{url}&page={page}"
            try:
                content = self.fetch_text(page_url)
            except httpx.HTTPError as e:
                logger.error(f"Index page {page} failed, continuing: {e}")
                pages_failed += 1
                continue

            csv_urls_on_page = self.parse_index(content)
            if not csv_urls_on_page:
                break

            pages_read += 1
            csv_urls.extend(csv_urls_on_page)
        else:
            logger.warning(
                f"Stopped at index page {self.MAX_INDEX_PAGES} without reaching "
                f"an empty page; later pages are missing from this run"
            )

        if not pages_read:
            raise ValueError(f"No index page could be read for {date}")

        if pages_failed:
            logger.warning(
                f"Read {pages_read} index page(s) and lost {pages_failed}; "
                f"the stores on the failed page(s) are missing from this run"
            )

        return csv_urls

    def get_store_prices(self, csv_url: str) -> List[Product]:
        """
        Download and parse one store's price list.

        Failures are not swallowed here: only the caller knows whether a URL is
        worth another sweep round, and it needs the exception to decide.

        Raises:
            CrawlerBlocked: Upstream is refusing our requests.
            httpx.HTTPError: The download failed.
            ValueError: The file arrived but could not be parsed.
        """
        content = self.fetch_text(csv_url, attempts=self.CSV_ATTEMPTS)
        # Semicolons since 2026-12-09, commas before.
        header = content.partition("\n")[0]
        return self.parse_csv(content, delimiter=";" if ";" in header else ",")

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        """
        Fetch Konzum's price lists and yield the stores one at a time.

        Walks the index once, then sweeps the price lists that came back empty
        in further rounds. Roughly half of Konzum's price lists fail per pass,
        at random per request rather than per URL, so what recovers them is
        repeated passes rather than deeper retries within one pass.

        Args:
            date: The date to search for in the price list.

        Yields:
            Store objects, each with its products.

        Raises:
            CrawlerBlocked: Upstream refused the index requests.
            ValueError: Not one index page could be read.
        """

        csv_links = self.get_index(date)
        collected = 0

        # The stores in the queue have no items: a yielded store is a copy, so
        # the queue does not keep its products in memory.
        pending: list[tuple[str, Store]] = []
        for url in csv_links:
            try:
                pending.append((url, self.parse_store_info(url)))
            except Exception as e:
                logger.error(f"Error processing store from {url}: {e}", exc_info=True)

        sweeps = 0
        dropped = 0
        index_requests = self.requests_made
        budget = max(self.REQUEST_BUDGET, self.REQUEST_BUDGET_PER_LIST * len(pending))

        while pending:
            if sweeps:
                logger.info(
                    f"Sweep {sweeps}/{self.SWEEP_ROUNDS}: retrying "
                    f"{len(pending)} price list(s) after {self.SWEEP_PAUSE:.0f}s"
                )
                time.sleep(self.SWEEP_PAUSE)

            stop = False
            missing: list[tuple[str, Store]] = []
            for i, (url, store) in enumerate(pending):
                if self.requests_made - index_requests >= budget:
                    missing.extend(pending[i:])
                    stop = True
                    logger.error(
                        f"Request budget of {budget} exhausted "
                        f"with {len(missing)} price list(s) unresolved"
                    )
                    break

                try:
                    products = self.get_store_prices(url)
                except CrawlerBlocked as e:
                    missing.extend(pending[i:])
                    stop = True
                    logger.error(f"Stopping the sweep: {e}")
                    break
                except httpx.HTTPError as e:
                    if not self.is_retryable(e):
                        logger.warning(f"Not retrying {url}: {e}")
                        dropped += 1
                        continue
                    logger.debug(f"No price list from {url} this round: {e}")
                    missing.append((url, store))
                    continue
                except Exception as e:
                    logger.error(
                        f"Failed to parse price list from {url}: {e}", exc_info=True
                    )
                    dropped += 1
                    continue

                if not products:
                    logger.warning(f"Dropping {url}: parsed no products")
                    dropped += 1
                    continue

                collected += 1
                yield store.model_copy(update={"items": products})

            pending = missing
            if stop or sweeps >= self.SWEEP_ROUNDS:
                break
            sweeps += 1

        spent = self.requests_made - index_requests
        if pending:
            logger.error(
                f"Gave up on {len(pending)} of {len(csv_links)} price list(s) "
                f"after {sweeps} sweep(s) and {spent} price list requests"
            )
        if dropped:
            logger.error(
                f"Dropped {dropped} of {len(csv_links)} price list(s) as "
                f"unrecoverable; they were not retried"
            )

        logger.info(
            f"Collected {collected} of {len(csv_links)} store(s) "
            f"in {spent} price list requests"
        )


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = KonzumCrawler()
    stores = crawler.crawl(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
