import datetime
import logging
import re
from typing import Generator
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from crawler.store.models import Store

from .base import BaseCrawler, CrawlerBlocked

logger = logging.getLogger(__name__)

# File-name address -> Robin's store number ("Robin 54" on robin.hr/marketi),
# matched by hand. A new or renamed file needs a row here and in
# enrichment/stores.csv.
STORE_NUMBERS = {
    "IVANA_LEPUSICA_30_48260_KRIZEVCI": "1",
    "BJELOVARSKA_28_48260_KRIZEVCI": "2",
    "PUSCA_27_48260_KRIZEVCI": "3",
    "MARIJANA_DETONIJA_2_48260_KRIZEVCI": "4",
    "BUKOVJE_KRIZEVACKO_5_48260_KRIZEVCI": "5",
    "STAROGRADSKA_56_48000_KOPRIVNICA": "7",
    "BREZANCI_4A_APATOVEC_48260_KRIZEVCI": "8",
    "SVETA_HELENA_59_48260_KRIZEVCI": "9",
    "KORUSKA_9_48260_KRIZEVCI": "10",
    "FRANJE_RACKOG_33_48260_KRIZEVCI": "11",
    "DONJA_GLOGOVNICA_78_48260_KRIZEVCI": "12",
    "POTOCKA_72_48260_KRIZEVCI": "14",
    "SELJACKE_BUNE_5_48260_KRIZEVCI": "15",
    "TRG_STJEPANA_RADICA_16_48260_KRIZEVCI": "16",
    "HUDOVLJANI_33_48000_KOPRIVNICA": "17",
    "BREZOV_MOST_3_48260_KRIZEVCI": "19",
    "VELIKI_RAVEN_53_48260_KRIZEVCI": "20",
    "MIHOLEC_80_48260_KRIZEVCI": "21",
    "VINODOLSKA_4_48000_KOPRIVNICA": "23",
    "MAJUREC_70_48260_KRIZEVCI": "24",
    "GUSCEROVEC_13A_48260_KRIZEVCI": "25",
    "VINOGRADSKA_23A_48314_KOPRIVNICKI_IVANEC": "26",
    "VUKOVEC_32_48267_OREHOVEC": "27",
    "RADOISCE_97A_10383_KOMIN": "28",
    "VARAZDINSKA_6_SUDOVEC_48268_GORNJA_RIJEKA": "29",
    "PURGA_7_SVETI_PETAR_CVRSTEC_48214_SV_IVAN_ZABNO": "31",
    "SVETI_PETAR_OREHOVEC_130_48267_OREHOVEC": "32",
    "MARKOVAC_KRIZEVACKI_15_48214_SV_IVAN_ZABNO": "33",
    "TREMA_GRUBISEVO_59_48214_SV_IVAN_ZABNO": "34",
    "LEPAVINA_108_48306_SOKOLOVAC": "35",
    "MATIJE_GUPCA_40_48260_KRIZEVCI": "36",
    "BRACE_RADICA_6_48000_KRIZEVCI": "37",
    "HRVATSKE_DRZAVNOSTI_23_HERESIN_48000_KOPRIVNICA": "39",
    "VARAZDINSKA_154A_48000_KOPRIVNICA": "40",
    "KNEZA_DOMAGOJA_9_48000_KOPRIVNICA": "41",
    "KRESIMIROVA_78_48000_KOPRIVNICA": "42",
    "VARAZDINSKA_CESTA_127A_48000_KOPRIVNICA": "43",
    "TRG_SIDONIJE_RUBIDO_ERDODY_3_48268_GORNJA_RIJEKA": "44",
    "KRIZEVACKA_CCESTA_34B_48000_KOPRIVNICA": "45",
    "MAZURANICEV_TRG_18_48305_REKA": "46",
    "KOPRIVNICKA_1_48306_SOKOLOVAC": "47",
    "TRG_SLOBODE_2_48214_SV_IVAN_ZABNO": "48",
    "ZRINSKI_TOPOLOVAC_274B_43202_ZRINSKI_TOPOLOVAC": "49",
    "PAVLA_KVAKANA_8_48316_DELEKOVEC": "50",
    "STJEPANA_PASICE_8_48322_DRNJE": "51",
    "KOPRIVNICKA_82_KUNOVEC_BREG_48000_KOPRIVNICA": "52",
    "MOJSIJA_BALTICA_1_48260_KRIZEVCI": "53",
    "TRG_SLOBODE_6_48000_KOPRIVNICA": "54",
    "AUGUSTA_SENOE_30_SIGETEC_LUDBRESKI_42230_LUDBREG": "55",
    "TRG_KRALJA_ZVONIMIRA_1_48000_KOPRIVNICA": "56",
    "FLORIJANSKI_TRG_2A_48000_KOPRIVNICA": "57",
    "KRALJA_TOMISLAVA_69_48260_KRIZEVCI": "58",
    "HAGANJ_167_10342_DUBRAVA": "59",
    "BANA_JOSIPA_JELACICA_14_48260_KRIZEVCI": "60",
    "CARDA_2_48000_KOPRIVNICA": "61",
    "FARKASEVAC_28_10342_DUBRAVA": "62",
    "FRANJE_GAZIJA_10_48000_KOPRIVNICA": "63",
    "ANDRIJE_PALMOVICA_46_48312_RASINJA": "64",
    "TRG_MLADOSTI_24_SUBOTICA_PODRAVSKA_48312_RASINJA": "65",
}


class RobinCrawler(BaseCrawler):
    """
    Crawler for Robin (grocery stores in Koprivnica-Križevci county).

    One page per date links one CSV per store; it has the last 15 dates.
    Files are published every day, also on Sunday, and rewritten until about
    12:35 local time on working days; the crawler takes them as they are at
    crawl time. The file name is the store's address, without a store code:
    STORE_NUMBERS gives the store number, and the store details come from
    enrichment/stores.csv.

    The CSVs have the rulebook 1584 columns in lower case plus a sale name:
    UTF-8, semicolon-separated. The DA/NE sale flag and the sale name are
    empty in every row, so offers are in the price, unmarked.
    """

    CHAIN = "robin"
    INDEX_URL = "https://www.robin.hr/info-o-cijenama"

    # 60 requests per crawl. curl's User-Agent gets HTTP 403; httpx's default
    # works, so USER_AGENT stays unset.
    REQUEST_DELAY = 0.25

    # TRG_SLOBODE_6_48000_KOPRIVNICA_20261214.csv: the store's address,
    # postcode and post office town, then the date
    FILE_PATTERN = re.compile(r"^(.+_\d{5}_.+)_(\d{8})\.csv$")

    # The page of a date without files: "Nema preuzetih datoteka za odabrani
    # datum."
    NO_FILES = "Nema preuzetih datoteka"

    PRICE_MAP = {
        "price": ("mpc", True),
        "unit_price": ("cijena_za_jm", False),
        "anchor_price": ("bazna_cijena", False),
    }

    FIELD_MAP = {
        "product": ("naziv", True),
        "product_id": ("sifra", True),
        "brand": ("marka", False),
        # "neto_kolicina" has no net quantities (empty, 0, or 1 / quantity), so
        # it is not read
        "quantity": ("", False),
        "unit": ("jm", False),
        # "barkod" has in-store codes (2xxxxxxxxxxxx, short numbers) and is
        # not used
        "barcode": ("ean", False),
        "category": ("", False),
        "special_sale_type": ("naziv_posebnog_oblika_prodaje", False),
    }

    BOOL_MAP = {
        "on_special": ("poseban_oblik_prodaje", False),
    }

    REQUIRED_COLUMNS = ["naziv", "sifra", "marka", "jm", "mpc", "ean", "bazna_cijena"]

    # The sale flag and name (see the class docstring); the unit price only
    # where it applies
    OPTIONAL_COLUMNS = [
        "cijena_za_jm",
        "poseban_oblik_prodaje",
        "naziv_posebnog_oblika_prodaje",
    ]

    # The "bazna_cijena" header states no date
    ANCHOR_PRICE_DATE = None

    def get_files(self, date: datetime.date) -> dict[str, str]:
        """
        Find each store's price list for the date.

        Args:
            date: The date of the price lists

        Returns:
            The file URL by the address part of the file name; empty if the
            page says it has no files for the date

        Raises:
            ValueError: The page has neither a file list nor the "no files"
                message, or none of its files is a price list for the date.
        """
        url = f"{self.INDEX_URL}?date={date:%Y-%m-%d}"
        soup = BeautifulSoup(self.fetch_text(url), "html.parser")

        links = soup.select("table a[download][href]")
        if not links:
            if self.NO_FILES in soup.get_text():
                return {}
            raise ValueError("Unexpected Robin price-list page")

        day = f"{date:%Y%m%d}"
        files: dict[str, str] = {}
        bad = 0
        other_day = 0
        for link in links:
            m = self.FILE_PATTERN.match(link.get_text(strip=True))
            if not m:
                bad += 1
                continue
            address, file_day = m.groups()
            if file_day != day:
                other_day += 1
                continue
            if address in files:
                logger.warning(
                    f"Robin: two files for {address} on {date}, using the first"
                )
                continue
            # Relative to the page: cjenici/<date>/<name>
            files[address] = urljoin(url, str(link["href"]))

        # A changed name format or page would otherwise look like a day without
        # data
        if not files:
            raise ValueError(
                f"None of the {len(links)} Robin files listed for {date} is a "
                f"price list for that date, such as {links[0].get_text(strip=True)!r}"
            )
        if bad:
            logger.warning(f"Robin: {bad} file names with an unexpected format")
        if other_day:
            logger.warning(
                f"Robin: {other_day} files for other dates listed for {date}"
            )
        return files

    def iter_stores(self, date: datetime.date) -> Generator[Store, None, None]:
        files = self.get_files(date)
        if not files:
            logger.info(f"No Robin price list for {date}")
            return

        empty = []
        for address, url in sorted(files.items()):
            code = STORE_NUMBERS.get(address)
            if code is None:
                logger.warning(
                    f"Unknown Robin price list {address!r}, skipped: add it to "
                    "STORE_NUMBERS in crawler/store/robin.py and to "
                    "enrichment/stores.csv"
                )
                continue

            try:
                content = self.fetch_text(url, encodings=["utf-8-sig"])
                products = self.parse_csv(content, delimiter=";")
            except CrawlerBlocked:
                raise
            except Exception as e:
                logger.error(f"Error processing Robin {code}: {e}", exc_info=True)
                continue

            if not products:
                empty.append(code)
                continue

            store = self.get_mapped_store(code, f"Robin {code}")
            store.items = products
            yield store

        if empty:
            logger.info(
                f"Robin: empty price list for {date} in {len(empty)} store(s): "
                f"{', '.join(empty)}"
            )

    def fix_product_data(self, data: dict) -> dict:
        # "1" is not a brand (243 codes, mostly cigarettes)
        if data["brand"] == "1":
            data["brand"] = ""

        on_special = data.pop("on_special", None)
        data = super().fix_product_data(data)

        # One price column plus a DA/NE flag: on sale rows the published price
        # is the sale price, and the regular price is not published.
        if on_special:
            data["special_price"] = data["price"]

        return data


if __name__ == "__main__":
    logging.basicConfig(level=logging.DEBUG)
    crawler = RobinCrawler()
    stores = crawler.get_all_products(datetime.date.today())
    print(stores[0])
    print(stores[0].items[0])
