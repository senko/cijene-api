#!/usr/bin/env python3
import argparse
import asyncio
import logging
import sys
import zipfile
from csv import DictReader
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
from typing import Any, Dict, List

from common.barcodes import normalize_barcode
from service.config import settings
from service.db.models import Chain, ChainProduct, Price, Store
from service.db.stats import compute_stats

logger = logging.getLogger("importer")

db = settings.get_db()

# products.ean is VARCHAR(50)
MAX_BARCODE_LENGTH = 50


@dataclass(frozen=True, slots=True, kw_only=True)
class ImportedChain:
    id: int
    n_new_prices: int
    # In the database for the date, with the new ones
    n_prices: int


async def read_csv(file_path: Path) -> List[Dict[str, str]]:
    """
    Read a CSV file and return a list of dictionaries.

    Args:
        file_path: Path to the CSV file.

    Returns:
        List of dictionaries where each dictionary represents a row in the CSV.
    """
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            reader = DictReader(f)
            return [row for row in reader]
    except Exception as e:
        logger.error(f"Error reading {file_path}: {e}")
        return []


async def process_stores(stores_path: Path, chain_id: int) -> dict[str, int]:
    """
    Process stores CSV and import to database.

    Args:
        stores_path: Path to the stores CSV file.
        chain_id: ID of the chain to which these stores belong.

    Returns:
        A dictionary mapping store codes to their database IDs.
    """
    logger.debug(f"Importing stores from {stores_path}")

    stores_data = await read_csv(stores_path)
    store_map = {}

    for store_row in stores_data:
        store = Store(
            chain_id=chain_id,
            code=store_row["store_id"],
            type=store_row.get("type"),
            address=store_row.get("address"),
            city=store_row.get("city"),
            zipcode=store_row.get("zipcode"),
        )

        store_id = await db.add_store(store)
        store_map[store.code] = store_id

    logger.debug(f"Processed {len(stores_data)} stores")
    return store_map


async def process_products(
    products_path: Path,
    chain_id: int,
    chain_code: str,
    barcodes: dict[str, int],
) -> Dict[str, int]:
    """
    Process products CSV and import to database.

    As a side effect, this function will also add any newly
    created EAN codes to the provided `barcodes` dictionary.

    Args:
        products_path: Path to the products CSV file.
        chain_id: ID of the chain to which these products belong.
        chain_code: Code of the retail chain.
        barcodes: Dictionary mapping EAN codes to global product IDs.

    Returns:
        A dictionary mapping product codes to their database IDs for the chain.
    """
    logger.debug(f"Processing products from {products_path}")

    products_data = await read_csv(products_path)
    chain_product_map = await db.get_chain_product_map(chain_id)

    # Ideally the CSV would already have valid barcodes, but some older
    # archives contain invalid ones so we need to clean them up.
    def clean_barcode(data: dict[str, Any]) -> dict:
        barcode = data.get("barcode", "").strip()

        if ":" in barcode:
            return data

        if len(barcode) >= 8 and barcode.isdigit():
            # Canonicalize real EANs (strip leading zeros) so zero-padded and
            # bare variants of the same GTIN map to one global product.
            data["barcode"] = normalize_barcode(barcode)
            return data

        product_id = data.get("product_id", "")
        if not product_id:
            logger.warning(f"Product has no barcode: {data}")
            return data

        # Construct a chain-specific barcode
        data["barcode"] = f"{chain_code}:{product_id}"
        return data

    new_products = [
        clean_barcode(p)
        for p in products_data
        if p["product_id"] not in chain_product_map
    ]
    new_products = [p for p in new_products if len(p["barcode"]) <= MAX_BARCODE_LENGTH]

    if not new_products:
        return chain_product_map

    logger.debug(
        f"Found {len(new_products)} new products out of {len(products_data)} total"
    )

    n_new_barcodes = 0
    for product in new_products:
        barcode = product["barcode"]
        if barcode in barcodes:
            continue

        global_product_id = await db.add_ean(barcode)
        barcodes[barcode] = global_product_id
        n_new_barcodes += 1

    if n_new_barcodes:
        logger.debug(f"Added {n_new_barcodes} new barcodes to global products")

    products_to_create = []
    for product in new_products:
        barcode = product["barcode"]
        code = product["product_id"]
        global_product_id = barcodes[barcode]

        products_to_create.append(
            ChainProduct(
                chain_id=chain_id,
                product_id=global_product_id,
                code=code,
                name=product["name"],
                brand=(product["brand"] or "").strip() or None,
                category=(product["category"] or "").strip() or None,
                unit=(product["unit"] or "").strip() or None,
                quantity=(product["quantity"] or "").strip() or None,
            )
        )

    n_inserts = await db.add_many_chain_products(products_to_create)
    if n_inserts != len(new_products):
        logger.warning(
            f"Expected to insert {len(new_products)} products, but inserted {n_inserts}."
        )
    logger.debug(f"Imported {len(new_products)} new chain products")

    chain_product_map = await db.get_chain_product_map(chain_id)
    return chain_product_map


async def process_prices(
    price_date: date,
    prices_path: Path,
    store_map: dict[str, int],
    chain_product_map: dict[str, int],
    stored: dict[int, set[int]],
) -> int:
    """
    Process prices CSV and import to database.

    Args:
        price_date: The date for which the prices are valid.
        prices_path: Path to the prices CSV file.
        store_map: Dictionary mapping store codes to their database IDs.
        chain_product_map: Dictionary mapping product codes to their database IDs.
        stored: The prices to skip, because the database already has them:
            store IDs per chain product ID.

    Returns:
        The number of prices successfully inserted into the database.
    """
    logger.debug(f"Reading prices from {prices_path}")

    prices_to_create = []

    def clean_price(value: str) -> Decimal | None:
        if value is None:
            return None
        value = value.strip()
        if value == "":
            return None
        dval = Decimal(value)
        if dval == 0:
            return None
        return dval

    def clean_date(value: str | None) -> date | None:
        value = (value or "").strip()
        return date.fromisoformat(value) if value else None

    # Row by row, because a list of all rows needs about 1 GB for a large chain
    with open(prices_path, "r", encoding="utf-8") as f:
        for price_row in DictReader(f):
            store_id = store_map[price_row["store_id"]]
            product_id = chain_product_map.get(price_row["product_id"])
            if product_id is None:
                # Price for a product that wasn't added, perhaps because the
                # barcode is invalid
                logger.warning(
                    f"Skipping price for unknown product {price_row['product_id']}"
                )
                continue

            if store_id in stored.get(product_id, ()):
                continue

            prices_to_create.append(
                Price(
                    chain_product_id=product_id,
                    store_id=store_id,
                    price_date=price_date,
                    regular_price=Decimal(price_row["price"]),
                    special_price=clean_price(price_row.get("special_price") or ""),
                    unit_price=clean_price(price_row["unit_price"]),
                    best_price_30=clean_price(price_row["best_price_30"]),
                    anchor_price=clean_price(price_row["anchor_price"]),
                    # Added to the archive later, so older archives don't have them
                    available={"1": True, "0": False}.get(
                        (price_row.get("available") or "").strip()
                    ),
                    special_sale_type=(price_row.get("special_sale_type") or "").strip()
                    or None,
                    anchor_price_date=clean_date(price_row.get("anchor_price_date")),
                )
            )

    if not prices_to_create:
        return 0

    logger.debug(f"Importing {len(prices_to_create)} prices")
    n_inserted = await db.add_many_prices(prices_to_create)
    return n_inserted


async def process_chain(
    price_date: date,
    chain_dir: Path,
    barcodes: dict[str, int],
) -> ImportedChain | None:
    """
    Process a single retail chain and import its data.

    The expected directory structure and CSV columns are documented in
    `crawler/store/archive_info.txt`.

    Note: updates the `barcodes` dictionary with any new EAN codes found
    (see the `process_products` function).

    Args:
        price_date: The date for which the prices are valid.
        chain_dir: Path to the directory containing the chain's CSV files.
        barcodes: Dictionary mapping EAN codes to global product IDs.

    Returns:
        The chain and its price counts, or None if a CSV file is missing.
    """
    code = chain_dir.name

    stores_path = chain_dir / "stores.csv"
    if not stores_path.exists():
        logger.warning(f"No stores.csv found for chain {code}")
        return None

    products_path = chain_dir / "products.csv"
    if not products_path.exists():
        logger.warning(f"No products.csv found for chain {code}")
        return None

    prices_path = chain_dir / "prices.csv"
    if not prices_path.exists():
        logger.warning(f"No prices.csv found for chain {code}")
        return None

    logger.debug(f"Processing chain: {code}")

    chain = Chain(code=code)
    chain_id = await db.add_chain(chain)

    store_map = await process_stores(stores_path, chain_id)
    chain_product_map = await process_products(products_path, chain_id, code, barcodes)

    stored = await db.get_product_stores(chain_id, price_date)
    n_stored = sum(len(store_ids) for store_ids in stored.values())
    n_new_prices = await process_prices(
        price_date,
        prices_path,
        store_map,
        chain_product_map,
        stored,
    )

    logger.info(f"Imported {n_new_prices} new prices for {code}")
    return ImportedChain(
        id=chain_id,
        n_new_prices=n_new_prices,
        n_prices=n_stored + n_new_prices,
    )


async def chains_without_current_stats(
    imported: list[ImportedChain], price_date: date
) -> list[int]:
    """
    Find the chains that need new stats.

    Returns:
        IDs of the chains that got new prices, or whose stats don't match the
        number of their prices in the database.
    """
    counts = await db.get_price_counts(price_date)
    return [
        chain.id
        for chain in imported
        if chain.n_new_prices or chain.n_prices != counts.get(chain.id, 0)
    ]


async def import_archive(
    path: Path, compute_stats_flag: bool = True, chains: list[str] | None = None
) -> list[str]:
    """
    Import data from the chain directories in the given zip archive.

    Args:
        path: Path to the zip archive.
        compute_stats_flag: Whether to compute the stats after the import.
        chains: Codes of the chains to import (default: all).

    Returns:
        Codes of the chains that failed to import.
    """
    try:
        price_date = datetime.strptime(path.stem, "%Y-%m-%d")
    except ValueError:
        logger.error(f"`{path.stem}` is not a valid date in YYYY-MM-DD format")
        return []

    with TemporaryDirectory() as temp_dir:
        logger.debug(f"Extracting archive {path} to {temp_dir}")
        with zipfile.ZipFile(path, "r") as zip_ref:
            zip_ref.extractall(temp_dir)
        return await _import(Path(temp_dir), price_date, compute_stats_flag, chains)


async def import_directory(
    path: Path, compute_stats_flag: bool = True, chains: list[str] | None = None
) -> list[str]:
    """
    Import data from the chain directories in the given directory.

    Args:
        path: Path to the directory.
        compute_stats_flag: Whether to compute the stats after the import.
        chains: Codes of the chains to import (default: all).

    Returns:
        Codes of the chains that failed to import.
    """
    if not path.is_dir():
        logger.error(f"`{path}` does not exist or is not a directory")
        return []

    try:
        price_date = datetime.strptime(path.name, "%Y-%m-%d")
    except ValueError:
        logger.error(
            f"Directory `{path.name}` is not a valid date in YYYY-MM-DD format"
        )
        return []

    return await _import(path, price_date, compute_stats_flag, chains)


async def _import(
    path: Path,
    price_date: datetime,
    compute_stats_flag: bool = True,
    chains: list[str] | None = None,
) -> list[str]:
    """
    Import the chain directories in `path`, then compute the stats.

    With `chains`, only those chains are imported, and one without a directory
    counts as failed. The stats cover only the imported chains that need them
    (see `chains_without_current_stats`).

    A chain that fails is logged and skipped, so that it does not stop the
    other chains and the stats.

    Returns:
        Codes of the chains that failed to import.
    """
    chain_dirs = [d.resolve() for d in path.iterdir() if d.is_dir()]
    if not chain_dirs:
        logger.warning(f"No chain directories found in {path}")
        return []

    missing = []
    if chains:
        missing = sorted(set(chains) - {d.name for d in chain_dirs})
        if missing:
            logger.error(f"No data in {path} for: {', '.join(missing)}")
        chain_dirs = [d for d in chain_dirs if d.name in chains]
        if not chain_dirs:
            return missing

    logger.debug(f"Importing {len(chain_dirs)} chains from {path}")

    t0 = time()

    barcodes = await db.get_product_barcodes()
    imported: list[ImportedChain] = []
    failed = []
    for chain_dir in chain_dirs:
        try:
            chain = await process_chain(price_date, chain_dir, barcodes)
        except Exception:
            logger.exception(f"Failed to import chain {chain_dir.name}")
            failed.append(chain_dir.name)
        else:
            if chain is not None:
                imported.append(chain)

    dt = int(time() - t0)
    logger.info(f"Imported {len(imported)} chains in {dt} seconds")
    if failed:
        logger.error(f"Failed to import {len(failed)} chain(s): {', '.join(failed)}")

    if not compute_stats_flag:
        logger.debug(f"Skipping statistics computation for {price_date:%Y-%m-%d}")
    elif chain_ids := await chains_without_current_stats(imported, price_date):
        await compute_stats(price_date, chain_ids)
    elif imported:
        logger.info(f"Statistics for {price_date:%Y-%m-%d} are up to date")

    return missing + failed


async def main() -> int:
    """
    Import price data from directories or zip archives.

    This script expects the directories to be named in the format YYYY-MM-DD,
    containing subdirectories for each retail chain. Each chain directory
    should contain CSV files named `stores.csv`, `products.csv`, and `prices.csv`.
    The CSV files should follow the structure documented in
    `crawler/store/archive_info.txt`.

    Zip archives should be named YYYY-MM-DD.zip and contain the same resources
    as directories described above.

    Database connection settings are loaded from the service configuration, see
    `service/config.py` for details.

    A chain that fails to import is logged and skipped; the other chains and
    the stats are still imported, and the exit status is 1.
    """
    parser = argparse.ArgumentParser(
        description=main.__doc__,
        formatter_class=argparse.RawTextHelpFormatter,
    )
    parser.add_argument(
        "paths",
        type=Path,
        help="One or more directories or zip archives containing price data",
        nargs="+",
    )
    parser.add_argument(
        "-c",
        "--chain",
        help="Comma-separated chains to import (default: all)",
    )
    parser.add_argument(
        "-s",
        "--skip-stats",
        action="store_true",
        help="Skip computing chain stats",
    )
    parser.add_argument(
        "-d",
        "--debug",
        action="store_true",
        help="Enable debug logging",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s:%(name)s:%(levelname)s:%(message)s",
    )

    compute_stats_flag = not args.skip_stats

    chains = [chain.strip() for chain in (args.chain or "").split(",") if chain.strip()]

    await db.connect()

    failed = []
    try:
        await db.create_tables()

        for path in args.paths:
            if path.is_dir():
                failed += await import_directory(path, compute_stats_flag, chains)
            elif path.suffix.lower() == ".zip":
                failed += await import_archive(path, compute_stats_flag, chains)
            else:
                logger.error(f"Path `{path}` is neither a directory nor a zip archive.")
    finally:
        await db.close()

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
