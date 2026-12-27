import asyncio
import importlib
from datetime import date, datetime
from decimal import Decimal

import pytest

# "import" is a keyword, so the module can't be imported with a statement
importer = importlib.import_module("service.db.import")

OLD_HEADER = (
    "store_id,product_id,price,unit_price,best_price_30,anchor_price,special_price"
)
NEW_HEADER = OLD_HEADER + ",available,special_sale_type,anchor_price_date"

CHAIN_IDS = {"konzum": 1, "spar": 2, "zoocity": 3}


class _FakeDatabase:
    def __init__(self):
        self.prices = []
        self.eans = []
        self.chain_products = []
        self.product_stores = {}
        self.price_counts = {}

    async def add_chain(self, chain):
        return CHAIN_IDS[chain.code]

    async def add_store(self, store):
        return {"S1": 10, "S2": 11}[store.code]

    async def get_product_stores(self, chain_id, date):
        return self.product_stores

    async def get_price_counts(self, date):
        return self.price_counts

    async def add_many_prices(self, prices):
        self.prices.extend(prices)
        return len(prices)

    async def get_product_barcodes(self):
        return {}

    async def get_chain_product_map(self, chain_id):
        return {p.code: i for i, p in enumerate(self.chain_products, 1)}

    async def add_ean(self, ean):
        self.eans.append(ean)
        return len(self.eans)

    async def add_many_chain_products(self, products):
        self.chain_products.extend(products)
        return len(products)


@pytest.fixture
def db(monkeypatch):
    fake = _FakeDatabase()
    monkeypatch.setattr(importer, "db", fake)
    return fake


def _import(tmp_path, *lines, stored=None):
    path = tmp_path / "prices.csv"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return asyncio.run(
        importer.process_prices(
            date(2026, 11, 17),
            path,
            store_map={"S1": 10, "S2": 11},
            chain_product_map={"P1": 20, "P2": 21, "P3": 22},
            stored=stored or {},
        )
    )


def test_new_columns_are_imported(db, tmp_path):
    _import(
        tmp_path,
        NEW_HEADER,
        "S1,P1,1.29,1.29,,1.19,0.99,1,Akcija,2025-05-02",
        "S1,P2,2.49,2.49,,,,0,,",
        "S1,P3,3.99,3.99,,,,,,",
    )

    p1, p2, p3 = db.prices
    assert (p1.available, p1.special_sale_type, p1.anchor_price_date) == (
        True,
        "Akcija",
        date(2025, 5, 2),
    )
    assert p1.anchor_price == Decimal("1.19")
    assert (p2.available, p2.special_sale_type, p2.anchor_price_date) == (
        False,
        None,
        None,
    )
    assert (p3.available, p3.special_sale_type, p3.anchor_price_date) == (
        None,
        None,
        None,
    )


def test_archives_without_new_columns_still_import(db, tmp_path):
    _import(tmp_path, OLD_HEADER, "S1,P1,1.29,1.29,,1.19,0.99")

    [price] = db.prices
    assert price.special_price == Decimal("0.99")
    assert (price.available, price.special_sale_type, price.anchor_price_date) == (
        None,
        None,
        None,
    )


def test_stored_prices_are_skipped(db, tmp_path):
    n_inserted = _import(
        tmp_path,
        OLD_HEADER,
        "S1,P1,1.29,1.29,,,",
        "S2,P1,1.39,1.39,,,",
        "S1,P2,2.49,2.49,,,",
        stored={20: {10}},
    )

    assert n_inserted == 2
    assert [(p.store_id, p.chain_product_id) for p in db.prices] == [(11, 20), (10, 21)]


def test_nothing_is_inserted_if_all_prices_are_stored(db, tmp_path, monkeypatch):
    async def add_many_prices(prices):
        raise AssertionError("add_many_prices() was called")

    monkeypatch.setattr(db, "add_many_prices", add_many_prices)

    n_inserted = _import(
        tmp_path,
        OLD_HEADER,
        "S1,P1,1.29,1.29,,,",
        "S2,P1,1.39,1.39,,,",
        stored={20: {10, 11}},
    )

    assert n_inserted == 0


def test_duplicate_new_prices_keep_the_file_order(db, tmp_path):
    # The database keeps the first one
    _import(tmp_path, OLD_HEADER, "S1,P1,1.29,1.29,,,", "S1,P1,1.19,1.19,,,")

    assert [p.regular_price for p in db.prices] == [Decimal("1.29"), Decimal("1.19")]


def test_price_of_an_unknown_product_is_skipped(db, tmp_path, caplog):
    _import(tmp_path, OLD_HEADER, "S1,P9,1.29,1.29,,,", "S1,P1,1.29,1.29,,,")

    assert [p.chain_product_id for p in db.prices] == [20]
    assert "Skipping price for unknown product P9" in caplog.text


def test_product_with_a_too_long_barcode_is_skipped(db, tmp_path):
    # ZooCity, 2026-11-26: the product name in the code column, no barcode
    name = "Hunter oprsnica za pse Aalborg Mixed tamnosmeđa/siva"
    path = tmp_path / "products.csv"
    path.write_text(
        "product_id,barcode,name,brand,category,unit,quantity\n"
        "10045,3182550728102,Royal Canin Chihuahua,,,KG,\n"
        f"{name},zoocity:{name},{name},Hunter,,,\n",
        encoding="utf-8",
    )

    product_map = asyncio.run(importer.process_products(path, 1, "zoocity", {}))

    assert list(product_map) == ["10045"]
    assert db.eans == ["3182550728102"]


@pytest.fixture
def stats(monkeypatch):
    """The arguments of each compute_stats() call."""
    calls = []

    async def compute_stats(price_date, chain_ids):
        calls.append((price_date, sorted(chain_ids)))

    monkeypatch.setattr(importer, "compute_stats", compute_stats)
    return calls


def _fake_process_chain(monkeypatch, failing=(), n_new_prices=5):
    async def process_chain(price_date, chain_dir, barcodes):
        if chain_dir.name in failing:
            raise ValueError("value too long")
        return importer.ImportedChain(
            id=CHAIN_IDS[chain_dir.name], n_new_prices=n_new_prices, n_prices=5
        )

    monkeypatch.setattr(importer, "process_chain", process_chain)


def _import_chains(tmp_path, **kwargs):
    for code in CHAIN_IDS:
        (tmp_path / code).mkdir()
    return asyncio.run(importer._import(tmp_path, datetime(2026, 11, 26), **kwargs))


def test_a_failing_chain_does_not_stop_the_import(db, stats, tmp_path, monkeypatch):
    _fake_process_chain(monkeypatch, failing=["zoocity"])

    failed = _import_chains(tmp_path)

    assert failed == ["zoocity"]
    assert stats == [(datetime(2026, 11, 26), [1, 2])]


def test_stats_cover_only_the_selected_chains(db, stats, tmp_path, monkeypatch):
    _fake_process_chain(monkeypatch)

    failed = _import_chains(tmp_path, chains=["spar"])

    assert failed == []
    assert stats == [(datetime(2026, 11, 26), [2])]


def test_no_stats_if_all_chains_fail(db, stats, tmp_path, monkeypatch):
    _fake_process_chain(monkeypatch, failing=CHAIN_IDS)

    failed = _import_chains(tmp_path)

    assert sorted(failed) == ["konzum", "spar", "zoocity"]
    assert stats == []


def test_no_stats_if_they_are_up_to_date(db, stats, tmp_path, monkeypatch, caplog):
    _fake_process_chain(monkeypatch, n_new_prices=0)
    db.price_counts = {chain_id: 5 for chain_id in CHAIN_IDS.values()}

    with caplog.at_level("INFO"):
        failed = _import_chains(tmp_path)

    assert failed == []
    assert stats == []
    assert "Statistics for 2026-11-26 are up to date" in caplog.text


@pytest.mark.parametrize(
    ("n_new_prices", "n_prices", "price_counts", "needs_stats"),
    [
        pytest.param(2, 5, {1: 5}, True, id="new prices, same count"),
        pytest.param(0, 5, {1: 5}, False, id="same count"),
        pytest.param(0, 5, {1: 4}, True, id="other count"),
        pytest.param(0, 5, {2: 5}, True, id="no stats"),
        pytest.param(0, 0, {}, False, id="no prices, no stats"),
    ],
)
def test_chains_without_current_stats(
    db, n_new_prices, n_prices, price_counts, needs_stats
):
    db.price_counts = price_counts
    chain = importer.ImportedChain(id=1, n_new_prices=n_new_prices, n_prices=n_prices)

    chain_ids = asyncio.run(
        importer.chains_without_current_stats([chain], date(2026, 11, 26))
    )

    assert chain_ids == ([1] if needs_stats else [])


def _write_chain(path, prices=b"S1,P1,1.29,1.29,,,\n"):
    path.mkdir()
    (path / "stores.csv").write_text("store_id\nS1\nS2\n")
    (path / "products.csv").write_text(
        "product_id,barcode,name,brand,category,unit,quantity\n"
        "P1,3182550728102,Mlijeko,,,,\n"
    )
    (path / "prices.csv").write_bytes(OLD_HEADER.encode() + b"\n" + prices)


def test_process_chain_counts_the_stored_and_the_new_prices(db, tmp_path):
    _write_chain(
        tmp_path / "konzum", prices=b"S1,P1,1.29,1.29,,,\nS2,P1,1.39,1.39,,,\n"
    )
    # Store 12 has a price in the database, but not in the file
    db.product_stores = {1: {10, 12}}

    chain = asyncio.run(
        importer.process_chain(date(2026, 11, 26), tmp_path / "konzum", {})
    )

    assert chain == importer.ImportedChain(id=1, n_new_prices=1, n_prices=3)
    assert [p.store_id for p in db.prices] == [11]


def test_a_chain_without_prices_csv_is_not_in_the_stats(db, stats, tmp_path):
    _write_chain(tmp_path / "konzum")
    _write_chain(tmp_path / "spar")
    (tmp_path / "spar" / "prices.csv").unlink()

    failed = asyncio.run(importer._import(tmp_path, datetime(2026, 11, 26)))

    assert failed == []
    assert stats == [(datetime(2026, 11, 26), [CHAIN_IDS["konzum"]])]


def test_an_unreadable_prices_csv_fails_the_chain(db, stats, tmp_path):
    _write_chain(tmp_path / "konzum")
    _write_chain(
        tmp_path / "spar", prices=b"S1,P1,1.29,1.29,,,\nS1,P1,1.29,1.29,,,\xff\n"
    )

    failed = asyncio.run(importer._import(tmp_path, datetime(2026, 11, 26)))

    assert failed == ["spar"]
    assert len(db.prices) == 1
    assert stats == [(datetime(2026, 11, 26), [CHAIN_IDS["konzum"]])]
