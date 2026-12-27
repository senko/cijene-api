from abc import ABC, abstractmethod
from datetime import date
from typing import Any

from .models import (
    Chain,
    ChainProduct,
    ChainProductWithId,
    ChainStats,
    ChainWithId,
    Price,
    Product,
    ProductWithId,
    Store,
    StorePrice,
    StoreWithId,
    User,
)


class Database(ABC):
    """Base abstract class for database implementations."""

    @abstractmethod
    async def connect(self) -> None:
        """Initialize the database connection."""
        pass

    @abstractmethod
    async def create_tables(self) -> None:
        """Create all necessary tables and indices if they don't exist."""
        pass

    @abstractmethod
    async def close(self) -> None:
        """Close all database connections."""
        pass

    @abstractmethod
    async def add_chain(self, chain: Chain) -> int:
        """
        Add a new chain or get existing one and return its ID.

        Args:
            chain: Chain object containing code.

        Returns:
            The database ID of the created or existing chain.
        """
        pass

    @abstractmethod
    async def list_chains(self) -> list[ChainWithId]:
        """
        List all chains in the database.

        Returns:
            A list of Chain objects representing all chains.
        """
        pass

    @abstractmethod
    async def list_latest_chain_stats(self) -> list[ChainStats]:
        """
        Returns the latest available chain stats for each chain.

        Returns:
            A list of ChainStats objects.
        """
        pass

    @abstractmethod
    async def add_store(self, store: Store) -> int:
        """
        Add a new store or update existing one and return its ID.

        Args:
            store: Store object containing chain_id, code, type,
                address, city, and zipcode.

        Returns:
            The database ID of the created or updated store.
        """
        pass

    @abstractmethod
    async def update_store(
        self,
        chain_id: int,
        store_code: str,
        *,
        address: str | None = None,
        city: str | None = None,
        zipcode: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        phone: str | None = None,
    ) -> bool:
        """
        Update store information by chain_id and store code.

        Args:
            chain_id: The ID of the chain.
            store_code: The code of the store.
            address: New address (optional).
            city: New city (optional).
            zipcode: New zipcode (optional).
            lat: New latitude (optional).
            lon: New longitude (optional).
            phone: New phone (optional).

        Returns:
            True if the store was updated, False if not found.
        """
        pass

    @abstractmethod
    async def list_stores(self, chain_code: str) -> list[StoreWithId]:
        """
        List all stores for a particular chain.

        Args:
            chain_code: The code of the chain to list stores for.

        Returns:
            A list of Store objects representing chain stores.
        """
        pass

    @abstractmethod
    async def filter_stores(
        self,
        chain_codes: list[str] | None = None,
        city: str | None = None,
        address: str | None = None,
        lat: float | None = None,
        lon: float | None = None,
        d: float = 10.0,
    ) -> list[StoreWithId]:
        """
        Filter stores by chain codes, city, address, and/or geolocation.

        Args:
            chain_codes: List of chain codes to filter by (optional).
            city: City name for case-insensitive substring match (optional).
            address: Address for case-insensitive substring match (optional).
            lat: Latitude coordinate for geolocation search (optional).
            lon: Longitude coordinate for geolocation search (optional).
            d: Distance in kilometers for geolocation search (default: 10.0).

        Returns:
            A list of StoreWithId objects matching the filters.

        Raises:
            ValueError: If only one of lat/lon is provided.
        """
        pass

    @abstractmethod
    async def get_product_barcodes(self) -> dict[str, int]:
        """
        Get all product barcodes (EANs).

        Returns:
            A dictionary mapping EANs to product IDs.
        """
        pass

    @abstractmethod
    async def get_chain_product_map(self, chain_id: int) -> dict[str, int]:
        """
        Get a mapping from chain product codes to database IDs.

        Args:
            chain_id: The ID of the chain to fetch products for.

        Returns:
            A dictionary mapping product codes to product IDs in the database.
        """

    @abstractmethod
    async def add_ean(self, ean: str) -> int:
        """
        Add empty product with only EAN.

        Args:
            ean: The EAN code to add.

        Returns:
            The ID of the created product.
        """
        pass

    @abstractmethod
    async def get_products_by_ean(self, ean: list[str]) -> list[ProductWithId]:
        """
        Get products by their EAN codes.

        Args:
            ean: The EAN codes to search for.

        Returns:
            A list of Product objects matching the EAN codes.
        """
        pass

    @abstractmethod
    async def update_product(self, product: "Product") -> bool:
        """
        Update product information by EAN code.

        Args:
            product: Product object containing the EAN and fields to update.
                    Only non-None fields will be updated in the database.

        Returns:
            True if the product was updated, False if not found.
        """
        pass

    @abstractmethod
    async def get_chain_products_for_product(
        self,
        product_ids: list[int],
        chain_ids: list[int] | None = None,
    ) -> list[ChainProductWithId]:
        """
        Get all chain products for specified product IDs.

        Args:
            product_ids: The IDs of the products to search for.
            chain_ids: Optional list of chain IDs to filter by.

        Returns:
            A list of ChainProduct objects associated with the products.
        """
        pass

    @abstractmethod
    async def search_products(
        self,
        query: str,
        limit: int = 20,
        chain_ids: list[int] | None = None,
        date: date | None = None,
    ) -> list[ProductWithId]:
        """
        Search for products by substring match on name and brand.

        Matching is case- and diacritic-insensitive. Only products with
        price data on the effective date (each chain's latest data on or
        before the requested date) are matched, so discontinued products
        don't take up result slots.

        Args:
            query: The search query string.
            limit: Maximum number of results to return.
            chain_ids: Optional list of chain IDs to filter by; the filter
                is applied before the limit.
            date: Date for price availability, defaults to today.

        Returns:
            A list of products matching the search query,
            ordered by relevance.
        """
        pass

    @abstractmethod
    async def fuzzy_search_products(
        self,
        query: str,
        limit: int = 20,
        chain_ids: list[int] | None = None,
        date: date | None = None,
    ) -> list[ProductWithId]:
        """
        Search for products by name using fuzzy matching (trigrams).

        Only products with price data on the effective date are matched,
        same as in search_products().

        Args:
            query: The search query string.
            limit: Maximum number of results to return.
            chain_ids: Optional list of chain IDs to filter by; the filter
                is applied before the limit.
            date: Date for price availability, defaults to today.

        Returns:
            A list of products matching the search query,
            ordered by similarity score.
        """
        pass

    @abstractmethod
    async def get_product_stores(
        self, chain_id: int, date: date
    ) -> dict[int, set[int]]:
        """
        Get the stores that have a price for each product of a chain.

        Args:
            chain_id: The ID of the chain.
            date: The date of the prices.

        Returns:
            A dictionary mapping chain product IDs to the IDs of the stores
            that have a price for the date. Products with no prices for the
            date are not included.
        """
        pass

    @abstractmethod
    async def add_many_prices(self, prices: list[Price]) -> int:
        """
        Add multiple prices in a batch operation.

        Prices that already exist will be skipped without update.

        Args:
            prices: List of Price objects to add.

        Returns:
            The number of prices newly added.
        """
        pass

    @abstractmethod
    async def add_many_chain_products(
        self,
        chain_products: list[ChainProduct],
    ) -> int:
        """
        Add multiple chain products in a batch operation.

        Chain products that already exist will be skipped without
        update.

        Args:
            chain_products: List of ChainProduct objects to add.

        Returns:
            The number of chain products newly added.
        """
        pass

    @abstractmethod
    async def get_price_counts(self, date: date) -> dict[int, int]:
        """
        Get the number of prices per chain from the stored chain stats.

        Args:
            date: The date of the stats.

        Returns:
            A dictionary mapping chain IDs to price counts. Chains with no
            stats for the date are not included.
        """
        pass

    @abstractmethod
    async def compute_chain_prices(
        self, date: date, chain_ids: list[int] | None = None
    ) -> None:
        """
        Compute chain prices for a specific date.

        This method computes min/avg/max prices for all products in all stores
        for a given chain and date, and stores them in a separate table.
        Prices of items marked as unavailable are left out.

        Args:
            date: The date for which to compute prices.
            chain_ids: Compute only these chains. None means all chains, an
                empty list means none.
        """
        pass

    @abstractmethod
    async def compute_chain_stats(
        self, date: date, chain_ids: list[int] | None = None
    ) -> None:
        """
        Compute chain statistics and populate chain_stats for a given date.

        Args:
            date: The date for which to compute stats.
            chain_ids: Compute only these chains. None means all chains, an
                empty list means none.
        """
        pass

    @abstractmethod
    async def count_prices_before(self, before: date) -> dict[date, int]:
        """
        Count the price rows that delete_prices_before() would delete.

        Args:
            before: Count rows with a price date before this date.

        Returns:
            Number of rows per price date, oldest first. Dates with no rows
            to delete are not included.
        """
        pass

    @abstractmethod
    async def delete_prices_before(self, before: date) -> dict[date, int]:
        """
        Delete the price rows with a price date before the given date.

        The rows of each chain's latest data date stay, also when that date
        is before the given date, so the API still shows chains that stopped
        publishing data. Computed chain prices and chain stats stay.

        Each date is deleted in a separate transaction. An interrupted run
        keeps the dates it finished, and the next run continues from there.
        After the delete, storage maintenance runs so that the database can
        use the space again. This can take several minutes.

        Args:
            before: Delete rows with a price date before this date.

        Returns:
            Number of deleted rows per price date, oldest first. Dates with
            no deleted rows are not included.
        """
        pass

    @abstractmethod
    async def get_product_prices(
        self,
        product_ids: list[int],
        date: date,
    ) -> list[dict[str, Any]]:
        """
        Get computed chain prices across all chains for specified products
        on a given date. If there are no prices for a product on that date,
        return the latest available prices for that product.

        Shape of the returned dictionaries is:
        {
            "chain": str,
            "product_id": int,
            "min_price": Decimal,
            "max_price": Decimal,
            "avg_price": Decimal
        }

        Args:
            product_ids: The IDs of the products to search for.
            date: The date for which to fetch prices.

        Returns:
            Information for the specified products and date.
        """
        pass

    @abstractmethod
    async def get_product_store_prices(
        self,
        product_ids: list[int],
        store_ids: list[int] | None = None,
        include_unavailable: bool = False,
    ) -> list[StorePrice]:
        """
        For given products return latest available prices per store.

        Args:
            product_ids: The IDs of the products to fetch
            store_ids: Optional list of store IDs to filter by.
            include_unavailable: Also return prices of items marked as
                unavailable. Items without availability info are always
                returned.

        Returns:
            A list of StorePrice objects
        """
        pass

    @abstractmethod
    async def get_user_by_api_key(self, api_key: str) -> User | None:
        """
        Get active user by API key.

        Args:
            api_key: The API key to search for.

        Returns:
            User object if found and active, None otherwise.
        """
        pass

    @staticmethod
    def from_url(url: str, **kwargs: Any) -> "Database":
        """
        Get the database instance based on the configured settings.

        Returns:
            An instance of the Database subclass based on the DSN.

        Raises:
            ValueError: If the database type is not supported.
        """

        from service.db.psql import PostgresDatabase

        if url.startswith("postgresql"):
            return PostgresDatabase(
                dsn=url,
                **kwargs,
            )
        else:
            raise ValueError(f"Unsupported database: {url}")
