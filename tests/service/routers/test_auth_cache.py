import asyncio
from datetime import datetime

from service.config import settings
from service.db.models import User


class FakeDb:
    """Knows one valid key; every other key is unknown."""

    def __init__(self, valid_key: str, user: User):
        self.valid_key = valid_key
        self.user = user
        self.lookups = 0

    async def get_user_by_api_key(self, api_key: str) -> User | None:
        self.lookups += 1
        return self.user if api_key == self.valid_key else None


def test_cache_cleanup_keeps_valid_keys(monkeypatch):
    user = User(
        id=1,
        name="valid user",
        api_key="valid-key",
        is_active=True,
        created_at=datetime(2026, 1, 1),
    )
    db = FakeDb("valid-key", user)
    monkeypatch.setattr(settings, "_db", db)

    from service.routers import auth

    monkeypatch.setattr(auth, "db", db)
    monkeypatch.setattr(auth, "_auth_cache", {})
    monkeypatch.setattr(auth, "CACHE_MAX_SIZE", 50)

    assert asyncio.run(auth._lookup_user_by_token("valid-key")) is user

    for i in range(60):
        assert asyncio.run(auth._lookup_user_by_token(f"unknown-{i}")) is None

    lookups_before = db.lookups
    assert asyncio.run(auth._lookup_user_by_token("valid-key")) is user
    assert db.lookups == lookups_before, "valid key was evicted and hit the database"
    assert len(auth._auth_cache) <= auth.CACHE_MAX_SIZE, "cleanup did not run"
