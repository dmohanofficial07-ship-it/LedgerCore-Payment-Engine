"""Create a small, idempotent chart of example USD accounts."""

import asyncio

from sqlalchemy.dialects.postgresql import insert as pg_insert

from ledgercore.config import Settings
from ledgercore.db.models import Account
from ledgercore.db.session import create_database
from ledgercore.observability.logging import configure_logging

SEED_ACCOUNTS = (
    ("cash:clearing:usd", "USD clearing cash", "USD"),
    ("customer:payable:usd", "USD customer payable", "USD"),
    ("fees:revenue:usd", "USD fee revenue", "USD"),
)


async def seed() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    engine, session_factory = create_database(settings)
    try:
        async with session_factory() as session, session.begin():
            await session.execute(
                pg_insert(Account)
                .values(
                    [
                        {"code": code, "name": name, "currency": currency, "is_active": True}
                        for code, name, currency in SEED_ACCOUNTS
                    ]
                )
                .on_conflict_do_nothing(index_elements=[Account.code])
            )
    finally:
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(seed())

