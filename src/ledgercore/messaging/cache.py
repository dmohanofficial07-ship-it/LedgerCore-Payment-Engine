"""Redis cache key helpers shared by API and reconciliation worker."""

import logging
from datetime import date
from uuid import UUID

from redis.asyncio import Redis

logger = logging.getLogger(__name__)


def account_balance_key(account_id: UUID) -> str:
    return f"ledgercore:balance:{account_id}"


def settlement_velocity_key(batch_date: date, currency: str) -> str:
    return f"ledgercore:velocity:{batch_date.isoformat()}:{currency}"


async def invalidate_account_balances(redis: Redis, account_ids: list[UUID]) -> None:
    if not account_ids:
        return
    try:
        await redis.delete(*(account_balance_key(account_id) for account_id in account_ids))
    except Exception:
        logger.warning("balance_cache_invalidation_failed", exc_info=True)
