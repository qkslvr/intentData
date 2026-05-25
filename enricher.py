"""
Enricher process — per-chain rate-limited background worker.

Polls for unenriched trades, fetches order metadata from CoW Orderbook API,
and upserts into `orders`, marking trades enriched.
"""
import asyncio
import json
import logging
import time

import aiohttp

import db
from config import (
    build_chains,
    ENRICHER_RATE_LIMIT,
    ENABLE_SOLVER_ATTRIBUTION,
    ChainConfig,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
log = logging.getLogger("enricher")

POLL_INTERVAL = 5.0
MAX_ATTEMPTS = 5
BATCH_SIZE = 50


def _parse_app_code(raw_json: dict) -> str | None:
    full = raw_json.get("fullAppData")
    if not full:
        return None
    try:
        parsed = json.loads(full) if isinstance(full, str) else full
        return parsed.get("appCode") or parsed.get("metadata", {}).get("appCode")
    except Exception:
        return None


async def _fetch_order(session: aiohttp.ClientSession, api_base: str, order_uid: str) -> dict | None:
    url = f"{api_base}/orders/{order_uid}"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 404:
                return None  # Not in API — mark attempted
            if resp.status == 429 or resp.status >= 500:
                raise aiohttp.ClientResponseError(
                    resp.request_info, resp.history, status=resp.status
                )
            resp.raise_for_status()
            return await resp.json()
    except aiohttp.ClientResponseError:
        raise
    except Exception as exc:
        raise RuntimeError(f"fetch failed: {exc}") from exc


async def _fetch_solver(session: aiohttp.ClientSession, api_base: str, order_uid: str) -> str | None:
    url = f"{api_base}/trades?orderUid={order_uid}"
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
            if data:
                return data[0].get("executedSellAmount") and data[0].get("solver")
    except Exception:
        pass
    return None


class RateLimiter:
    """Token-bucket style rate limiter: max_per_sec requests per second."""

    def __init__(self, max_per_sec: float):
        self._min_interval = 1.0 / max_per_sec
        self._last = 0.0

    async def acquire(self) -> None:
        now = asyncio.get_event_loop().time()
        wait = self._min_interval - (now - self._last)
        if wait > 0:
            await asyncio.sleep(wait)
        self._last = asyncio.get_event_loop().time()


async def _enrich_chain(chain: ChainConfig, pool) -> None:
    limiter = RateLimiter(ENRICHER_RATE_LIMIT)
    backoff = 1.0

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        """
                        SELECT DISTINCT order_uid
                        FROM trades
                        WHERE chain_id = $1
                          AND enriched = FALSE
                          AND enrich_attempts < $2
                        LIMIT $3
                        """,
                        chain.chain_id, MAX_ATTEMPTS, BATCH_SIZE,
                    )

                if not rows:
                    await asyncio.sleep(POLL_INTERVAL)
                    continue

                for row in rows:
                    order_uid = row["order_uid"]
                    await limiter.acquire()

                    try:
                        data = await _fetch_order(session, chain.cow_api_base, order_uid)
                    except aiohttp.ClientResponseError as exc:
                        log.warning("[%s] rate limit / server error for %s: status=%d, backing off",
                                    chain.name, order_uid[:14], exc.status)
                        await asyncio.sleep(backoff)
                        backoff = min(backoff * 2, 30.0)
                        # Increment attempt so we don't spin forever
                        async with pool.acquire() as conn:
                            await conn.execute(
                                "UPDATE trades SET enrich_attempts = enrich_attempts + 1,"
                                " last_enrich_at = NOW()"
                                " WHERE chain_id = $1 AND order_uid = $2",
                                chain.chain_id, order_uid,
                            )
                        continue
                    except Exception as exc:
                        log.warning("[%s] unexpected error for %s: %s", chain.name, order_uid[:14], exc)
                        async with pool.acquire() as conn:
                            await conn.execute(
                                "UPDATE trades SET enrich_attempts = enrich_attempts + 1,"
                                " last_enrich_at = NOW()"
                                " WHERE chain_id = $1 AND order_uid = $2",
                                chain.chain_id, order_uid,
                            )
                        continue

                    backoff = 1.0  # reset on success

                    if data is None:
                        # 404 — mark attempted, never enriched
                        async with pool.acquire() as conn:
                            await conn.execute(
                                "UPDATE trades SET enrich_attempts = enrich_attempts + 1,"
                                " last_enrich_at = NOW()"
                                " WHERE chain_id = $1 AND order_uid = $2",
                                chain.chain_id, order_uid,
                            )
                        continue

                    app_code = _parse_app_code(data)

                    solver = None
                    if ENABLE_SOLVER_ATTRIBUTION:
                        solver = await _fetch_solver(session, chain.cow_api_base, order_uid)

                    creation_date = data.get("creationDate")
                    if creation_date:
                        from datetime import datetime
                        try:
                            creation_date = datetime.fromisoformat(
                                creation_date.replace("Z", "+00:00")
                            ).replace(tzinfo=None)
                        except Exception:
                            creation_date = None

                    async with pool.acquire() as conn:
                        await conn.execute(
                            """
                            INSERT INTO orders
                                (chain_id, order_uid, creation_date, valid_to, kind, class,
                                 partially_fillable, signing_scheme, app_data_hash, app_code,
                                 solver, status, sell_token_balance, buy_token_balance, raw_json,
                                 enriched_at)
                            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,NOW())
                            ON CONFLICT (chain_id, order_uid) DO UPDATE SET
                                creation_date    = EXCLUDED.creation_date,
                                valid_to         = EXCLUDED.valid_to,
                                kind             = EXCLUDED.kind,
                                class            = EXCLUDED.class,
                                partially_fillable = EXCLUDED.partially_fillable,
                                signing_scheme   = EXCLUDED.signing_scheme,
                                app_data_hash    = EXCLUDED.app_data_hash,
                                app_code         = EXCLUDED.app_code,
                                solver           = COALESCE(EXCLUDED.solver, orders.solver),
                                status           = EXCLUDED.status,
                                sell_token_balance = EXCLUDED.sell_token_balance,
                                buy_token_balance = EXCLUDED.buy_token_balance,
                                raw_json         = EXCLUDED.raw_json,
                                enriched_at      = NOW()
                            """,
                            chain.chain_id,
                            order_uid,
                            creation_date,
                            data.get("validTo"),
                            data.get("kind"),
                            data.get("class"),
                            data.get("partiallyFillable"),
                            data.get("signingScheme"),
                            data.get("appData"),
                            app_code,
                            solver,
                            data.get("status"),
                            data.get("sellTokenBalance"),
                            data.get("buyTokenBalance"),
                            json.dumps(data),
                        )
                        await conn.execute(
                            """
                            UPDATE trades
                            SET enriched = TRUE,
                                enrich_attempts = enrich_attempts + 1,
                                last_enrich_at = NOW()
                            WHERE chain_id = $1 AND order_uid = $2
                            """,
                            chain.chain_id, order_uid,
                        )

                    log.debug("[%s] enriched order %s class=%s app=%s",
                              chain.name, order_uid[:14], data.get("class"), app_code)

            except Exception as exc:
                log.error("[%s] enricher loop error: %s", chain.name, exc)
                await asyncio.sleep(POLL_INTERVAL)


async def main() -> None:
    pool = await db.get_pool()
    chains = build_chains()
    tasks = [
        asyncio.create_task(_enrich_chain(c, pool), name=f"enricher-{c.name}")
        for c in chains
    ]
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
