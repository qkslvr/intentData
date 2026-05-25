"""
Token resolver process.

For every (chain_id, token_address) seen in `trades` but absent from `tokens`,
calls decimals(), symbol(), name() via eth_call and inserts the metadata.
Tolerates bytes32 symbols (e.g. MKR) and contracts that revert on metadata.
"""
import asyncio
import json
import logging

import aiohttp

import db
from config import build_chains, ChainConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
log = logging.getLogger("token_resolver")

POLL_INTERVAL = 15.0

# Function selectors
_SEL = {
    "symbol":   "0x95d89b41",
    "name":     "0x06fdde03",
    "decimals": "0x313ce567",
}


def _eth_call_body(to: str, data: str, req_id: int) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "eth_call",
        "params": [{"to": to, "data": data}, "latest"],
    }


def _decode_string(result: str) -> str | None:
    """Decode ABI-encoded string or bytes32 fallback."""
    if not result or result == "0x":
        return None
    raw = bytes.fromhex(result[2:])
    if len(raw) == 32:
        # bytes32 — strip null bytes
        return raw.rstrip(b"\x00").decode("utf-8", errors="replace") or None
    try:
        # Standard ABI string: offset(32) + length(32) + data
        if len(raw) >= 64:
            length = int.from_bytes(raw[32:64], "big")
            return raw[64: 64 + length].decode("utf-8", errors="replace") or None
    except Exception:
        pass
    return None


def _decode_uint8(result: str) -> int | None:
    if not result or result == "0x":
        return None
    try:
        return int(result, 16) & 0xFF
    except Exception:
        return None


async def _resolve_token(
    session: aiohttp.ClientSession,
    http_url: str,
    chain_id: int,
    address: str,
    pool,
) -> None:
    req_id = 1
    calls = []
    for sel in ("symbol", "name", "decimals"):
        calls.append(_eth_call_body(address, _SEL[sel], req_id))
        req_id += 1

    try:
        async with session.post(
            http_url,
            json=calls,
            headers={"Content-Type": "application/json"},
            timeout=aiohttp.ClientTimeout(total=10),
        ) as resp:
            results = await resp.json()
    except Exception as exc:
        log.warning("eth_call batch failed for %s on chain %d: %s", address, chain_id, exc)
        # Still insert nulls so we don't retry indefinitely
        results = [{"result": "0x"}, {"result": "0x"}, {"result": "0x"}]

    by_id = {r["id"]: r.get("result", "0x") for r in results} if isinstance(results, list) else {}

    symbol   = _decode_string(by_id.get(1, "0x"))
    name     = _decode_string(by_id.get(2, "0x"))
    decimals = _decode_uint8(by_id.get(3, "0x"))

    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO tokens (chain_id, address, symbol, name, decimals)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (chain_id, address) DO NOTHING
            """,
            chain_id, address, symbol, name, decimals,
        )

    log.info("resolved %s on chain %d: symbol=%s decimals=%s", address, chain_id, symbol, decimals)


async def _resolve_chain(chain: ChainConfig, pool) -> None:
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with pool.acquire() as conn:
                    rows = await conn.fetch(
                        """
                        SELECT DISTINCT chain_id, addr FROM (
                            SELECT chain_id, sell_token AS addr FROM trades WHERE chain_id = $1
                            UNION
                            SELECT chain_id, buy_token  AS addr FROM trades WHERE chain_id = $1
                        ) all_tokens
                        WHERE NOT EXISTS (
                            SELECT 1 FROM tokens t
                            WHERE t.chain_id = all_tokens.chain_id
                              AND t.address  = all_tokens.addr
                        )
                        LIMIT 50
                        """,
                        chain.chain_id,
                    )

                if rows:
                    tasks = [
                        _resolve_token(session, chain.http_url, row["chain_id"], row["addr"], pool)
                        for row in rows
                    ]
                    await asyncio.gather(*tasks, return_exceptions=True)

            except Exception as exc:
                log.error("[%s] resolver loop error: %s", chain.name, exc)

            await asyncio.sleep(POLL_INTERVAL)


async def main() -> None:
    pool = await db.get_pool()
    chains = build_chains()
    tasks = [
        asyncio.create_task(_resolve_chain(c, pool), name=f"resolver-{c.name}")
        for c in chains
    ]
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
