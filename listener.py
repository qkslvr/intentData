"""
Listener process — one asyncio task per chain.

Connects to each chain's WSS endpoint, subscribes to GPv2Settlement Trade
logs, decodes them, and inserts into `trades`. Reconnects automatically with
exponential backoff.
"""
import asyncio
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import websockets
from eth_abi import decode as abi_decode

import db
from config import (
    SETTLEMENT,
    TRADE_TOPIC,
    build_chains,
    verify_trade_topic,
    ChainConfig,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
log = logging.getLogger("listener")

# ABI types for the non-indexed data fields
_TRADE_DATA_TYPES = ["address", "address", "uint256", "uint256", "uint256", "bytes"]


def _decode_log(topics: list[str], data: str) -> dict:
    # owner is indexed → topics[1], left-padded to 32 bytes
    owner = "0x" + topics[1][26:]  # strip leading 24 hex chars (12 bytes padding)

    raw = bytes.fromhex(data[2:])  # strip 0x
    sell_token, buy_token, sell_amount, buy_amount, fee_amount, order_uid_bytes = (
        abi_decode(_TRADE_DATA_TYPES, raw)
    )

    return {
        "owner": owner.lower(),
        "sell_token": sell_token.lower(),
        "buy_token": buy_token.lower(),
        "sell_amount": sell_amount,
        "buy_amount": buy_amount,
        "fee_amount": fee_amount,
        # order_uid: 56 bytes → 112 hex chars + 0x prefix → 114 chars
        "order_uid": "0x" + order_uid_bytes.hex(),
    }


class BlockTimestampCache:
    """LRU-ish cache keyed by block number. Evicts when > max_size entries."""

    def __init__(self, max_size: int = 256):
        self._cache: dict[int, int] = {}
        self._max = max_size

    def get(self, block: int) -> int | None:
        return self._cache.get(block)

    def set(self, block: int, ts: int) -> None:
        if len(self._cache) >= self._max:
            # Evict the lowest block number (oldest)
            oldest = min(self._cache)
            del self._cache[oldest]
        self._cache[block] = ts


async def _fetch_block_timestamp(ws, block_hex: str, req_id: int) -> int:
    await ws.send(json.dumps({
        "jsonrpc": "2.0",
        "id": req_id,
        "method": "eth_getBlockByNumber",
        "params": [block_hex, False],
    }))
    resp = json.loads(await ws.recv())
    return int(resp["result"]["timestamp"], 16)


async def _listen_chain(chain: ChainConfig, pool) -> None:
    backoff = 1.0
    ts_cache = BlockTimestampCache()
    req_id = 0

    while True:
        try:
            log.info("[%s] connecting to %s", chain.name, chain.wss_url)
            async with websockets.connect(
                chain.wss_url,
                ping_interval=20,
                ping_timeout=30,
                open_timeout=30,
            ) as ws:
                backoff = 1.0  # reset on clean connect

                req_id += 1
                await ws.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": "eth_subscribe",
                    "params": ["logs", {
                        "address": SETTLEMENT,
                        "topics": [TRADE_TOPIC],
                    }],
                }))
                sub_resp = json.loads(await ws.recv())
                sub_id = sub_resp.get("result")
                log.info("[%s] subscribed, id=%s", chain.name, sub_id)

                async for raw in ws:
                    msg = json.loads(raw)
                    if msg.get("method") != "eth_subscription":
                        continue

                    result = msg["params"]["result"]
                    topics = result["topics"]
                    if topics[0].lower() != TRADE_TOPIC.lower():
                        continue

                    # Ignore removed logs (reorg)
                    if result.get("removed"):
                        continue

                    block_hex = result["blockNumber"]
                    block_number = int(block_hex, 16)

                    ts = ts_cache.get(block_number)
                    if ts is None:
                        req_id += 1
                        ts = await _fetch_block_timestamp(ws, block_hex, req_id)
                        ts_cache.set(block_number, ts)

                    block_time = datetime.fromtimestamp(ts, tz=timezone.utc).replace(tzinfo=None)

                    try:
                        fields = _decode_log(topics, result["data"])
                    except Exception as exc:
                        log.warning("[%s] decode error tx=%s: %s", chain.name, result.get("transactionHash"), exc)
                        continue

                    tx_hash = result["transactionHash"].lower()
                    log_index = int(result["logIndex"], 16)

                    async with pool.acquire() as conn:
                        await conn.execute(
                            """
                            INSERT INTO trades
                                (chain_id, block_number, block_time, tx_hash, log_index,
                                 owner, sell_token, buy_token, sell_amount, buy_amount,
                                 fee_amount, order_uid)
                            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
                            ON CONFLICT (chain_id, tx_hash, log_index) DO NOTHING
                            """,
                            chain.chain_id, block_number, block_time, tx_hash, log_index,
                            fields["owner"], fields["sell_token"], fields["buy_token"],
                            fields["sell_amount"], fields["buy_amount"],
                            fields["fee_amount"], fields["order_uid"],
                        )
                        await conn.execute(
                            """
                            INSERT INTO listener_state (chain_id, last_block, last_update)
                            VALUES ($1, $2, NOW())
                            ON CONFLICT (chain_id) DO UPDATE
                              SET last_block  = EXCLUDED.last_block,
                                  last_update = EXCLUDED.last_update
                            WHERE listener_state.last_block < EXCLUDED.last_block
                            """,
                            chain.chain_id, block_number,
                        )

                    log.debug("[%s] trade block=%d tx=%s order=%s",
                              chain.name, block_number, tx_hash[:10], fields["order_uid"][:14])

        except Exception as exc:
            log.warning("[%s] connection error: %s — retry in %.0fs", chain.name, exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60.0)


async def main() -> None:
    verify_trade_topic()
    log.info("Trade topic verified OK")

    pool = await db.get_pool()
    chains = build_chains()

    tasks = [asyncio.create_task(_listen_chain(c, pool), name=c.name) for c in chains]
    await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    asyncio.run(main())
