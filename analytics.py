"""
Analytics CLI.

Usage:
    python analytics.py                    # tokens + routes, last 7 days, all chains
    python analytics.py --days 30          # longer window
    python analytics.py --chain 1          # Ethereum only
    python analytics.py --mode routes      # routes only
    python analytics.py --mode tokens      # tokens only
    python analytics.py --ordered-routes   # treat WETH→USDC and USDC→WETH separately
    python analytics.py --class market     # filter by order class
    python analytics.py --app CoWSwap      # filter by app_code
    python analytics.py --limit 30
"""
import argparse
import asyncio
import sys

import asyncpg

import db


def _chain_filter(chain_id: int | None) -> tuple[str, list]:
    if chain_id is not None:
        return "AND tr.chain_id = $1", [chain_id]
    return "", []


async def most_traded_tokens(conn, days: int, chain_id: int | None, limit: int) -> None:
    chain_clause = f"AND chain_id = {chain_id}" if chain_id else ""
    rows = await conn.fetch(f"""
        SELECT
            u.chain_id,
            u.address,
            COALESCE(t.symbol, '?') AS symbol,
            COUNT(*)                           AS fills,
            COUNT(DISTINCT u.tx_hash)          AS settlements,
            COUNT(DISTINCT u.owner)            AS unique_traders
        FROM (
            SELECT chain_id, sell_token AS address, tx_hash, owner FROM trades
                WHERE block_time >= NOW() - INTERVAL '{days} days' {chain_clause}
            UNION ALL
            SELECT chain_id, buy_token  AS address, tx_hash, owner FROM trades
                WHERE block_time >= NOW() - INTERVAL '{days} days' {chain_clause}
        ) u
        LEFT JOIN tokens t ON t.chain_id = u.chain_id AND t.address = u.address
        GROUP BY u.chain_id, u.address, t.symbol
        ORDER BY fills DESC
        LIMIT {limit}
    """)

    print(f"\n{'─'*74}")
    print(f"  Most traded tokens — last {days} day(s)")
    print(f"{'─'*74}")
    print(f"{'chain':>7}  {'symbol':<12}  {'address':<44}  {'fills':>8}  {'traders':>8}")
    print(f"{'─'*74}")
    for r in rows:
        print(f"{r['chain_id']:>7}  {r['symbol']:<12}  {r['address']:<44}  {r['fills']:>8}  {r['unique_traders']:>8}")
    print(f"{'─'*74}")


async def most_used_routes(
    conn,
    days: int,
    chain_id: int | None,
    limit: int,
    ordered: bool,
    class_filter: str | None,
    app_filter: str | None,
) -> None:
    chain_clause = f"AND tr.chain_id = {chain_id}" if chain_id else ""

    if ordered:
        token_a_expr = "tr.sell_token"
        token_b_expr = "tr.buy_token"
        join_a = "ta.address = tr.sell_token"
        join_b = "tb.address = tr.buy_token"
    else:
        token_a_expr = "LEAST(tr.sell_token, tr.buy_token)"
        token_b_expr = "GREATEST(tr.sell_token, tr.buy_token)"
        join_a = f"ta.address = LEAST(tr.sell_token, tr.buy_token)"
        join_b = f"tb.address = GREATEST(tr.sell_token, tr.buy_token)"

    class_clause = f"AND o.class = '{class_filter}'" if class_filter else ""
    app_clause   = f"AND o.app_code = '{app_filter}'"   if app_filter   else ""
    order_join   = "LEFT JOIN orders o ON o.chain_id = tr.chain_id AND o.order_uid = tr.order_uid" \
                   if (class_filter or app_filter) else ""

    rows = await conn.fetch(f"""
        SELECT
            tr.chain_id,
            {token_a_expr} AS token_a,
            {token_b_expr} AS token_b,
            ta.symbol AS symbol_a,
            tb.symbol AS symbol_b,
            COUNT(*)                        AS fills,
            COUNT(DISTINCT tr.owner)        AS unique_traders,
            COUNT(DISTINCT tr.order_uid)    AS unique_orders
        FROM trades tr
        {order_join}
        LEFT JOIN tokens ta ON ta.chain_id = tr.chain_id AND {join_a}
        LEFT JOIN tokens tb ON tb.chain_id = tr.chain_id AND {join_b}
        WHERE tr.block_time >= NOW() - INTERVAL '{days} days'
          {chain_clause}
          {class_clause}
          {app_clause}
        GROUP BY tr.chain_id, token_a, token_b, ta.symbol, tb.symbol
        ORDER BY fills DESC
        LIMIT {limit}
    """)

    label = "Ordered routes" if ordered else "Most used routes (unordered pairs)"
    print(f"\n{'─'*80}")
    print(f"  {label} — last {days} day(s)")
    print(f"{'─'*80}")
    print(f"{'chain':>7}  {'route':<28}  {'fills':>8}  {'orders':>8}  {'traders':>8}")
    print(f"{'─'*80}")
    for r in rows:
        sym_a = r["symbol_a"] or r["token_a"][:8]
        sym_b = r["symbol_b"] or r["token_b"][:8]
        route = f"{sym_a} → {sym_b}"
        print(f"{r['chain_id']:>7}  {route:<28}  {r['fills']:>8}  {r['unique_orders']:>8}  {r['unique_traders']:>8}")
    print(f"{'─'*80}")


async def class_breakdown(conn, days: int, chain_id: int | None) -> None:
    chain_clause = f"AND tr.chain_id = {chain_id}" if chain_id else ""
    rows = await conn.fetch(f"""
        SELECT
            tr.chain_id,
            COALESCE(o.class, '(not enriched)') AS class,
            COALESCE(o.kind,  '?')               AS kind,
            COUNT(*) AS fills
        FROM trades tr
        LEFT JOIN orders o ON o.chain_id = tr.chain_id AND o.order_uid = tr.order_uid
        WHERE tr.block_time >= NOW() - INTERVAL '{days} days' {chain_clause}
        GROUP BY tr.chain_id, o.class, o.kind
        ORDER BY tr.chain_id, fills DESC
    """)

    print(f"\n{'─'*50}")
    print("  Order class breakdown")
    print(f"{'─'*50}")
    print(f"{'chain':>7}  {'class':<18}  {'kind':<8}  {'fills':>8}")
    print(f"{'─'*50}")
    for r in rows:
        print(f"{r['chain_id']:>7}  {r['class']:<18}  {r['kind']:<8}  {r['fills']:>8}")
    print(f"{'─'*50}")


async def main() -> None:
    parser = argparse.ArgumentParser(description="CoW Swap analytics")
    parser.add_argument("--days",    type=int, default=7)
    parser.add_argument("--chain",   type=int, default=None)
    parser.add_argument("--limit",   type=int, default=20)
    parser.add_argument("--mode",    choices=["all", "tokens", "routes", "classes"], default="all")
    parser.add_argument("--ordered-routes", action="store_true")
    parser.add_argument("--class",   dest="order_class", default=None,
                        help="Filter routes by order class (market/limit/liquidity)")
    parser.add_argument("--app",     dest="app_code", default=None,
                        help="Filter routes by app_code")
    args = parser.parse_args()

    pool = await db.get_pool()
    async with pool.acquire() as conn:
        if args.mode in ("all", "tokens"):
            await most_traded_tokens(conn, args.days, args.chain, args.limit)
        if args.mode in ("all", "routes"):
            await most_used_routes(
                conn, args.days, args.chain, args.limit,
                args.ordered_routes, args.order_class, args.app_code,
            )
        if args.mode in ("all", "classes"):
            await class_breakdown(conn, args.days, args.chain)

    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
