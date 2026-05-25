# CoW Swap Multi-Chain Trade Tracker

Listens to `GPv2Settlement` Trade events on 8 chains, persists every fill,
enriches with CoW Orderbook API metadata, and answers token/route analytics.

## Setup

```bash
cd cow_tracker
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# edit .env — set INFURA_KEY and DATABASE_URL

# create the DB and apply schema
psql $DATABASE_URL -f schema.sql
```

## Running the three processes

Each is a long-lived process. Run them under pm2, systemd, or docker-compose.

```bash
# Terminal 1 — block listener (one WSS connection per chain)
python listener.py

# Terminal 2 — order enricher (calls CoW API for metadata)
python enricher.py

# Terminal 3 — token resolver (fetches symbol/decimals via eth_call)
python token_resolver.py
```

## Analytics

```bash
# defaults: top-20 tokens + routes, last 7 days, all chains
python analytics.py

# options
python analytics.py --days 30 --chain 1 --limit 50
python analytics.py --mode tokens
python analytics.py --mode routes --ordered-routes
python analytics.py --mode routes --class market --app CoWSwap
python analytics.py --mode classes
```

## Architecture

```
Infura WSS / Gnosis public RPC
  └─ listener.py  ──► trades table
                         │
  enricher.py ◄──────────┘ (polls unenriched rows)
    └─► CoW Orderbook API ──► orders table

  token_resolver.py ──► tokens table (eth_call batches)

  analytics.py  (read-only SQL queries)
```

## Chains

| Chain | ID | RPC |
|---|---|---|
| Ethereum | 1 | Infura |
| Arbitrum | 42161 | Infura |
| Base | 8453 | Infura |
| Polygon | 137 | Infura |
| Optimism | 10 | Infura |
| Avalanche | 43114 | Infura |
| BSC | 56 | Infura |
| Gnosis | 100 | Public (`rpc.gnosischain.com`) |

## Env vars

| Variable | Default | Description |
|---|---|---|
| `INFURA_KEY` | required | Infura project ID |
| `DATABASE_URL` | required | PostgreSQL connection string |
| `ENRICHER_RATE_LIMIT` | `10` | Requests/sec per chain to CoW API |
| `ENABLE_SOLVER_ATTRIBUTION` | `false` | Second-pass `/trades` call for solver field |
