import os
from dataclasses import dataclass
from dotenv import load_dotenv
from eth_utils import keccak

load_dotenv()

SETTLEMENT = "0x9008D19f58AAbD9eD0D60971565AA8510560ab41"

# Verified at startup against the recomputed hash
TRADE_TOPIC = "0xa07a543ab8a018198e99ca0184c93fe9050a79400a0a723441f84de1d972cc17"

TRADE_EVENT_SIG = "Trade(address,address,address,uint256,uint256,uint256,bytes)"


def verify_trade_topic() -> None:
    computed = "0x" + keccak(text=TRADE_EVENT_SIG).hex()
    assert computed == TRADE_TOPIC, f"Topic mismatch: {computed} != {TRADE_TOPIC}"


@dataclass
class ChainConfig:
    chain_id: int
    name: str
    wss_url: str
    http_url: str
    cow_api_base: str


def _infura(network: str) -> tuple[str, str]:
    key = os.environ["INFURA_KEY"]
    return (
        f"wss://{network}.infura.io/ws/v3/{key}",
        f"https://{network}.infura.io/v3/{key}",
    )


def build_chains() -> list[ChainConfig]:
    chains = []

    for chain_id, name, infura_net, cow_api in [
        (1,     "ethereum",  "mainnet",          "api.cow.fi/mainnet/api/v1"),
        (42161, "arbitrum",  "arbitrum-mainnet",  "api.cow.fi/arbitrum_one/api/v1"),
        (8453,  "base",      "base-mainnet",      "api.cow.fi/base/api/v1"),
        (137,   "polygon",   "polygon-mainnet",   "api.cow.fi/polygon/api/v1"),
        (10,    "optimism",  "optimism-mainnet",  "api.cow.fi/optimism/api/v1"),
        (43114, "avalanche", "avalanche-mainnet", "api.cow.fi/avalanche/api/v1"),
        (56,    "bsc",       "bsc-mainnet",       "api.cow.fi/bnb/api/v1"),
    ]:
        wss, http = _infura(infura_net)
        chains.append(ChainConfig(chain_id, name, wss, http, f"https://{cow_api}"))

    # Gnosis: public RPC
    chains.append(ChainConfig(
        chain_id=100,
        name="gnosis",
        wss_url="wss://rpc.gnosischain.com/wss",
        http_url="https://rpc.gnosischain.com",
        cow_api_base="https://api.cow.fi/xdai/api/v1",
    ))

    return chains


DATABASE_URL = os.environ["DATABASE_URL"]
ENRICHER_RATE_LIMIT = int(os.getenv("ENRICHER_RATE_LIMIT", "10"))
ENABLE_SOLVER_ATTRIBUTION = os.getenv("ENABLE_SOLVER_ATTRIBUTION", "false").lower() == "true"
