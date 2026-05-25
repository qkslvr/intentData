CREATE TABLE IF NOT EXISTS trades (
    id              BIGSERIAL PRIMARY KEY,
    chain_id        INT             NOT NULL,
    block_number    BIGINT          NOT NULL,
    block_time      TIMESTAMP       NOT NULL,
    tx_hash         CHAR(66)        NOT NULL,
    log_index       INT             NOT NULL,
    owner           CHAR(42)        NOT NULL,
    sell_token      CHAR(42)        NOT NULL,
    buy_token       CHAR(42)        NOT NULL,
    sell_amount     NUMERIC(78,0)   NOT NULL,
    buy_amount      NUMERIC(78,0)   NOT NULL,
    fee_amount      NUMERIC(78,0)   NOT NULL,
    order_uid       CHAR(114)       NOT NULL,
    enriched        BOOLEAN         NOT NULL DEFAULT FALSE,
    enrich_attempts INT             NOT NULL DEFAULT 0,
    last_enrich_at  TIMESTAMP       NULL,
    created_at      TIMESTAMP       NOT NULL DEFAULT NOW(),
    UNIQUE (chain_id, tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_trades_chain_block  ON trades (chain_id, block_number);
CREATE INDEX IF NOT EXISTS idx_trades_owner        ON trades (owner);
CREATE INDEX IF NOT EXISTS idx_trades_sell_token   ON trades (chain_id, sell_token);
CREATE INDEX IF NOT EXISTS idx_trades_buy_token    ON trades (chain_id, buy_token);
CREATE INDEX IF NOT EXISTS idx_trades_order_uid    ON trades (order_uid);
CREATE INDEX IF NOT EXISTS idx_trades_enrichment   ON trades (enriched, enrich_attempts, last_enrich_at);

CREATE TABLE IF NOT EXISTS orders (
    chain_id            INT         NOT NULL,
    order_uid           CHAR(114)   NOT NULL,
    creation_date       TIMESTAMP   NULL,
    valid_to            BIGINT      NULL,
    kind                VARCHAR(16) NULL,
    class               VARCHAR(16) NULL,
    partially_fillable  BOOLEAN     NULL,
    signing_scheme      VARCHAR(16) NULL,
    app_data_hash       CHAR(66)    NULL,
    app_code            VARCHAR(128) NULL,
    solver              CHAR(42)    NULL,
    status              VARCHAR(32) NULL,
    sell_token_balance  VARCHAR(16) NULL,
    buy_token_balance   VARCHAR(16) NULL,
    raw_json            JSONB       NULL,
    enriched_at         TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, order_uid)
);
CREATE INDEX IF NOT EXISTS idx_orders_solver ON orders (chain_id, solver);
CREATE INDEX IF NOT EXISTS idx_orders_app    ON orders (chain_id, app_code);
CREATE INDEX IF NOT EXISTS idx_orders_class  ON orders (chain_id, class);

CREATE TABLE IF NOT EXISTS tokens (
    chain_id    INT         NOT NULL,
    address     CHAR(42)    NOT NULL,
    symbol      VARCHAR(64) NULL,
    name        VARCHAR(128) NULL,
    decimals    SMALLINT    NULL,
    first_seen  TIMESTAMP   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (chain_id, address)
);

CREATE TABLE IF NOT EXISTS listener_state (
    chain_id    INT         PRIMARY KEY,
    last_block  BIGINT      NOT NULL,
    last_update TIMESTAMP   NOT NULL DEFAULT NOW()
);
