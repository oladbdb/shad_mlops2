CREATE TABLE IF NOT EXISTS scores (
    id SERIAL PRIMARY KEY,
    transaction_id TEXT NOT NULL,
    score DOUBLE PRECISION NOT NULL,
    fraud_flag SMALLINT NOT NULL,
    us_state TEXT,
    merch TEXT,
    cat_id TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS scores_transaction_id_uindex
ON scores (transaction_id);