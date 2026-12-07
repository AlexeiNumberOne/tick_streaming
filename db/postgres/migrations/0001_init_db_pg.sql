-- +goose Up
CREATE SCHEMA IF NOT EXISTS crypto;

CREATE TABLE IF NOT EXISTS crypto.currency_pairs (
    ccxt_symbol                 VARCHAR(30)
    ,exchange                   VARCHAR(30)
    ,type_market                VARCHAR(30)
    ,stock_symbol_rest          VARCHAR(30)
    ,stock_symbol_websocket     VARCHAR(30)
    ,base                       VARCHAR(30)
    ,quote                      VARCHAR(30)
    ,PRIMARY KEY (ccxt_symbol, exchange, type_market)
);

CREATE TABLE IF NOT EXISTS crypto.event_log (
    id          INT         PRIMARY KEY
    ,exchange   VARCHAR(30)
    ,symbol     VARCHAR(30)
    ,event_type VARCHAR(30)
    ,event_time TIMESTAMP
);

-- +goose Down
DROP TABLE crypto.currency_pairs;
DROP TABLE crypto.event_log;
DROP SCHEMA crypto;