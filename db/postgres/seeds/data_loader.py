import ccxt
import logging
import os

from pathlib import Path

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import delete

from core.db.postgres.postgres import PGManager
from core.db.postgres.models import currency_pairs

from core.validate_config import get_exchanges

logger = logging.getLogger(__name__)

CONFIG_PATH = Path(os.getenv("CONFIG_PATH", "./config/sources.example.json"))

def rest_get_pairs(exchange: str, needed_types: list) -> list[dict]:
    try:
        exchange_class = getattr(ccxt, exchange)
        exchange_instance = exchange_class()
        markets = exchange_instance.load_markets()
    except AttributeError:
        logger.error(f"Биржа {exchange} не найдена в ccxt!")
        return
    except Exception as e:
        logger.error(f"Ошибка при загрузке рынков для {exchange}: {e}")
        return

    data = []

    for symbol, info in markets.items():
        if info["type"] not in needed_types:
            continue

        data.append(
            {
                "ccxt_symbol": symbol,
                "exchange": exchange,
                "stock_symbol_rest": info["id"],
                "stock_symbol_websocket": info["symbol"]
                if exchange == "kraken"
                else info["id"],
                "type_market": info["type"],
                "base": info["base"],
                "quote": info["quote"],
            }
        )

    return data

def main():
    pg_manager = PGManager()
    table = currency_pairs()

    exchanges = get_exchanges(config_path=CONFIG_PATH)

    for exchange in exchanges:
        name_exchange = exchange['name']
        for market in exchange['markets']:
            type_market = market['type']
            if market['enable']:
                data = rest_get_pairs(name_exchange, type_market)
                if data:
                    stmt = insert(table).values(data).on_conflict_do_nothing()
                    pg_manager.execute_sync(stmt=stmt)
                else:
                    logging.warning(f"Для {exchange} не были получены данные")
                    continue
            else:
                stmt = delete(table).where(
                    table.c.exchange == name_exchange,
                    table.c.type_market == type_market
                )
                pg_manager.execute_sync(stmt=stmt)
    
if __name__ == "__main__":
    main()