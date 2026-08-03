import math
import os
import threading
import time
import json
from datetime import datetime, timedelta, timezone

from binance.client import Client
from binance.exceptions import BinanceAPIException
from binance.enums import ORDER_TYPE_LIMIT, SIDE_BUY, SIDE_SELL, TIME_IN_FORCE_GTX
from flask import Flask, jsonify, render_template_string, request
import websocket


app = Flask(__name__)
IST = timezone(timedelta(hours=5, minutes=30), "IST")


def load_local_env(path=".env"):
    if not os.path.exists(path):
        return

    with open(path, "r", encoding="utf-8") as env_file:
        for line in env_file:
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


load_local_env()

def now_ms():
    return int(time.time() * 1000)


def format_ms(timestamp):
    if not timestamp:
        return "-"

    try:
        value = int(timestamp)
    except (TypeError, ValueError):
        return "-"

    return datetime.fromtimestamp(value / 1000, tz=IST).strftime("%Y-%m-%d %H:%M:%S IST")


def cache_get(key):
    item = dashboard_cache.get(key)
    if not item:
        return None

    if time.time() - item["updated_at"] > DASHBOARD_CACHE_SECONDS:
        return None

    return item["value"]
def cache_set(key, value):
    dashboard_cache[key] = {
        "value": value,
        "updated_at": time.time(),
    }
    return value

API_KEY = os.environ.get("API_KEY")
API_SECRET = os.environ.get("API_SECRET")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "gajraj09")
LEVERAGE = int(os.environ.get("LEVERAGE", "30"))
ORDER_UPDATE_SECONDS = float(os.environ.get("ORDER_UPDATE_SECONDS", "5"))
PLACE_RETRY_SECONDS = float(os.environ.get("PLACE_RETRY_SECONDS", "0.1"))
PLACE_RETRIES = int(os.environ.get("PLACE_RETRIES", "3"))
WORKER_JOIN_TIMEOUT = float(os.environ.get("WORKER_JOIN_TIMEOUT", "0.2"))
CHANGE_LEVERAGE = os.environ.get("CHANGE_LEVERAGE", "false").lower() == "true"
USE_BOOK_TICKER_WS = os.environ.get("USE_BOOK_TICKER_WS", "true").lower() == "true"
BOOK_TICKER_MAX_AGE = float(os.environ.get("BOOK_TICKER_MAX_AGE", "3"))
REST_BOOK_TICKER_MIN_SECONDS = float(os.environ.get("REST_BOOK_TICKER_MIN_SECONDS", "2"))
DASHBOARD_CACHE_SECONDS = float(os.environ.get("DASHBOARD_CACHE_SECONDS", "8"))
PAYLOAD_HISTORY_LIMIT = int(os.environ.get("PAYLOAD_HISTORY_LIMIT", "100"))
TRADE_HISTORY_LIMIT = int(os.environ.get("TRADE_HISTORY_LIMIT", "30"))
TRADING_SYMBOL = os.environ.get("TRADING_SYMBOL", "XRPUSDC").upper()
DEFAULT_DASHBOARD_SYMBOL = os.environ.get("DEFAULT_DASHBOARD_SYMBOL", TRADING_SYMBOL).upper()
FIRST_POSITION_QUANTITY = float(os.environ.get("FIRST_POSITION_QUANTITY", "5"))
FIXED_POSITION_QUANTITY = float(os.environ.get(
    "FIXED_POSITION_QUANTITY",
    os.environ.get("FIRST_POSITION_QUANTITY", "5"),
))

# ----------------- Stop Loss Config ----------------- #
# The stop-loss watcher is symbol-specific. By default it follows TRADING_SYMBOL.
# Stop loss is based on price ticks from entry, not total USDC PNL.
STOP_LOSS_ENABLED = os.environ.get("STOP_LOSS_ENABLED", "true").lower() == "true"
STOP_LOSS_SYMBOL = os.environ.get("STOP_LOSS_SYMBOL", TRADING_SYMBOL).upper()
STOP_LOSS_TICKS = int(os.environ.get("STOP_LOSS_TICKS", "1000"))
STOP_LOSS_TICK_SIZE = float(os.environ.get("STOP_LOSS_TICK_SIZE", "0"))
STOP_LOSS_CHECK_SECONDS = float(os.environ.get("STOP_LOSS_CHECK_SECONDS", "0.5"))

client = Client(API_KEY, API_SECRET, ping=False)

lock = threading.Lock()
stop_loss_lock = threading.Lock()
active_threads = []
task_stop = {"stop": False}
webhook_msg = {}
payload_history = []
managed_orders = {}
symbol_filters = {}
leverage_symbols = set()
book_tickers = {}
book_ticker_threads = {}
rest_book_ticker_cache = {}
dashboard_cache = {}
market_data_lock = threading.Lock()

# Stop-loss state blocks new webhook trades while the app is force-exiting.
stop_loss_state = {
    "active": False,
    "order_id": None,
    "triggered_at": None,
    "entry_price": None,
    "mark_price": None,
    "loss_ticks": 0,
}
bot_state = {
    "enabled": True,
    "updated_at": now_ms(),
    "message": "Bot is accepting webhook payloads.",
}


# ----------------- Exchange Helpers ----------------- #

def get_symbol_filters(symbol):
    if symbol not in symbol_filters:
        exchange_info = client.futures_exchange_info()
        symbol_info = next(
            (item for item in exchange_info["symbols"] if item["symbol"] == symbol),
            None,
        )
        if not symbol_info:
            raise ValueError(f"Symbol {symbol} not found in exchange info")

        price_filter = next(
            item for item in symbol_info["filters"] if item["filterType"] == "PRICE_FILTER"
        )
        lot_filter = next(
            item for item in symbol_info["filters"] if item["filterType"] == "LOT_SIZE"
        )
        symbol_filters[symbol] = {
            "tick_size": float(price_filter["tickSize"]),
            "step_size": float(lot_filter["stepSize"]),
        }

    return symbol_filters[symbol]


def decimal_places(value):
    text = f"{value:.16f}".rstrip("0")
    return len(text.split(".")[1]) if "." in text else 0

def round_price(price, tick_size):
    precision = decimal_places(tick_size)
    return round(round(price / tick_size) * tick_size, precision)


def round_qty(qty, step_size):
    if step_size <= 0:
        return qty

    precision = decimal_places(step_size)
    return round(math.floor(qty / step_size) * step_size, precision)


def get_position(symbol):
    positions = client.futures_position_information(symbol=symbol)
    return next((item for item in positions if float(item["positionAmt"]) != 0), None)


def get_dashboard_symbol():
    symbol = request.args.get("symbol", "").strip().upper()
    if symbol:
        return symbol

    if webhook_msg.get("symbol"):
        return str(webhook_msg["symbol"]).upper()

    return DEFAULT_DASHBOARD_SYMBOL

def get_trade_side(trade):
    if trade.get("side"):
        return str(trade["side"]).upper()

    if "buyer" in trade:
        return "BUY" if trade.get("buyer") else "SELL"

    return "-"


def get_open_positions_snapshot(symbol=""):
    cache_key = f"positions:{symbol or 'all'}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    if symbol:
        positions = client.futures_position_information(symbol=symbol)
    else:
        positions = client.futures_position_information()

    active_positions = [
        position for position in positions
        if abs(float(position.get("positionAmt", "0"))) > 0
    ]
    return cache_set(cache_key, active_positions)

def get_open_orders_snapshot(symbol):
    if not symbol:
        return []

    cache_key = f"open_orders:{symbol}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    return cache_set(cache_key, client.futures_get_open_orders(symbol=symbol))


def get_trade_history_snapshot(symbol, limit=TRADE_HISTORY_LIMIT):
    if not symbol:
        return []

    limit = max(1, min(int(limit), 100))
    cache_key = f"trades:{symbol}:{limit}"
    cached = cache_get(cache_key)
    if cached is not None:
        return cached

    trades = client.futures_account_trades(symbol=symbol, limit=limit)
    trades.sort(key=lambda item: int(item.get("time", 0)), reverse=True)
    return cache_set(cache_key, trades)

def build_open_position_cards(symbol=""):
    positions = get_open_positions_snapshot(symbol)
    cards = []

    for position in positions:
        position_symbol = position["symbol"]
        open_orders = get_open_orders_snapshot(position_symbol)
        latest_trade = None
        try:
            trades = get_trade_history_snapshot(position_symbol, 20)
            latest_trade = trades[0] if trades else None
        except Exception as exc:
            print(f"[{position_symbol}] Trade lookup failed: {exc}")

        side = "LONG" if float(position["positionAmt"]) > 0 else "SHORT"
        cards.append({
            "symbol": position_symbol,
            "side": side,
            "quantity": abs(float(position.get("positionAmt", "0"))),
            "entry_price": position.get("entryPrice", "0"),
            "mark_price": position.get("markPrice", "0"),
            "live_pnl": position.get("unRealizedProfit", "0"),
            "open_orders": [
                {
                    "order_id": order.get("orderId"),
                    "side": order.get("side"),
                    "price": order.get("price"),
                    "quantity": order.get("origQty"),
                    "filled": order.get("executedQty"),
                    "status": order.get("status"),
                    "created_time": format_ms(order.get("time")),
                    "updated_time": format_ms(order.get("updateTime")),
                    "filled_time": format_ms(order.get("updateTime")) if order.get("status") == "FILLED" else "-",
                    "role": "-",
                }
                for order in open_orders
            ],
            "latest_trade": {
                "price": latest_trade.get("price"),
                "quantity": latest_trade.get("qty"),
                "role": "Maker" if latest_trade.get("maker") else "Taker",
                "time": format_ms(latest_trade.get("time")),
                "realized_pnl": latest_trade.get("realizedPnl"),
            } if latest_trade else None,
        })

    return cards

def get_position_side(position):
    return SIDE_BUY if float(position["positionAmt"]) > 0 else SIDE_SELL


def get_opposite_side(side):
    return SIDE_SELL if side == SIDE_BUY else SIDE_BUY


def is_rate_limit_error(exc):
    return isinstance(exc, BinanceAPIException) and exc.code == -1003


def raise_if_rate_limited(exc):
    if is_rate_limit_error(exc):
        raise exc


def start_book_ticker_ws(symbol):
    if not USE_BOOK_TICKER_WS:
        return

    with market_data_lock:
        if symbol in book_ticker_threads and book_ticker_threads[symbol].is_alive():
            return

    def on_message(ws, message):
        try:
            data = json.loads(message)
            bid = float(data["b"])
            ask = float(data["a"])
            with market_data_lock:
                book_tickers[symbol] = {
                    "bid": bid,
                    "ask": ask,
                    "updated_at": time.time(),
                }
        except Exception as exc:
            print(f"[{symbol}] bookTicker parse failed: {exc}")

    def run_socket():
        url = f"wss://fstream.binance.com/ws/{symbol.lower()}@bookTicker"
        while True:
            try:
                ws = websocket.WebSocketApp(url, on_message=on_message)
                ws.run_forever(ping_interval=20, ping_timeout=10)
            except Exception as exc:
                print(f"[{symbol}] bookTicker websocket failed: {exc}")

            time.sleep(3)

    thread = threading.Thread(target=run_socket, daemon=True)
    with market_data_lock:
        book_ticker_threads[symbol] = thread
    thread.start()


def get_best_bid_ask(symbol):
    start_book_ticker_ws(symbol)

    now = time.time()
    with market_data_lock:
        ticker = book_tickers.get(symbol)
        if ticker and now - ticker["updated_at"] <= BOOK_TICKER_MAX_AGE:
            return ticker["bid"], ticker["ask"]

        cached = rest_book_ticker_cache.get(symbol)
        if cached and now - cached["updated_at"] < REST_BOOK_TICKER_MIN_SECONDS:
            return cached["bid"], cached["ask"]

    ticker = client.futures_orderbook_ticker(symbol=symbol)
    bid = float(ticker["bidPrice"])
    ask = float(ticker["askPrice"])

    with market_data_lock:
        rest_book_ticker_cache[symbol] = {
            "bid": bid,
            "ask": ask,
            "updated_at": now,
        }
    return bid, ask


def get_maker_price(symbol, side, webhook_price):
    best_bid, best_ask = get_best_bid_ask(symbol)

    if side == SIDE_BUY:
        return min(webhook_price, best_bid)

    return max(webhook_price, best_ask)


def get_best_maker_price(symbol, side):
    # Stop-loss exits should follow the current maker side directly:
    # BUY exits sit on best bid, SELL exits sit on best ask.
    best_bid, best_ask = get_best_bid_ask(symbol)
    return best_bid if side == SIDE_BUY else best_ask


def cancel_open_orders(symbol):
    try:
        client.futures_cancel_all_open_orders(symbol=symbol)
        print(f"[{symbol}] Cancelled all open orders")
    except Exception as exc:
        raise_if_rate_limited(exc)
        print(f"[{symbol}] No open orders cancelled: {exc}")


def ensure_leverage(symbol):
    if not CHANGE_LEVERAGE or symbol in leverage_symbols:
        return

    client.futures_change_leverage(symbol=symbol, leverage=LEVERAGE)
    leverage_symbols.add(symbol)
    print(f"[{symbol}] Leverage set to {LEVERAGE}x")


def stop_order_workers():
    global active_threads, task_stop

    task_stop["stop"] = True
    for thread in active_threads:
        if thread.is_alive():
            thread.join(timeout=WORKER_JOIN_TIMEOUT)

    active_threads = []
    task_stop = {"stop": False}
    return task_stop


def place_limit(symbol, side, qty, price, reduce_only=False, role="managed"):
    filters = get_symbol_filters(symbol)
    rounded_price = round_price(price, filters["tick_size"])
    rounded_qty = round_qty(qty, filters["step_size"])

    if rounded_qty <= 0:
        raise ValueError("Quantity too small after rounding")

    order = client.futures_create_order(
        symbol=symbol,
        side=side,
        type=ORDER_TYPE_LIMIT,
        timeInForce=TIME_IN_FORCE_GTX,
        quantity=rounded_qty,
        price=str(rounded_price),
        reduceOnly=reduce_only,
    )
    print(
        f"[{symbol}] Placed {side} POST_ONLY LIMIT @ {rounded_price} "
        f"qty={rounded_qty} reduceOnly={reduce_only}"
    )
    managed_orders[order["orderId"]] = {
        "symbol": symbol,
        "side": side,
        "price": rounded_price,
        "quantity": rounded_qty,
        "reduce_only": reduce_only,
        "role": role,
        "created_at": now_ms(),
        "filled_at": None,
        "status": "NEW",
    }
    return order["orderId"], rounded_price, rounded_qty


def place_maker_limit_with_retry(symbol, side, qty, webhook_price, reduce_only=False, role="managed"):
    last_error = None

    for attempt in range(1, PLACE_RETRIES + 1):
        try:
            maker_price = get_maker_price(symbol, side, webhook_price)
            return place_limit(symbol, side, qty, maker_price, reduce_only=reduce_only, role=role)
        except Exception as exc:
            last_error = exc
            print(f"[{symbol}] Place attempt {attempt}/{PLACE_RETRIES} failed: {exc}")
            if is_rate_limit_error(exc):
                raise
            time.sleep(PLACE_RETRY_SECONDS)

    raise last_error or RuntimeError("No order placement attempts were made")


def place_best_maker_limit_with_retry(symbol, side, qty, reduce_only=False, role="managed"):
    last_error = None

    for attempt in range(1, PLACE_RETRIES + 1):
        try:
            maker_price = get_best_maker_price(symbol, side)
            return place_limit(symbol, side, qty, maker_price, reduce_only=reduce_only, role=role)
        except Exception as exc:
            last_error = exc
            print(f"[{symbol}] Best-price place attempt {attempt}/{PLACE_RETRIES} failed: {exc}")
            if is_rate_limit_error(exc):
                raise
            time.sleep(PLACE_RETRY_SECONDS)

    raise last_error or RuntimeError("No order placement attempts were made")


def start_order_worker(symbol, side, order_id, webhook_price, stop_token, reduce_only=False, follow_best_price=False):
    thread = threading.Thread(
        target=continuously_update_order,
        args=(symbol, side, order_id, webhook_price, stop_token, reduce_only, follow_best_price),
        daemon=True,
    )
    active_threads.append(thread)
    thread.start()


def continuously_update_order(symbol, side, order_id, webhook_price, stop_token, reduce_only, follow_best_price=False):
    filters = get_symbol_filters(symbol)
    webhook_rounded_price = round_price(webhook_price, filters["tick_size"])
    stuck_to_webhook_price = False
    pending_qty = None
    pending_price = None

    while not stop_token["stop"]:
        try:
            if order_id is None:
                if pending_price is None:
                    if follow_best_price:
                        order_id, _, _ = place_best_maker_limit_with_retry(
                            symbol,
                            side,
                            pending_qty,
                            reduce_only=reduce_only,
                        )
                    else:
                        order_id, _, _ = place_maker_limit_with_retry(
                            symbol,
                            side,
                            pending_qty,
                            webhook_price,
                            reduce_only=reduce_only,
                        )
                else:
                    order_id, _, _ = place_limit(
                        symbol,
                        side,
                        pending_qty,
                        pending_price,
                        reduce_only=reduce_only,
                    )
                pending_qty = None
                pending_price = None
                continue

            order = client.futures_get_order(symbol=symbol, orderId=order_id)
            status = order.get("status")
            original_qty = float(order.get("origQty", "0"))
            executed_qty = float(order.get("executedQty", "0"))
            remaining_qty = max(0.0, original_qty - executed_qty)

            if status == "FILLED" or remaining_qty <= 0:
                print(f"[{symbol}] Order {order_id} filled")
                if order_id in managed_orders:
                    managed_orders[order_id]["status"] = "FILLED"
                    managed_orders[order_id]["filled_at"] = now_ms()
                return

            if status in {"CANCELED", "EXPIRED", "REJECTED"}:
                if order_id in managed_orders:
                    managed_orders[order_id]["status"] = status
                remaining_qty = round_qty(remaining_qty, filters["step_size"])
                if remaining_qty <= 0:
                    print(f"[{symbol}] Order {order_id} stopped with status={status}")
                    return

                print(f"[{symbol}] Replacing stopped order {order_id} status={status}")
                pending_qty = remaining_qty
                order_id = None
                continue

            if follow_best_price:
                next_price = round_price(get_best_maker_price(symbol, side), filters["tick_size"])
            else:
                next_price = round_price(
                    get_maker_price(symbol, side, webhook_price),
                    filters["tick_size"],
                )
            current_price = float(order["price"])

            if (
                not follow_best_price
                and (stuck_to_webhook_price or abs(current_price - webhook_rounded_price) <= filters["tick_size"] / 2)
            ):
                stuck_to_webhook_price = True
                time.sleep(ORDER_UPDATE_SECONDS)
                continue

            if abs(current_price - next_price) > filters["tick_size"] / 2:
                client.futures_cancel_order(symbol=symbol, orderId=order_id)

                remaining_qty = round_qty(remaining_qty, filters["step_size"])
                if remaining_qty <= 0:
                    return

                print(
                    f"[{symbol}] Replacing order {order_id} @ {next_price} "
                    f"remaining={remaining_qty}"
                )
                pending_qty = remaining_qty
                if not follow_best_price and abs(next_price - webhook_rounded_price) <= filters["tick_size"] / 2:
                    pending_price = webhook_rounded_price
                order_id = None
                continue

        except Exception as exc:
            print(f"[{symbol}] Order update failed: {exc}")
            if is_rate_limit_error(exc):
                return

        time.sleep(ORDER_UPDATE_SECONDS)


# ----------------- Webhook Flow ----------------- #
# ----------------- Webhook Flow ----------------- #

def parse_webhook(data):
    if not isinstance(data, dict):
        raise ValueError("Invalid JSON payload")

    secret = data.get("secret", "")
    side = str(data.get("side", "")).lower()
    status = str(data.get("status", "")).lower()

    if secret != WEBHOOK_SECRET:
        raise ValueError("Invalid webhook secret")
    if side not in {"buy", "sell"}:
        raise ValueError("side must be buy or sell")
    if status not in {"entry", "exit"}:
        raise ValueError("status must be entry or exit")

    return {
        "symbol": str(data["symbol"]).upper(),
        "side": SIDE_BUY if side == "buy" else SIDE_SELL,
        "quantity": float(data["quantity"]),
        "price": float(data["price"]),
        "status": status,
    }


def place_managed_order(symbol, side, qty, webhook_price, stop_token, reduce_only=False):
    order_id, final_price, final_qty = place_maker_limit_with_retry(
        symbol,
        side,
        qty,
        webhook_price,
        reduce_only=reduce_only,
    )
    start_order_worker(symbol, side, order_id, webhook_price, stop_token, reduce_only)
    return final_price, final_qty


def place_best_managed_order(symbol, side, qty, stop_token, reduce_only=False):
    order_id, final_price, final_qty = place_best_maker_limit_with_retry(
        symbol,
        side,
        qty,
        reduce_only=reduce_only,
    )
    start_order_worker(symbol, side, order_id, final_price, stop_token, reduce_only, follow_best_price=True)
    return final_price, final_qty


def get_bot_state_snapshot():
    return {
        "enabled": bot_state["enabled"],
        "updated_at": format_ms(bot_state["updated_at"]),
        "message": bot_state["message"],
    }


def set_bot_enabled(enabled, message):
    bot_state.update({
        "enabled": enabled,
        "updated_at": now_ms(),
        "message": message,
    })
    return get_bot_state_snapshot()


def summarize_positions(positions):
    return [
        {
            "symbol": position["symbol"],
            "side": "LONG" if float(position["positionAmt"]) > 0 else "SHORT",
            "quantity": abs(float(position.get("positionAmt", "0"))),
            "entry_price": position.get("entryPrice", "0"),
            "mark_price": position.get("markPrice", "0"),
            "live_pnl": position.get("unRealizedProfit", "0"),
        }
        for position in positions
    ]


def exit_position_with_maker_order(symbol):
    position = get_position(symbol)
    if not position:
        return {"status": "no open position to exit", "symbol": symbol}

    position_side = get_position_side(position)
    exit_side = get_opposite_side(position_side)
    exit_qty = abs(float(position["positionAmt"]))
    stop_token = stop_order_workers()
    cancel_open_orders(symbol)
    final_price, final_qty = place_best_managed_order(
        symbol,
        exit_side,
        exit_qty,
        stop_token,
        reduce_only=False,
    )
    dashboard_cache.clear()
    return {
        "status": "exit order placed",
        "symbol": symbol,
        "side": exit_side,
        "quantity": final_qty,
        "price": final_price,
    }

def get_entry_order_quantity(symbol, payload_qty, side, position):
    if not position:
        print(
            f"[{symbol}] Flat position detected; overriding entry quantity "
            f"from {payload_qty} to fixed quantity {FIXED_POSITION_QUANTITY}"
        )
        return FIXED_POSITION_QUANTITY

    position_qty = abs(float(position["positionAmt"]))
    position_side = get_position_side(position)
    if position_side == side:
        return 0

    order_qty = position_qty + FIXED_POSITION_QUANTITY
    print(
        f"[{symbol}] Opposite position detected; overriding webhook quantity "
        f"from {payload_qty} to {order_qty} "
        f"(close {position_qty} + open fixed {FIXED_POSITION_QUANTITY})"
    )
    return order_qty


# ----------------- Stop Loss Flow ----------------- #

def is_stop_loss_active():
    with stop_loss_lock:
        return stop_loss_state["active"]


def calculate_loss_ticks(symbol, position):
    # Stop loss is measured by price distance from entry.
    # When STOP_LOSS_TICK_SIZE is unset, use the exchange PRICE_FILTER tick size.
    filters = get_symbol_filters(symbol)
    tick_size = STOP_LOSS_TICK_SIZE or filters["tick_size"]
    position_amt = float(position["positionAmt"])
    entry_price = float(position["entryPrice"])
    mark_price = float(position["markPrice"])

    if position_amt > 0:
        loss_ticks = (entry_price - mark_price) / tick_size
    else:
        loss_ticks = (mark_price - entry_price) / tick_size

    return max(0.0, loss_ticks), entry_price, mark_price


def set_stop_loss_active(entry_price, mark_price, loss_ticks):
    with stop_loss_lock:
        if stop_loss_state["active"]:
            return False

        stop_loss_state.update({
            "active": True,
            "order_id": None,
            "triggered_at": now_ms(),
            "entry_price": entry_price,
            "mark_price": mark_price,
            "loss_ticks": loss_ticks,
        })
        return True


def clear_stop_loss_state():
    with stop_loss_lock:
        stop_loss_state.update({
            "active": False,
            "order_id": None,
            "triggered_at": None,
            "entry_price": None,
            "mark_price": None,
            "loss_ticks": 0,
        })


def update_stop_loss_state(**changes):
    with stop_loss_lock:
        stop_loss_state.update(changes)


def cancel_stop_loss_order(symbol):
    order_id = stop_loss_state.get("order_id")
    if not order_id:
        return

    try:
        client.futures_cancel_order(symbol=symbol, orderId=order_id)
        print(f"[{symbol}] Cancelled stop-loss order {order_id}")
    except Exception as exc:
        raise_if_rate_limited(exc)
        print(f"[{symbol}] Stop-loss order {order_id} cancel skipped: {exc}")


def place_stop_loss_exit_order(symbol, position):
    # No reduceOnly here by request: exit is a plain opposite-side order
    # using the current open position quantity.
    position_side = get_position_side(position)
    exit_side = get_opposite_side(position_side)
    exit_qty = abs(float(position["positionAmt"]))
    maker_price = get_best_maker_price(symbol, exit_side)
    order_id, final_price, final_qty = place_limit(
        symbol,
        exit_side,
        exit_qty,
        maker_price,
        reduce_only=False,
        role="stop_loss_exit",
    )
    update_stop_loss_state(order_id=order_id)
    print(
        f"[{symbol}] Stop-loss exit order {order_id} placed "
        f"side={exit_side} qty={final_qty} price={final_price}"
    )
    return order_id


def manage_stop_loss_order(symbol, position):
    order_id = stop_loss_state.get("order_id")
    if not order_id:
        return place_stop_loss_exit_order(symbol, position)

    filters = get_symbol_filters(symbol)
    position_qty = round_qty(abs(float(position["positionAmt"])), filters["step_size"])
    position_side = get_position_side(position)
    exit_side = get_opposite_side(position_side)

    order = client.futures_get_order(symbol=symbol, orderId=order_id)
    status = order.get("status")
    original_qty = float(order.get("origQty", "0"))
    executed_qty = float(order.get("executedQty", "0"))
    remaining_qty = round_qty(max(0.0, original_qty - executed_qty), filters["step_size"])

    if status == "FILLED" or remaining_qty <= 0:
        print(f"[{symbol}] Stop-loss order {order_id} filled")
        update_stop_loss_state(order_id=None)
        return None

    if status in {"CANCELED", "EXPIRED", "REJECTED"}:
        print(f"[{symbol}] Stop-loss order {order_id} stopped with status={status}")
        update_stop_loss_state(order_id=None)
        return None

    next_price = round_price(get_best_maker_price(symbol, exit_side), filters["tick_size"])
    current_price = float(order["price"])

    # Because the order is not reduceOnly, keep its remaining quantity aligned
    # with the live position quantity and cancel it immediately once position is gone.
    qty_mismatch = abs(remaining_qty - position_qty) > filters["step_size"] / 2
    price_mismatch = abs(current_price - next_price) > filters["tick_size"] / 2

    if qty_mismatch or price_mismatch:
        client.futures_cancel_order(symbol=symbol, orderId=order_id)
        update_stop_loss_state(order_id=None)
        print(
            f"[{symbol}] Repricing stop-loss order {order_id} "
            f"next_price={next_price} live_qty={position_qty}"
        )
        return None

    return order_id


def stop_loss_monitor():
    symbol = STOP_LOSS_SYMBOL
    start_book_ticker_ws(symbol)
    last_order_update = 0

    while True:
        try:
            if not bot_state["enabled"]:
                time.sleep(STOP_LOSS_CHECK_SECONDS)
                continue

            position = get_position(symbol)

            if not position:
                if is_stop_loss_active():
                    cancel_stop_loss_order(symbol)
                    clear_stop_loss_state()
                    print(f"[{symbol}] Stop-loss exit complete; webhooks unlocked")
                time.sleep(STOP_LOSS_CHECK_SECONDS)
                continue

            loss_ticks, entry_price, mark_price = calculate_loss_ticks(symbol, position)
            update_stop_loss_state(
                entry_price=entry_price,
                mark_price=mark_price,
                loss_ticks=loss_ticks,
            )

            if not is_stop_loss_active() and loss_ticks >= STOP_LOSS_TICKS:
                if set_stop_loss_active(entry_price, mark_price, loss_ticks):
                    print(
                        f"[{symbol}] Stop loss triggered at {loss_ticks:.2f} ticks "
                        f"entry={entry_price} mark={mark_price}"
                    )
                    stop_order_workers()
                    cancel_open_orders(symbol)
                    last_order_update = 0

            if is_stop_loss_active():
                now = time.time()
                if now - last_order_update >= ORDER_UPDATE_SECONDS:
                    manage_stop_loss_order(symbol, position)
                    last_order_update = now

        except Exception as exc:
            print(f"[{symbol}] Stop-loss monitor failed: {exc}")
            if is_rate_limit_error(exc):
                time.sleep(max(ORDER_UPDATE_SECONDS, STOP_LOSS_CHECK_SECONDS))

        time.sleep(STOP_LOSS_CHECK_SECONDS)


def start_stop_loss_monitor():
    if not STOP_LOSS_ENABLED:
        return

    thread = threading.Thread(target=stop_loss_monitor, daemon=True)
    thread.start()
    print(
        f"[{STOP_LOSS_SYMBOL}] Stop-loss monitor started: "
        f"{STOP_LOSS_TICKS} ticks"
    )


DASHBOARD_HTML = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>TradePlacer Dashboard</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b0e11;
      --panel: #151a21;
      --panel-2: #1e2329;
      --line: #2b3139;
      --text: #eaecef;
      --muted: #848e9c;
      --yellow: #f0b90b;
      --green: #0ecb81;
      --red: #f6465d;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      background: var(--bg);
      color: var(--text);
      font-family: Arial, Helvetica, sans-serif;
      font-size: 14px;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      padding: 16px 20px;
      border-bottom: 1px solid var(--line);
      background: #0f1318;
    }
    h1 { margin: 0; font-size: 20px; font-weight: 700; }
    .controls { display: flex; align-items: center; gap: 8px; }
    .status-pill {
      min-height: 34px;
      display: inline-flex;
      align-items: center;
      padding: 0 10px;
      border: 1px solid var(--line);
      border-radius: 4px;
      background: var(--panel);
      color: var(--muted);
      white-space: nowrap;
    }
    .status-pill.running {
      border-color: rgba(14, 203, 129, 0.6);
      color: var(--green);
    }
    .status-pill.stopped {
      border-color: rgba(246, 70, 93, 0.6);
      color: var(--red);
    }
    input {
      width: 140px;
      height: 34px;
      padding: 0 10px;
      border: 1px solid var(--line);
      border-radius: 4px;
      background: var(--panel);
      color: var(--text);
      outline: none;
      text-transform: uppercase;
    }
    button {
      height: 34px;
      padding: 0 12px;
      border: 1px solid var(--line);
      border-radius: 4px;
      background: var(--panel-2);
      color: var(--text);
      cursor: pointer;
    }
    button.active {
      border-color: var(--yellow);
      color: var(--yellow);
    }
    button.danger {
      border-color: rgba(246, 70, 93, 0.7);
      color: var(--red);
    }
    button.success {
      border-color: rgba(14, 203, 129, 0.7);
      color: var(--green);
    }
    button:disabled {
      cursor: not-allowed;
      opacity: 0.55;
    }
    main { padding: 16px 20px 28px; }
    .tabs {
      display: flex;
      gap: 8px;
      margin-bottom: 16px;
      border-bottom: 1px solid var(--line);
      padding-bottom: 8px;
    }
    .tab-panel { display: none; }
    .tab-panel.active { display: block; }
    .grid {
      display: grid;
      grid-template-columns: minmax(0, 1fr);
      gap: 12px;
      width: 100%;
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 14px;
      min-width: 0;
      width: 100%;
    }
    .card-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 10px;
      margin-bottom: 12px;
    }
    .symbol { font-size: 16px; font-weight: 700; }
    .badge {
      padding: 3px 8px;
      border-radius: 4px;
      background: var(--panel-2);
      color: var(--muted);
      font-size: 12px;
      white-space: nowrap;
    }
    .buy, .long, .positive { color: var(--green); }
    .sell, .short, .negative { color: var(--red); }
    .rows { display: grid; gap: 8px; }
    .rows.compact {
      grid-template-columns: repeat(2, minmax(0, 1fr));
      column-gap: 18px;
    }
    .row {
      display: flex;
      justify-content: space-between;
      gap: 14px;
      border-top: 1px solid #20262e;
      padding-top: 8px;
    }
    .label { color: var(--muted); }
    .value {
      text-align: right;
      overflow-wrap: anywhere;
    }
    .subhead {
      color: var(--yellow);
      margin: 14px 0 8px;
      font-size: 12px;
      text-transform: uppercase;
    }
    .actions {
      display: flex;
      justify-content: flex-end;
      gap: 8px;
      margin: 12px 0 4px;
    }
    .empty {
      color: var(--muted);
      padding: 18px;
      border: 1px dashed var(--line);
      border-radius: 6px;
    }
    .error { color: var(--red); }
    @media (max-width: 640px) {
      header { align-items: flex-start; flex-direction: column; }
      .controls { width: 100%; flex-wrap: wrap; }
      input { flex: 1; min-width: 0; }
      .status-pill { width: 100%; justify-content: center; }
      .tabs { overflow-x: auto; }
      .grid { grid-template-columns: 1fr; }
      .rows.compact { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <header>
    <h1>TradePlacer Dashboard</h1>
    <div class="controls">
      <span id="botStatus" class="status-pill">Checking...</span>
      <input id="symbolInput" placeholder="Symbol" value="">
      <button id="refreshBtn">Refresh</button>
      <button id="botToggleBtn">Stop Bot</button>
    </div>
  </header>
  <main>
    <div class="tabs">
      <button class="tab active" data-tab="positions">Open Position</button>
      <button class="tab" data-tab="payloads">Payload History</button>
      <button class="tab" data-tab="trades">Trade History</button>
    </div>
    <section id="positions" class="tab-panel active"><div class="grid" id="positionsGrid"></div></section>
    <section id="payloads" class="tab-panel"><div class="grid" id="payloadsGrid"></div></section>
    <section id="trades" class="tab-panel"><div class="grid" id="tradesGrid"></div></section>
  </main>
  <script>
    const state = { tab: "positions", botEnabled: true, openPositions: [] };
    const $ = (id) => document.getElementById(id);

    function escapeHtml(value) {
      return String(value ?? "-").replace(/[&<>"']/g, (char) => ({
        "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#039;"
      }[char]));
    }

    function signedClass(value) {
      const number = Number(value);
      if (number > 0) return "positive";
      if (number < 0) return "negative";
      return "";
    }

    function card(title, badge, rows, extra = "") {
      return `<article class="card">
        <div class="card-head">
          <div class="symbol">${escapeHtml(title)}</div>
          <div class="badge">${escapeHtml(badge)}</div>
        </div>
        <div class="rows compact">${rows.map(([label, value, cls]) => `
          <div class="row"><span class="label">${escapeHtml(label)}</span><span class="value ${cls || ""}">${escapeHtml(value)}</span></div>
        `).join("")}</div>
        ${extra}
      </article>`;
    }

    async function getJson(url) {
      const res = await fetch(url);
      const body = await res.json();
      if (!res.ok) throw new Error(body.error || "Request failed");
      return body;
    }

    async function postJson(url, payload = {}) {
      const res = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const body = await res.json();
      if (!res.ok) throw new Error(body.error || body.message || "Request failed");
      return body;
    }

    function symbolQuery() {
      const value = $("symbolInput").value.trim().toUpperCase();
      return value ? `?symbol=${encodeURIComponent(value)}` : "";
    }

    function renderBotState(bot) {
      state.botEnabled = Boolean(bot.enabled);
      const status = $("botStatus");
      status.textContent = state.botEnabled ? "Bot Running" : "Bot Stopped";
      status.className = `status-pill ${state.botEnabled ? "running" : "stopped"}`;
      const toggle = $("botToggleBtn");
      toggle.textContent = state.botEnabled ? "Stop Bot" : "Start Bot";
      toggle.className = state.botEnabled ? "danger" : "success";
      toggle.title = bot.message || "";
    }

    async function loadBotState() {
      const data = await getJson("/api/bot-state");
      state.openPositions = data.open_positions || [];
      renderBotState(data.bot);
      return data;
    }

    async function loadPositions() {
      const grid = $("positionsGrid");
      grid.innerHTML = `<div class="empty">Loading open positions...</div>`;
      try {
        const data = await getJson(`/api/open-positions${symbolQuery()}`);
        if (!data.positions.length) {
          state.openPositions = [];
          grid.innerHTML = `<div class="empty">No open position found.</div>`;
          return;
        }
        state.openPositions = data.positions;
        grid.innerHTML = data.positions.map((item) => {
          const action = `<div class="actions">
            <button class="danger exit-position-btn" data-symbol="${escapeHtml(item.symbol)}">Exit Open Trade</button>
          </div>`;
          const orders = item.open_orders.length
            ? `<div class="subhead">Open Orders</div>` + item.open_orders.map((order) => card(
                `Order ${order.order_id}`,
                order.status,
                [
                  ["Side", order.side, String(order.side).toLowerCase()],
                  ["Price", order.price],
                  ["Quantity", order.quantity],
                  ["Filled", order.filled],
                  ["Role", order.role],
                  ["Created", order.created_time],
                  ["Filled Time", order.filled_time],
                ]
              )).join("")
            : `<div class="subhead">Open Orders</div><div class="empty">No open order.</div>`;
          const trade = item.latest_trade
            ? `<div class="subhead">Latest Fill</div><div class="rows">
                <div class="row"><span class="label">Price</span><span class="value">${escapeHtml(item.latest_trade.price)}</span></div>
                <div class="row"><span class="label">Quantity</span><span class="value">${escapeHtml(item.latest_trade.quantity)}</span></div>
                <div class="row"><span class="label">Role</span><span class="value">${escapeHtml(item.latest_trade.role)}</span></div>
                <div class="row"><span class="label">Filled Time</span><span class="value">${escapeHtml(item.latest_trade.time)}</span></div>
              </div>`
            : "";
          return card(
            item.symbol,
            item.side,
            [
              ["Position Qty", item.quantity],
              ["Entry Price", item.entry_price],
              ["Mark Price", item.mark_price],
              ["Live PNL", item.live_pnl, signedClass(item.live_pnl)],
            ],
            action + trade + orders
          );
        }).join("");
      } catch (err) {
        grid.innerHTML = `<div class="empty error">${escapeHtml(err.message)}</div>`;
      }
    }

    async function loadPayloads() {
      const grid = $("payloadsGrid");
      grid.innerHTML = `<div class="empty">Loading payload history...</div>`;
      try {
        const data = await getJson("/api/payload-history");
        if (!data.payloads.length) {
          grid.innerHTML = `<div class="empty">No payload received yet.</div>`;
          return;
        }
        grid.innerHTML = data.payloads.map((item) => card(
          item.symbol,
          item.status,
          [
            ["Side", item.side, String(item.side).toLowerCase()],
            ["Price", item.price],
            ["Quantity", item.quantity],
            ["Triggered", item.triggered_at],
          ]
        )).join("");
      } catch (err) {
        grid.innerHTML = `<div class="empty error">${escapeHtml(err.message)}</div>`;
      }
    }

    async function loadTrades() {
      const grid = $("tradesGrid");
      grid.innerHTML = `<div class="empty">Loading trade history...</div>`;
      try {
        const data = await getJson(`/api/trade-history${symbolQuery()}`);
        if (!data.trades.length) {
          grid.innerHTML = `<div class="empty">No USD-M Futures trades found. Enter the exact futures symbol, for example ETHUSDC or BTCUSDT.</div>`;
          return;
        }
        grid.innerHTML = data.trades.map((trade) => card(
          trade.symbol,
          trade.side,
          [
            ["Price", trade.price],
            ["Quantity", trade.quantity],
            ["Role", trade.role],
            ["Realized PNL (USDC)", trade.realized_pnl, signedClass(trade.realized_pnl)],
            ["Commission", `${trade.commission} ${trade.commission_asset}`],
            ["Time", trade.time],
            ["Order ID", trade.order_id],
          ]
        )).join("");
      } catch (err) {
        grid.innerHTML = `<div class="empty error">${escapeHtml(err.message)}</div>`;
      }
    }

    async function refresh(preserveScroll = true) {
      const y = window.scrollY;
      await loadBotState();
      if (state.tab === "positions") await loadPositions();
      if (state.tab === "payloads") await loadPayloads();
      if (state.tab === "trades") await loadTrades();
      if (preserveScroll) requestAnimationFrame(() => window.scrollTo(0, y));
    }

    async function toggleBot() {
      try {
        if (state.botEnabled) {
          const latest = await loadBotState();
          const openPositions = latest.open_positions || [];
          if (openPositions.length) {
            const details = openPositions.map((position) =>
              `${position.symbol} ${position.side} qty=${position.quantity} pnl=${position.live_pnl}`
            ).join("\\n");
            const ok = confirm(
              `Open position detected.\\n\\n${details}\\n\\nStopping the bot will stop webhook trade execution and order management. Open positions may remain exposed and can cause unwanted loss. Continue?`
            );
            if (!ok) return;
          }
          const data = await postJson("/api/bot/stop");
          renderBotState(data.bot);
          alert(data.warning || data.bot.message);
        } else {
          const data = await postJson("/api/bot/start");
          renderBotState(data.bot);
        }
        await refresh();
      } catch (err) {
        alert(err.message);
      }
    }

    async function exitOpenTrade(symbol) {
      const ok = confirm(
        `Exit open trade for ${symbol}?\\n\\nThis will cancel open orders and place a managed post-only maker exit order at the best bid/ask.`
      );
      if (!ok) return;

      try {
        const data = await postJson("/api/exit-position", { symbol });
        alert(JSON.stringify(data, null, 2));
        await refresh();
      } catch (err) {
        alert(err.message);
      }
    }

    document.querySelectorAll(".tab").forEach((button) => {
      button.addEventListener("click", async () => {
        document.querySelectorAll(".tab").forEach((item) => item.classList.remove("active"));
        document.querySelectorAll(".tab-panel").forEach((item) => item.classList.remove("active"));
        button.classList.add("active");
        state.tab = button.dataset.tab;
        $(state.tab).classList.add("active");
        await refresh();
      });
    });

    $("refreshBtn").addEventListener("click", () => refresh());
    $("botToggleBtn").addEventListener("click", toggleBot);
    $("symbolInput").addEventListener("change", refresh);
    document.addEventListener("click", (event) => {
      const button = event.target.closest(".exit-position-btn");
      if (!button) return;
      exitOpenTrade(button.dataset.symbol);
    });
    refresh(false);
  </script>
</body>
</html>
"""


@app.route("/")
def dashboard():
    return render_template_string(DASHBOARD_HTML)


@app.route("/api/open-positions")
def api_open_positions():
    try:
        return jsonify({"positions": build_open_position_cards(get_dashboard_symbol())}), 200
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/api/payload-history")
def api_payload_history():
    return jsonify({
        "payloads": [
            {
                "triggered_at": format_ms(item["triggered_at"]),
                "symbol": item["symbol"],
                "side": item["side"],
                "quantity": item["quantity"],
                "price": item["price"],
                "status": item["status"],
            }
            for item in payload_history
        ]
    }), 200


@app.route("/api/trade-history")
def api_trade_history():
    try:
        symbol = get_dashboard_symbol()
        if not symbol:
            return jsonify({"trades": []}), 200

        limit = int(request.args.get("limit", TRADE_HISTORY_LIMIT))
        trades = get_trade_history_snapshot(symbol, limit)
        return jsonify({
            "symbol": symbol,
            "market": "USD-M Futures",
            "trades": [
                {
                    "symbol": trade.get("symbol", symbol),
                    "side": get_trade_side(trade),
                    "price": trade.get("price", "0"),
                    "quantity": trade.get("qty", "0"),
                    "role": "Maker" if trade.get("maker") else "Taker",
                    "realized_pnl": trade.get("realizedPnl", "0"),
                    "commission": trade.get("commission", "0"),
                    "commission_asset": trade.get("commissionAsset", ""),
                    "time": format_ms(trade.get("time")),
                    "order_id": trade.get("orderId", "-"),
                }
                for trade in trades
            ],
        }), 200
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.route("/api/bot-state")
def api_bot_state():
    try:
        positions = get_open_positions_snapshot("")
        return jsonify({
            "bot": get_bot_state_snapshot(),
            "open_positions": summarize_positions(positions),
        }), 200
    except Exception as exc:
        return jsonify({
            "bot": get_bot_state_snapshot(),
            "open_positions": [],
            "warning": f"Unable to check open positions: {exc}",
        }), 200


@app.route("/api/bot/start", methods=["POST"])
def api_bot_start():
    with lock:
        return jsonify({
            "bot": set_bot_enabled(True, "Bot is accepting webhook payloads."),
        }), 200


@app.route("/api/bot/stop", methods=["POST"])
def api_bot_stop():
    with lock:
        set_bot_enabled(False, "Bot is stopping automated execution.")
        stop_order_workers()
        dashboard_cache.clear()
        try:
            positions = get_open_positions_snapshot("")
            for position in positions:
                cancel_open_orders(position["symbol"])
        except Exception as exc:
            positions = []
            warning = f"Bot stopped, but open positions could not be checked: {exc}"
        else:
            warning = (
                "Bot stopped while open positions exist. These positions may remain exposed "
                "and unmanaged, which can cause unwanted loss."
                if positions else
                "Bot stopped. No open positions were detected."
            )

        return jsonify({
            "bot": set_bot_enabled(False, warning),
            "open_positions": summarize_positions(positions),
            "warning": warning,
        }), 200


@app.route("/api/exit-position", methods=["POST"])
def api_exit_position():
    with lock:
        try:
            data = request.get_json(silent=True) or {}
            symbol = str(data.get("symbol") or get_dashboard_symbol()).strip().upper()
            if not symbol:
                return jsonify({"error": "symbol is required"}), 400

            result = exit_position_with_maker_order(symbol)
            return jsonify(result), 200
        except Exception as exc:
            return jsonify({"error": str(exc)}), 500


@app.route("/webhook", methods=["POST"])
def webhook():
    global webhook_msg

    with lock:
        try:
            data = request.get_json(silent=True)
            webhook_msg = data or {}
            if not bot_state["enabled"]:
                return jsonify({
                    "status": "skipped: bot stopped",
                    "message": bot_state["message"],
                }), 423

            payload = parse_webhook(webhook_msg)
            payload_history.insert(0, {
                "triggered_at": now_ms(),
                "symbol": payload["symbol"],
                "side": payload["side"],
                "quantity": payload["quantity"],
                "price": payload["price"],
                "status": payload["status"],
                "raw": webhook_msg,
            })
            del payload_history[PAYLOAD_HISTORY_LIMIT:]

            symbol = payload["symbol"]
            side = payload["side"]
            qty = payload["quantity"]
            webhook_price = payload["price"]
            status = payload["status"]

            # While stop loss is force-exiting its configured symbol, ignore new payload trades
            # so a fresh entry cannot fight the exit order.
            if symbol == STOP_LOSS_SYMBOL and is_stop_loss_active():
                return jsonify({"status": "skipped: stop loss exit active"}), 200

            start_book_ticker_ws(symbol)
            stop_token = stop_order_workers()
            cancel_open_orders(symbol)
            ensure_leverage(symbol)

            position = get_position(symbol)
            position_side = get_position_side(position) if position else None

            if status == "entry" and position_side == side:
                return jsonify({"status": "skipped: already in same direction"}), 200

            if status == "exit":
                if not position:
                    return jsonify({"status": "no open position to exit"}), 200

                exit_side = get_opposite_side(position_side)
                exit_qty = abs(float(position["positionAmt"]))
                final_price, final_qty = place_best_managed_order(
                    symbol,
                    exit_side,
                    exit_qty,
                    stop_token,
                    reduce_only=False,
                )
                return jsonify(
                    {
                        "status": "exit order placed",
                        "side": exit_side,
                        "quantity": final_qty,
                        "price": final_price,
                    }
                ), 200

            order_qty = get_entry_order_quantity(symbol, qty, side, position)
            final_price, final_qty = place_managed_order(
                symbol,
                side,
                order_qty,
                webhook_price,
                stop_token,
                reduce_only=False,
            )

            response_status = "entry order placed"
            if position_side and position_side != side:
                response_status = "opposite entry order placed"

            return jsonify(
                {
                    "status": response_status,
                    "side": side,
                    "quantity": final_qty,
                    "price": final_price,
                }
            ), 200

        except ValueError as exc:
            print(f"Invalid webhook: {exc}")
            return jsonify({"error": str(exc)}), 400
        except Exception as exc:
            print(f"Error: {exc}")
            return jsonify({"error": str(exc)}), 500


@app.route("/ping")
def ping():
    return {"status": "alive"}, 200


@app.route("/msg")
def msg():
    return webhook_msg, 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    start_stop_loss_monitor()
    app.run(host="0.0.0.0", port=port)
