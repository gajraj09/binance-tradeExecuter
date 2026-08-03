# Binance Webhook TradePlacer

Binance Webhook TradePlacer is a Flask backend for algo trading that receives authenticated trading webhooks, places managed post-only maker limit orders on Binance USD-M Futures, and exposes a browser dashboard for monitoring open positions, recent payloads, and trade history.

Its main execution goal is to avoid taker fees. Instead of sending market orders, the backend places post-only limit orders at maker-friendly prices using the current best bid or best ask, then keeps managing the order until it fills or needs to be replaced.

## Dashboard

### Open Position

Displays the current futures position, live PNL, latest fill information, and any active maker orders.

![Open Position Dashboard](docs/screenshots/dashboard-open-position.png)

---

### Payload History

Shows recently received webhook payloads, including entry and exit signals, side, quantity, trigger time, and price.

![Payload History Dashboard](docs/screenshots/dashboard-payload-history.png)

---

### Trade History

Displays recent Binance Futures trade fills, including execution price, realized PNL, commission, order ID, and execution time.

![Trade History Dashboard](docs/screenshots/dashboard-trade-history.png)

## What It Does

- Accepts `POST /webhook` payloads containing `symbol`, `side`, `quantity`, `price`, `status`, and `secret`.
- Validates the payload secret against `WEBHOOK_SECRET`.
- Cancels existing open orders for the webhook symbol before placing the next managed order.
- Places post-only maker limit orders using Binance Futures best bid/ask data.
- Uses best bid/ask based pricing to help orders rest on the book instead of crossing the spread as taker orders.
- Reprices active managed orders until they fill, stop, or reach the webhook target price.
- Helps save taker fees by avoiding market orders and immediate-taking limit orders.
- Uses `FIXED_POSITION_QUANTITY` to target an exact final position size for entry webhooks, including opposite-side reversals.
- Supports entry and exit payloads.
- Optionally changes Binance Futures leverage when `CHANGE_LEVERAGE=true`.
- Runs a symbol-specific stop-loss monitor that exits the configured symbol after a configured tick loss.
- Provides dashboard APIs and a web dashboard at `/`.
- Includes dashboard controls to start/stop webhook execution and manually exit an open trade with a managed maker limit order.

## Configuration

Create a local `.env` file from `.env.example` and fill in your private values:

```bash
copy .env.example .env
```

Important variables:

| Variable | Purpose |
| --- | --- |
| `API_KEY` | Binance API key with USD-M Futures permissions. |
| `API_SECRET` | Binance API secret. |
| `WEBHOOK_SECRET` | Shared secret required in each webhook payload. |
| `TRADING_SYMBOL` | Default trading pair, for example `XRPUSDC`. |
| `DEFAULT_DASHBOARD_SYMBOL` | Symbol shown by the dashboard when no query symbol is provided. |
| `LEVERAGE` | Futures leverage value used when leverage changes are enabled. |
| `CHANGE_LEVERAGE` | Set `true` to call Binance leverage-change API before trading a symbol. |
| `FIRST_POSITION_QUANTITY` | Legacy fallback quantity used when `FIXED_POSITION_QUANTITY` is not set. |
| `FIXED_POSITION_QUANTITY` | Target final position quantity for entry webhooks. Reversals close the live position and open this fixed quantity in the webhook direction. |
| `STOP_LOSS_ENABLED` | Enables or disables the background stop-loss monitor. |
| `STOP_LOSS_SYMBOL` | Symbol watched by stop loss. Keep it the same as `TRADING_SYMBOL` for single-symbol trading. |
| `STOP_LOSS_TICKS` | Loss threshold measured in exchange price ticks. |
| `STOP_LOSS_TICK_SIZE` | Optional manual tick size. Use `0` to read Binance tick size automatically. |
| `ORDER_UPDATE_SECONDS` | Delay between order status/reprice checks. |
| `TRADE_HISTORY_LIMIT` | Number of recent trades returned by the dashboard API. |

The local `.env` file is ignored by Git. Commit `.env.example`, not `.env`.

## Binance API Setup

Create API credentials from your Binance account and add them to `.env`:

```env
API_KEY=your_binance_api_key
API_SECRET=your_binance_api_secret
```

Recommended Binance API settings:

- Enable Futures trading permissions for the API key.
- Do not enable withdrawal permissions.
- Add IP whitelist restrictions in Binance API Management.
- Whitelist the public IP address of the server where this backend is running.
- If running locally for testing, whitelist your current public IP address.
- Keep `.env` private and never push real API keys to GitHub.

## Webhook Payload

Send webhooks to:

```text
POST /webhook
Content-Type: application/json
```

When running locally, the webhook URL is:

```text
http://localhost:5000/webhook
```

If you deploy the backend to a server, use:

```text
https://your-domain.com/webhook
```

Example entry:

```json
{
  "symbol": "XRPUSDC",
  "side": "buy",
  "quantity": 5,
  "price": 0.6,
  "status": "entry",
  "secret": "replace_with_your_webhook_secret"
}
```

Example exit:

```json
{
  "symbol": "XRPUSDC",
  "side": "sell",
  "quantity": 5,
  "price": 0.6,
  "status": "exit",
  "secret": "replace_with_your_webhook_secret"
}
```

`side` must be `buy` or `sell`. `status` must be `entry` or `exit`.

## Maker-Only Execution

The backend is designed for maker-first algo execution:

- Buy entries are priced from the best bid side when possible.
- Sell entries are priced from the best ask side when possible.
- Orders use Binance post-only behavior through `GTX`, so orders that would immediately take liquidity are rejected instead of paying taker fees.
- The order worker monitors and replaces managed orders so they can continue following the market while remaining maker-style limit orders.

This makes the project suitable as a webhook backend for TradingView, custom signal engines, and other automated strategies where fee control and maker execution matter.

## Running Locally

Install dependencies:

```bash
pip install -r requirements.txt
```

Start the Flask app:

```bash
python app.py
```

Open the dashboard:

```text
http://localhost:5000/
```

Health check:

```text
http://localhost:5000/ping
```

## Dashboard Endpoints

| Endpoint | Description |
| --- | --- |
| `/` | Web dashboard. |
| `/api/open-positions?symbol=XRPUSDC` | Open futures positions and active orders. |
| `/api/payload-history` | Recently received webhook payloads. |
| `/api/trade-history?symbol=XRPUSDC` | Recent Binance Futures trade fills. |
| `/ping` | Basic health check. |
| `/msg` | Last received webhook payload. |

## Dashboard Controls

The dashboard includes operational controls for live trading:

- `Stop Bot` stops webhook trade execution, pauses automated stop-loss execution, stops local order workers, and cancels open orders for detected open-position symbols.
- If open positions exist, the dashboard warns that stopping the bot can leave positions exposed and may cause unwanted loss.
- `Start Bot` resumes webhook payload execution.
- `Exit Open Trade` places a managed post-only maker exit order for the selected open position.
- Dashboard refresh is manual to avoid interrupting review of open positions, payloads, and trade history while scrolling.

All displayed timestamps use Indian Standard Time, `UTC+05:30 IST`, suitable for Mumbai and Chennai local time.

## Safety Notes

This project can place real Binance Futures orders. Use small sizes while testing, keep API keys private, restrict API key permissions where possible, and confirm that your symbol, leverage, stop-loss, and quantity settings match your intended risk before exposing the webhook publicly.
