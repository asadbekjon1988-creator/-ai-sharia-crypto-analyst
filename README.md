# AI Sharia Crypto Analyst

Telegram bot for educational analysis of spot-market crypto pairs. It is for one owner (set by OWNER_CHAT_ID); other chats are ignored.

## Safety and scope
- The bot never places trades, holds funds, requests exchange API keys, or sets a personal investment amount.
- It does not issue fatwas or independently certify Sharia compliance.
- Market labels are observations, not buy/sell signals or personalized recommendations.
- Indicators and estimated support/resistance can be wrong; no outcome is guaranteed.

## Sharia review status
- `sharia_whitelist.json` holds the human-reviewed list (reviewer, review date, source). It is currently empty.
- The running code does NOT yet enforce this whitelist. Pairs are checked against the watchlist stored in PostgreSQL, which is seeded from `market_watchlist.json`. Those pairs are a user-provided educational watchlist, not a compliance list.
- Reports state that Sharia compliance is not automatically confirmed.

## Commands
- `/start`, `/help`: welcome and command list
- `/list`: current watchlist
- `/add ETHUSDT`, `/remove DOGEUSDT`: edit the watchlist (only coins in the supported list can be added)
- `/check BTCUSDT`: single-pair educational report (15m, 1h, 4h, 1d)
- `/scan`: report for up to 10 watchlist pairs
- `/data BTCUSDT`: current price and data age
- `/alert BTCUSDT 60000 [above|below]`, `/alerts`, `/cancel 2`: price alerts
- `/time 09:30`: set daily report time (Tashkent). Shows the current time if no argument is given. Takes effect immediately.
- `/journal [SYMBOL] note`, `/journal`: decision journal (last 10 entries)
- `/backtest BTCUSDT 4H 30`: historical educational backtest (bar: 15m, 1H, 4H, 1D; days: 1 to 365)
- `/learn`: short glossary of indicators and risk

## Analysis
Each timeframe report includes trend, EMA20/EMA50, RSI14, MACD, estimated support/resistance, and relative volume. Labels include `Kuzatish`, `Ehtiyotkor kuzatish`, and `Momentum belgilari kuzatilmoqda (tasdiqlanmagan)`. A multi-timeframe consensus is shown when at least 3 of 4 timeframes have fresh data.

The bot does not calculate a personal entry price, stop loss, take profit, position size, or investment amount.

## Monitoring and reports
- Every 10 minutes: checks up to 10 watchlist pairs and notifies on 4h status changes; checks price alerts.
- Daily: market digest and technical report at the time set by `/time` (default 08:00 Tashkent).

## Data and storage
- Prices and candles: CoinGecko (prices, OHLC) and OKX public API (candles, funding, open interest, order book).
- PostgreSQL stores watchlist, alerts, settings, and journal.
- `backtest.py` is the backtest used by `/backtest`. `backtest/signal_backtest.py` is a separate script with fee assumptions; it is not connected to the bot.

## Environment variables
- `BOT_TOKEN`: Telegram bot token (secret)
- `OWNER_CHAT_ID`: the only chat allowed to use the bot
- `DATABASE_URL`: PostgreSQL connection string
- `COINGECKO_API_KEY`: CoinGecko demo API key
- `PORT` (optional): health endpoint port, default 10000

Never put secrets in source code, logs, or chat.

## Deploy
Render web service, Python 3.12.8, polling mode with a lightweight HTTP health endpoint. Start command: `python app.py`. Free-tier PostgreSQL databases expire on their set date; check the expiry in Render.
