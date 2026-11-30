# AI Sharia Crypto Analyst

Telegram bot for educational technical analysis of spot-market crypto pairs.

## Important boundaries
- The bot is analysis-only. It never places trades, holds funds, or requests exchange API keys.
- It analyzes only symbols explicitly entered in `sharia_whitelist.json` after a human review.
- An allowlist entry records who reviewed the asset, the review date, and the source. The bot does not issue fatwas or independently certify Sharia compliance.
- Technical indicators are informational, not financial advice or a guarantee of outcomes.

## Commands
- `/start` — welcome message
- `/help` — command guide
- `/list` — list manually allowlisted symbols
- `/check BTCUSDT` — analyze an allowlisted spot pair
- `/scan` — analyze all allowlisted pairs

## Add an asset
Edit `sharia_whitelist.json` and add an entry such as:

```json
{
  "assets": [
    {
      "symbol": "BTCUSDT",
      "reviewed": true,
      "reviewer": "Human reviewer",
      "review_date": "2026-11-30",
      "source": "Record the Sharia screening source and its URL/title"
    }
  ]
}
```

Only add an asset after checking a reliable Sharia screening source yourself. Keep the review date and source current. This is a record of a human review, not a ruling by this bot.

## Run locally
1. Install Python 3.11 or newer.
2. Run `pip install -r requirements.txt`.
3. Set the `BOT_TOKEN` environment variable using the token from BotFather.
4. Run `python app.py`.

## Deploy on Render
Create a Background Worker from this repository. Render can use `render.yaml`; add `BOT_TOKEN` as a secret environment variable. The free availability and sleep behavior of Render plans can change, so check the current plan details in your dashboard.
