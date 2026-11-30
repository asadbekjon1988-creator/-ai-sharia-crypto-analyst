# AI Sharia Crypto Analyst

Telegram bot for educational analysis of spot-market crypto pairs.

## Safety and scope
- The bot never places trades, holds funds, requests exchange API keys, or sets a personal investment amount.
- It analyzes only pairs in \`sharia_whitelist.json\` with human-entered reviewer, date, and source.
- It does not issue fatwas or independently certify Sharia compliance.
- Market labels are observations, not buy/sell signals or personalized recommendations.
- Indicators and estimated support/resistance can be wrong; no outcome is guaranteed.

## Commands
- \`/start\`, \`/help\` — welcome and help
- \`/list\` — manually reviewed allowlist
- \`/check BTCUSDT\` — 4h and 1d educational analysis
- \`/scan\` — analyze up to 10 reviewed pairs
- \`/learn\` — RSI, MACD, EMA, limit orders, and risk glossary
- \`/subscribe\` — status-change alerts and daily report at 08:00 Tashkent time
- \`/unsubscribe\` — stop notifications

## Analysis
Reports include trend, EMA20/EMA50, RSI14, MACD, estimated support/resistance, relative volume, and neutral labels: \`Kuzatish\`, \`Shartlar shakllanmoqda (faqat kuzatuv)\`, \`Ehtiyotkor kuzatish\`, \`Noaniq\`.

The bot does not calculate a personal entry price, stop loss, take profit, position size, or investment amount. It explains limit orders but does not recommend a limit price.

## Add a reviewed asset
Only add an asset after an independent, reliable Sharia screening review. Record reviewer, date, and exact source. The example below is a schema only, not an approved coin:

\`\`\`json
{
  "assets": [
    {
      "symbol": "EXAMPLEUSDT",
      "reviewed": true,
      "reviewer": "Human reviewer",
      "review_date": "YYYY-MM-DD",
      "source": "Title and URL of screening source"
    }
  ]
}
\`\`\`

## Notifications
Subscribers are stored in \`subscribers.json\` on the service filesystem. On free/ephemeral hosting this local file may be lost after restart or redeploy; persistent storage is needed for durable subscriptions.

## Deploy
Set \`BOT_TOKEN\` as a secret environment variable in Render. Never put the token in source code, logs, or chat. The service uses polling and a lightweight HTTP health endpoint.
