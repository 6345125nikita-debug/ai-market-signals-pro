# AI Market Signals PRO — starter

This starter is a Telegram webhook bot. It currently provides on-demand technical analysis
for Binance spot crypto pairs only.

## Not included yet
- BinoDex quotes or OTC feeds
- Forex, stocks, commodities
- Binary/digital option expiry recommendations
- Automatic trade execution

Binance prices are not interchangeable with broker OTC prices. Signals are educational
indicators, not guaranteed predictions.

## Deploy
1. Create a GitHub repository and upload these files to its root.
2. In Render, create a Web Service from that repository.
3. Set `BOT_TOKEN` to a newly rotated Telegram bot token.
4. Set `WEBHOOK_SECRET` to a random string (letters/numbers, 32+ chars).
5. Deploy and copy the service URL, e.g. `https://your-service.onrender.com`.
6. Set the Telegram webhook from a trusted terminal or a private setup tool:
   `https://api.telegram.org/bot<TOKEN>/setWebhook?url=https://your-service.onrender.com/telegram&secret_token=<WEBHOOK_SECRET>`

Do not put the bot token in GitHub or share it in chat.

## Commands
- `/start`
- `/signal`
- `/signal ETHUSDT 15m`

Render free web services can sleep after inactivity; they are not guaranteed 24/7.
