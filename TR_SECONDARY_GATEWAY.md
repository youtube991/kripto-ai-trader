# Isolated Binance TR secondary market-data gateway

This gateway is intentionally separate from the production app and the existing Oregon gateway. It requests **Binance TR native candles only**; it never substitutes prices or candles from another exchange.

## Render service configuration

Create a new Web Service from this repository after reviewing and merging the PR. Do not change the existing app or gateway.

- **Name:** `kripto-tr-secondary-market-gateway`
- **Branch:** `main` (after the PR is approved and merged)
- **Region:** Frankfurt
- **Root directory:** leave blank
- **Build command:** `pip install -r requirements.txt`
- **Start command:** `gunicorn tr_market_data_service:app --workers 1 --threads 2 --bind 0.0.0.0:$PORT`
- **Health check path:** `/health`
- **Environment:** `TR_SECONDARY_DATA_SERVICE_TOKEN` = a newly generated long random secret

The service has its own cache and conservative request spacing. It respects Binance `Retry-After` responses and reports HTTP 418/429/451 without trying to evade exchange restrictions.

## Optional app integration

Only after the new service is deployed and its `/health` endpoint is healthy, configure these two environment variables on the main app:

- `TR_SECONDARY_DATA_SERVICE_URL` = the new service's HTTPS URL
- `TR_SECONDARY_DATA_SERVICE_TOKEN` = the same secret configured on the new service

If either value is absent, the existing production path is unchanged. The app tries the existing TR collector first, then this secondary collector, then its existing guarded fallbacks. The existing Global feed, TR WebSocket streams, positions, and database are not modified by this adapter.

## Important limitation

A separate Frankfurt service has a different deployment origin from the existing Oregon collector, but Binance may still return HTTP 418, 429, or 451. A new origin is not a guarantee of access. If Binance returns 451, the service reports that restriction and does not attempt to route around it. If it returns 418/429, it honors the cooldown. Verify the service's live health and a real Binance TR candle response before enabling it in the app.
