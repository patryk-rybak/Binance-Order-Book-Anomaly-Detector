# Binance Order Book Anomaly Detector

A streaming system using Kafka and Flink to detect order book anomalies from Binance public market data (`diffDepth`), send alerts to Telegram, and store alerts in PostgreSQL.

## Quick Start

### Requirements

- Docker and Docker Compose
- internet access (Binance WebSocket and Telegram API)
- Telegram account to create and own a bot

### Create a Telegram Bot with `@BotFather`

1. Open Telegram on your own account.
2. Search for `@BotFather`.
3. Start the chat and send `/start`.
4. Send `/newbot`.
5. Enter a display name (for example: `Market Alerts Bot`).
6. Enter a bot username ending with `bot` (for example: `my_market_alerts_bot`).
7. BotFather returns an API token. Save it as `TELEGRAM_BOT_TOKEN`.

### Get `TELEGRAM_CHAT_ID`

Simple method:

1. Open chat with your new bot.
2. Send any message, for example `hello`.
3. Run (replace token):

```bash
curl "https://api.telegram.org/bot<TELEGRAM_BOT_TOKEN>/getUpdates"
```

4. Find `chat.id` in the response and use it as `TELEGRAM_CHAT_ID`.

### Environment Configuration

Modify a local `.env` file in project root and add:

```env
TELEGRAM_BOT_TOKEN=your_bot_token_from_botfather
TELEGRAM_CHAT_ID=your_chat_id
```

### Run the Project

```bash
docker compose up -d --build
```

### Shutdown the Project
```bash
docker compose down -v
```

## More About the Project

### Architecture

The system has two main downstream flows after detection:

`Binance WebSocket -> Kafka (raw_orderbook_diff) -> Flink -> Kafka (anomaly_alerts)`

`Kafka (anomaly_alerts) -> Telegram Notifier`

`Kafka (anomaly_alerts) -> DB Writer -> PostgreSQL (market_alerts)`

### System Components

#### 1) Producer

File: `producer/binance_depth_to_kafka.py`

- connects to Binance public stream (`<symbol>@depth@100ms`),
- receives order book diff events,
- normalizes each event to JSON,
- publishes events to Kafka topic `raw_orderbook_diff`,
- handles auto-reconnect when the exchange connection drops.

#### 2) Kafka and Topic Initialization

File: `docker-compose.yml` (`kafka`, `kafka-init`)

- `kafka` stores and buffers the event stream,
- `kafka-init` creates required topics:
  - `raw_orderbook_diff`
  - `anomaly_alerts`

#### 3) Flink Job

File: `market-monitor-flink/src/main/java/com/market/monitor/AnomalyDetectorJob.java`

- reads from `raw_orderbook_diff`,
- extracts ASK volume from incoming events,
- aggregates volume per symbol in a 5-second window,
- triggers anomaly when aggregated volume exceeds threshold (`ALERT_THRESHOLD`),
- publishes alert JSON into `anomaly_alerts`.

#### 4) Telegram Notifier

File: `notifier/kafka_alerts_to_telegram.py`

- consumes alerts from `anomaly_alerts`,
- formats alert message text,
- sends messages via Telegram Bot API (`sendMessage`).

#### 5) DB Writer

File: `alert-db-writer/kafka_alerts_to_postgres.py`

- consumes alerts from `anomaly_alerts`,
- maps JSON fields to `market_alerts` table columns,
- writes rows into PostgreSQL,
- uses `ON CONFLICT (id) DO NOTHING` for idempotent inserts.

#### 6) PostgreSQL

Schema: `db/init/001_market_alerts.sql`

<!-- Table `market_alerts` stores:

- `id`,
- `symbol`,
- `window_start`, `window_end`,
- `score`,
- `suspicious_side`,
- `notional_usdt`,
- `description`,
- `created_at`. -->


### Configuration Reference

#### Producer

- `KAFKA_BOOTSTRAP_SERVERS` (default: `kafka:9092`)
- `KAFKA_TOPIC` (default: `raw_orderbook_diff`)
- `SYMBOLS` (default: `btcusdt,ethusdt`)
- `DEPTH_SPEED` (default: `100ms`)
- `RECONNECT_DELAY_SEC` (default: `3`)

#### Flink job

- `KAFKA_BOOTSTRAP_SERVERS` (default: `kafka:9092`)
- `KAFKA_SOURCE_TOPIC` (default: `raw_orderbook_diff`)
- `KAFKA_ALERT_TOPIC` (default: `anomaly_alerts`)
- `KAFKA_GROUP_ID` (default: `flink-anomaly-group`)
- `ALERT_THRESHOLD` (default: `100`)
- `ALERT_WINDOW_SECONDS` (default: `5`)

#### Telegram notifier

- `KAFKA_BOOTSTRAP_SERVERS` (default: `kafka:9092`)
- `KAFKA_ALERT_TOPIC` (default: `anomaly_alerts`)
- `KAFKA_GROUP_ID` (default: `telegram-notifier-group`)
- `TELEGRAM_BOT_TOKEN` (required)
- `TELEGRAM_CHAT_ID` (required)
- `TELEGRAM_ENABLED` (default: `true`)
- `RETRY_DELAY_SEC` (default: `3`)
- `TELEGRAM_HTTP_TIMEOUT_SEC` (default: `10`)

#### DB writer

- `KAFKA_BOOTSTRAP_SERVERS` (default: `kafka:9092`)
- `KAFKA_ALERT_TOPIC` (default: `anomaly_alerts`)
- `KAFKA_GROUP_ID` (default: `alert-db-writer-group`)
- `POSTGRES_HOST` (default: `postgres`)
- `POSTGRES_PORT` (default: `5432`)
- `POSTGRES_DB` (default: `market_monitor`)
- `POSTGRES_USER` (default: `app`)
- `POSTGRES_PASSWORD` (default: `app`)
- `RETRY_DELAY_SEC` (default: `3`)

### Alert and Score Logic

Current implementation:

- Flink sums ASK volume over `ALERT_WINDOW_SECONDS`,
- alert is emitted when sum > `ALERT_THRESHOLD`,
- `suspiciousSide = ASK`,
- `notionalUsdt = totalAskVolume` (MVP simplification),
- `score = notionalUsdt / threshold`.

### Troubleshooting

#### Telegram messages are not arriving

Check:

- `.env` exists and contains valid values,
- `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` are correct,
- you already sent at least one message to the bot,
- `telegram-notifier` logs for API errors.
