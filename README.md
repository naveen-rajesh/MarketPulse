# Market Pulse

Streaming anomaly detection on market data. Trades come in live, get rolled
into 1-second ticks, and run through a detector that combines a rolling
statistical baseline, a CUSUM drift test and an LSTM autoencoder. Anything odd
lands on a desk page with the reason it fired, and, if you opt in, as a
notification when it's big enough to matter.

The full pipeline version puts Kafka in the middle (keyed by symbol), archives
every tick to S3 so any day can be replayed, and sends alerts through a
Lambda + SNS on AWS.

The desk has two rooms:

- **Live market**: real US stock trades while the market is open (Finnhub/IEX),
  real crypto trades from Coinbase while it's closed, so there's always something
  live. Add your own tickers or coins; your board is saved in your browser.
- **Drill room**: a synthetic market where you can crash a stock, flood its
  volume, freeze its feed or bleed it slowly, and watch how fast it gets caught.

![drill room](docs/desk.png)

```
            ┌──────────────┐   ticks.raw (keyed by symbol, 6 partitions)
 synthetic ─┤    ingest    ├──────────────┬─────────────────────┐
 or Yahoo   └──────────────┘              │                     │
                                   ┌──────▼──────┐       ┌──────▼──────┐
                                   │  archiver   │       │  detector   │ x N replicas
                                   └──────┬──────┘       └──────┬──────┘
                                          │ gz NDJSON           │ anomalies
                                   ┌──────▼──────┐       ┌──────▼──────┐
                                   │  S3 / MinIO │       │ desk  (SSE) │
                                   └──────┬──────┘       │ Lambda→SNS  │
                                          │ replay       └─────────────┘
                                          └──────► back into Kafka
```

## Run it

The quickest way to see it, with no Kafka and no Docker:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python -m marketpulse.dashboard               # http://localhost:8050
```

With no key the live room streams crypto from Coinbase (no key, open 24/7).
Add a free key from finnhub.io and it switches to US stocks whenever the
market is open (9:30–16:00 New York time, weekdays):

```bash
FINNHUB_TOKEN=... python -m marketpulse.dashboard
```

Exchange holidays aren't hard-coded. If the clock says open but no stock
trades arrive for five minutes, it falls back to crypto for half an hour.
`--live-source finnhub|coinbase` pins one; `none` skips the live room.

## Alert levels and email alerts

Every alert gets a level, and it takes a large z-score *and* a large real
move to climb, so a 6σ wiggle on a sleepy symbol (where σ is tiny) stays quiet:

| level | examples |
|---|---|
| info | odd sequence (autoencoder), 5σ blips under 0.2% |
| major | ≥0.2% one-second move at ≥10σ, ≥1% drift, frozen feed, ~25× volume |
| extreme | ≥1.5% in one second, or ≥0.5% at ≥20σ, or ≥3% drift |

Email alerts are opt-in from the live room: enter an address, pick "extreme
only" (default) or "major and extreme", and they cover the symbols on your
boards. It's double opt-in (a signed confirmation link, so nobody can sign up
somebody else), every email has a one-click unsubscribe, and they're capped at
one per symbol per hour and six a day per person.

How it's put together, given a free host:

- **Sending**: Brevo's HTTP API. Free Render instances block outbound SMTP.
- **Subscribers**: stored as contacts in a Brevo list, with symbols and level
  as contact attributes. A free host's disk is wiped on every restart; the
  list isn't. Links are HMAC-signed, so pending sign-ups need no storage.
- **Staying awake**: a GitHub Actions job pings `/healthz` every 10 minutes
  (`.github/workflows/keepalive.yml`). A sleeping server can't notice anything.
- Confirm/unsubscribe links open a page with a button rather than acting on
  GET, because mail scanners open every link in every email.

On AWS the Lambda does the same job over SNS, for major and extreme only.

## The chart

Click any card for a bigger chart with time ranges. 30s to 15m come from the
1-second ticks this server has seen (kept for an hour, so they fill up after a
restart); 1h to 6M come from Coinbase candles for crypto and Yahoo Finance's
public chart data for stocks (Finnhub's free plan doesn't include candles).
Alerts the detector raised are marked on the line.

The full pipeline (Kafka in KRaft mode, MinIO standing in for S3, all four
services):

```bash
docker compose up --build                     # desk on :8050, MinIO on :9001
```

The ingest container schedules a flash crash on NVDA two minutes after startup,
so there is always something to see.

## How the detector decides

| signal | catches | why it's there |
|---|---|---|
| rolling z-score on returns and volume | single extreme ticks | cheap and obvious, and it explains itself |
| stale-feed counter | price frozen for N ticks | real feeds do this, and it looks perfectly "calm" to everything else |
| CUSUM on return z-scores | slow bleeds | no single tick is extreme, and the rolling baseline quietly follows the drift |
| LSTM autoencoder over 32-tick windows | windows whose shape is wrong | volume that stops clustering the way it normally does, stuttering feeds |

When several signals fire on the same tick, they become one alert listing every
reason. Each kind has its own cooldown, so one flash crash means one alert, not
fifteen.

The baseline is winsorised: a tick more than 4σ out is clipped before it enters
the rolling window. Without that, a crash inflates the std for the next five
minutes and the aftershocks score as normal.

## Drills: how I know it works

`make drills` runs a two-hour synthetic session for each symbol, injects two of
each fault and grades the detector. CI fails the build if anything gets missed.

```
drills caught: 8/8
  flash_crash  MSFT  caught after   1 ticks as price_shock
  volume_burst MSFT  caught after   1 ticks as volume_burst
  stale_feed   AMZN  caught after  30 ticks as stale_feed
  slow_bleed   JPM   caught after  17 ticks as drift
  flash_crash  AAPL  caught after   1 ticks as price_shock
  volume_burst TSLA  caught after   1 ticks as volume_burst
  stale_feed   AMZN  caught after  30 ticks as stale_feed
  slow_bleed   MSFT  caught after  16 ticks as drift

false alarms: 0 over 2.0 simulated hours per symbol
```

Stale feeds take 30 ticks to catch by definition, since that's the threshold.
A different seed gave one false alarm in the same run length.

## Latency and memory

Per-stage numbers come from `StageTimer` and show up in the desk footer and the
detector logs. The autoencoder dominated, because it ran once per tick. Scoring
windows in a batch across symbols was the fix (CPU, one thread):

| batch size | PyTorch windows / s | NumPy windows / s |
|---|---|---|
| 1 | ~3,000 | ~1,300 |
| 6 | ~18,000 | ~5,500 |
| 48 | ~43,000 | ~19,500 |

The model is trained in PyTorch but the services score it with a NumPy forward
pass over the exported weights (`autoencoder.py`, checked against PyTorch to
1e-5 in the tests). NumPy is slower per window, but a live feed produces a
handful of windows a second, and dropping PyTorch took the running service
from ~550 MB to ~60 MB of RAM. That's what lets it run on a free 512 MB host.

The Kafka producer runs with `linger.ms=20` and lz4. That's 20 ms of latency
traded for far fewer requests, which suits alerting on human timescales.

## Event store and replay

```
s3://marketpulse-events/raw/date=2026-12-04/symbol=NVDA/1764855000.000000-2000-ab12cd34.ndjson.gz
```

Objects are gzipped newline-delimited JSON, partitioned by day and symbol, with
the first timestamp leading the name so a sorted listing comes back in order.
`zcat | jq`, DuckDB and Athena all read it as is.

```bash
python -m services.replay 2026-12-04 --speed 60                # an hour per minute
python -m services.replay 2026-12-04 --symbols NVDA --speed 0  # as fast as possible
python -m services.train --from-s3 2026-12-04                  # retrain on a real day
```

The archiver commits Kafka offsets only after a flush lands in S3, so a crash
re-archives a little rather than losing anything. Replay dedupes on
`(symbol, ts)`.

## Hosted demo

`render.yaml` deploys the desk (live room + drill room, no Kafka) to Render's
free plan: New → Blueprint → this repo, then in the service's environment set
`FINNHUB_TOKEN` for stocks and `BREVO_API_KEY` + `MAIL_FROM` for email alerts
(`SECRET_KEY` is generated). Free instances sleep after 15 idle minutes,
so the first visit after a while takes about a minute to wake up.

## AWS

`infra/terraform` sets up MSK (2 × kafka.t3.small), ECS Fargate on ARM64
(ingest, archiver, 2 detector replicas), the S3 bucket, a DynamoDB table for
alert dedupe, the alert Lambda on the `anomalies` topic, SNS, and a CloudWatch
alarm that fires when anomalies spike everywhere at once, which usually means
the detector is broken, not the market.

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # your VPC, subnets, email
terraform init && terraform apply
# then push the image to the ECR repo it prints
```

MSK costs around $70 a month even when idle, so run `terraform destroy` when
you're done.

## Layout

```
marketpulse/       library: sources, live feeds, market hours, history, alerts, baseline, autoencoder,
                   detector, event store, kafka, desk
services/          ingest, archiver, detect, replay, train, drills
lambda/            alert handler (MSK trigger → DynamoDB dedupe → SNS, EMF metrics)
infra/terraform/   AWS
tests/             unit tests + a Kafka integration test that CI runs against a real broker
models/ae.npz      trained autoencoder weights (54 KB), retrain with `make train`
```

## Things I'd do next

- Train on real archived days instead of synthetic calm. The synthetic market's
  only temporal structure is volume clustering, so the autoencoder has learned
  that and not much more. In the live room it runs with a 1.5× wider threshold
  for that reason.
- Per-symbol thresholds. One global autoencoder threshold is fine for six large
  caps and wrong for a small cap.
- Exactly-once from detector to `anomalies` with Kafka transactions. Right now
  a detector restart can resend an alert, which the Lambda's dedupe absorbs.
