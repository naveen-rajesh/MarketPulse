# Notes

Running log of things that surprised me while building this. Newest at the bottom.

**Why synthetic data first.** Markets are closed for most of the hours I work
on this, and real data has no labels. With a synthetic market I inject the
faults myself, so "did it catch it" has a yes/no answer. Yahoo polling is there
for when markets are open.

**The autoencoder missed the slow bleed.** I expected the LSTM to catch it.
It didn't, for two reasons:
1. The bottleneck has room to encode a window's mean, so a steady offset
   reconstructs fairly well.
2. The rolling baseline drifts along with the bleed, so the z-scores the
   autoencoder sees shrink over time.

CUSUM caught it in about 16 ticks, so drift now goes through CUSUM. The
autoencoder is better at shape problems, like volume that stops clustering.

**First threshold was too tight.** Using p99.5 of validation error with no
margin gave about 20 false alarms per 2 simulated hours across 6 symbols. At
~10k scored windows, 0.5% means 50 alerts, which is exactly what the maths
says should happen. Switched to p99.9 × 1.25, and false alarms dropped to 0–1
per run.

**Winsorising the baseline.** Without it, one flash crash inflated the return
std for the next 300 ticks, and a second crash 2 minutes later scored only
about 3σ. Now a value is clipped at 4σ before it enters the window.

**One crash, one alert.** A crash trips the price, volume and sequence signals
at once. Merging them per tick, plus a cooldown per kind, took the alerts for a
crash from 4–6 down to 1. Drift gets a longer cooldown (120 ticks), because a
bleed lasts minutes and you only need telling once.

**Batching the autoencoder.** Scoring one window at a time ran at about
3k/s. Scoring all symbols' due windows in one forward pass ran at about 18k/s
with 6 symbols. I also score every 4th tick instead of every tick; a 32-tick
window barely changes in 4 ticks.

**Archiver commit order.** The first version committed offsets as messages
were read. If it crashed between a commit and an S3 put, those ticks were
lost. Now it commits only after a flush.

**SSE, not websockets.** The desk only needs server → browser. SSE reconnects
by itself and doesn't need a library on either end.

**Live data.** Coinbase's public trade feed needs no key and never closes,
which makes it a better default than US stocks for a demo that people open at
random hours. Trades arrive in bursts, so they're rolled into 1-second bars;
seconds with no trades produce nothing, otherwise every quiet second on a
thin coin would look like a frozen feed. For the same reason the live room
only calls a feed stale after 2 minutes, not 30 ticks.

**Dropping PyTorch from the service.** The desk used ~550 MB of RAM, nearly all
of it PyTorch, and free hosting gives 512 MB. The autoencoder is two small
LSTMs and three linear layers, so the forward pass is ~40 lines of NumPy.
A test checks it against PyTorch to 1e-5. PyTorch is now only needed to train.
Memory dropped to ~60 MB.

**Stocks when open, crypto when not.** A stocks-only live room is frozen for
most hours anyone in India would open it. Now it follows the New York clock,
with a fallback for holidays: no stock trades for 5 minutes during "open"
hours means crypto for the next 30. That one rule also covers half-days and
feed outages, without keeping a holiday calendar that goes stale every year.

**Levels before notifications.** The first version would have pinged on every
alert, which on real 1-second data is a few an hour per symbol, mostly
meaningless. Levels need both a big z-score and a big real % move: a sleepy
stock's σ is tiny, so 6σ can be a 0.03% move. On the drills: crashes come out
extreme, bleeds, frozen feeds and 25× volume come out major, and two simulated
hours of calm data never got past info.

**Your own board.** Symbols are subscribed on the shared feed the first time
anyone asks (Finnhub's free plan allows 50), and detector state is shared,
so a second person adding AMD gets a warmed-up baseline straight away.
The board itself lives in the browser, so there are no accounts to build.

**Email instead of browser pings.** Browser notifications only work while the
tab is open, which is exactly when you don't need them. Email needed three
things a free host doesn't give you: a way to send (SMTP ports are blocked, so
Brevo's HTTP API), somewhere to keep subscribers that survives restarts (a
Brevo contact list, with symbols and level as attributes, so no database), and
a server that's awake when the crash happens (a GitHub Actions ping every 10
minutes). Sign-up links carry the whole subscription, HMAC-signed, so nothing
is stored until someone clicks Confirm, and Confirm is a button rather than
the link itself, because Outlook and Gmail scanners open links on their own.

**Longer history.** The server only remembers the last hour of 1-second ticks,
so anything past 15 minutes comes from candles: Coinbase for crypto (free, no
key), Yahoo's public chart endpoint for stocks, since Finnhub moved candles to
paid. Cached for three minutes so a busy page isn't a busy API.
