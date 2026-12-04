"""Email alerts for anomalies that actually matter.

Flow:
  1. Someone enters their email, picks a level and keeps their board's symbols.
  2. We email them a confirmation link (double opt-in, so nobody can sign up
     somebody else). The link carries the subscription itself, HMAC-signed,
     so there's nothing to store until they click it.
  3. On confirm, they're saved as a contact in a Brevo list, with their symbols
     and level as contact attributes. That list is the subscriber database:
     it survives restarts, which a free host's disk does not.
  4. A major/extreme anomaly on one of their symbols sends one short email.
     Every email carries a signed one-click unsubscribe link.

Mail goes through Brevo's HTTP API, not SMTP: free Render instances block
outbound SMTP ports.

Rate limits (per process, reset on restart, deliberately conservative):
  - one email per subscriber per symbol per hour
  - six per subscriber per day
  - 250 per day in total (Brevo's free plan allows 300, confirmations included)
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import html
import json
import logging
import queue
import re
import threading
import time
import urllib.error
import urllib.request
from collections import defaultdict
from dataclasses import dataclass, field

log = logging.getLogger(__name__)

EMAIL_RE = re.compile(r"^[^@\s<>\"',;]{1,64}@[A-Za-z0-9.-]{1,190}\.[A-Za-z]{2,24}$")
LEVELS = ("info", "major", "extreme")
LIST_NAME = "Market Pulse alerts"
ATTR_SYMBOLS, ATTR_LEVEL = "MP_SYMBOLS", "MP_LEVEL"


# ---------------------------------------------------------------- signed links
class Signer:
    def __init__(self, secret: str):
        if len(secret) < 16:
            raise ValueError("SECRET_KEY must be at least 16 characters")
        self.key = secret.encode()

    def sign(self, payload: dict, ttl: int | None = None) -> str:
        body = dict(payload)
        if ttl:
            body["exp"] = int(time.time()) + ttl
        raw = base64.urlsafe_b64encode(json.dumps(body, separators=(",", ":")).encode()).rstrip(b"=")
        mac = base64.urlsafe_b64encode(hmac.new(self.key, raw, hashlib.sha256).digest()[:18]).rstrip(b"=")
        return f"{raw.decode()}.{mac.decode()}"

    def verify(self, token: str) -> dict | None:
        try:
            raw, mac = token.encode().split(b".", 1)
            want = base64.urlsafe_b64encode(hmac.new(self.key, raw, hashlib.sha256).digest()[:18]).rstrip(b"=")
            if not hmac.compare_digest(mac, want):
                return None
            body = json.loads(base64.urlsafe_b64decode(raw + b"=" * (-len(raw) % 4)))
        except Exception:
            return None
        if "exp" in body and body["exp"] < time.time():
            return None
        return body


# ---------------------------------------------------------------- Brevo
class BrevoError(RuntimeError):
    pass


class Brevo:
    """The handful of Brevo v3 endpoints this needs, over plain urllib."""

    def __init__(self, api_key: str, base: str = "https://api.brevo.com/v3"):
        self.key = api_key
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={
            "api-key": self.key, "accept": "application/json", "content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                text = r.read().decode()
                return json.loads(text) if text else {}
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:300]
            raise BrevoError(f"{method} {path} -> {e.code}: {detail}") from None

    def send(self, sender: dict, to: str, subject: str, html_body: str, text_body: str,
             unsubscribe_url: str | None = None) -> None:
        msg = {"sender": sender, "to": [{"email": to}], "subject": subject,
               "htmlContent": html_body, "textContent": text_body}
        if unsubscribe_url:
            msg["headers"] = {"List-Unsubscribe": f"<{unsubscribe_url}>",
                              "List-Unsubscribe-Post": "List-Unsubscribe=One-Click"}
        self.call("POST", "/smtp/email", msg)

    def ensure_list(self) -> int:
        for attr in (ATTR_SYMBOLS, ATTR_LEVEL):
            try:
                self.call("POST", f"/contacts/attributes/normal/{attr}", {"type": "text"})
            except BrevoError as e:
                if "400" not in str(e):   # 400 = already exists
                    raise
        lists = self.call("GET", "/contacts/lists?limit=50&offset=0").get("lists", [])
        for lst in lists:
            if lst.get("name") == LIST_NAME:
                return int(lst["id"])
        folders = self.call("GET", "/contacts/folders?limit=10&offset=0").get("folders", [])
        folder = folders[0]["id"] if folders else \
            self.call("POST", "/contacts/folders", {"name": "Market Pulse"})["id"]
        return int(self.call("POST", "/contacts/lists", {"name": LIST_NAME, "folderId": folder})["id"])

    def list_contacts(self, list_id: int) -> list[dict]:
        out, offset = [], 0
        while True:
            page = self.call("GET", f"/contacts/lists/{list_id}/contacts?limit=500&offset={offset}")
            batch = page.get("contacts", [])
            out += batch
            offset += len(batch)
            if not batch or offset >= page.get("count", 0):
                return out

    def upsert(self, list_id: int, email: str, symbols: list[str], level: str) -> None:
        self.call("POST", "/contacts", {
            "email": email, "listIds": [list_id], "updateEnabled": True,
            "attributes": {ATTR_SYMBOLS: ",".join(symbols), ATTR_LEVEL: level}})

    def remove(self, list_id: int, email: str) -> None:
        try:
            self.call("POST", f"/contacts/lists/{list_id}/contacts/remove", {"emails": [email]})
        except BrevoError as e:
            if "400" not in str(e):   # 400 = wasn't on the list
                raise


# ---------------------------------------------------------------- subscribers + sending
@dataclass
class Subscriber:
    email: str
    symbols: frozenset[str]
    level: str


@dataclass
class _Limits:
    per_symbol: dict = field(default_factory=dict)          # (email, symbol) -> last sent
    per_day: dict = field(default_factory=lambda: defaultdict(list))
    total: list = field(default_factory=list)


class Alerter:
    def __init__(self, brevo: Brevo, signer: Signer, public_url: str, sender_email: str,
                 sender_name: str = "Market Pulse", on_new_symbols=lambda syms: None,
                 symbol_gap: int = 3600, per_day: int = 6, daily_total: int = 250):
        self.brevo = brevo
        self.signer = signer
        self.url = public_url.rstrip("/")
        self.sender = {"name": sender_name, "email": sender_email}
        self.on_new_symbols = on_new_symbols
        self.symbol_gap, self.per_day_cap, self.daily_total = symbol_gap, per_day, daily_total
        self.subs: dict[str, Subscriber] = {}
        self.list_id: int | None = None
        self.lim = _Limits()
        self.lock = threading.Lock()
        self.outbox: queue.Queue = queue.Queue(maxsize=500)
        self.signups: dict[str, list[float]] = defaultdict(list)   # abuse guard on confirmations
        self.ready = False

    # -- startup / background
    def start(self) -> None:
        threading.Thread(target=self._boot, daemon=True, name="alerts-boot").start()
        threading.Thread(target=self._sender, daemon=True, name="alerts-send").start()

    def _boot(self) -> None:
        backoff = 5
        while True:
            try:
                self.list_id = self.brevo.ensure_list()
                self.reload()
                self.ready = True
                log.info("email alerts ready: %d subscribers", len(self.subs))
                break
            except Exception as e:
                log.warning("email alerts not ready yet: %s", e)
                time.sleep(backoff)
                backoff = min(backoff * 2, 600)
        while True:   # pick up changes made elsewhere (e.g. someone removed in Brevo's UI)
            time.sleep(600)
            try:
                self.reload()
            except Exception as e:
                log.warning("subscriber refresh failed: %s", e)

    def reload(self) -> None:
        subs = {}
        for c in self.brevo.list_contacts(self.list_id):
            a = c.get("attributes") or {}
            syms = frozenset(s for s in str(a.get(ATTR_SYMBOLS, "")).split(",") if s)
            level = a.get(ATTR_LEVEL) if a.get(ATTR_LEVEL) in LEVELS[1:] else "extreme"
            if c.get("email") and syms and not c.get("emailBlacklisted"):
                subs[c["email"].lower()] = Subscriber(c["email"].lower(), syms, level)
        with self.lock:
            self.subs = subs
        self.on_new_symbols(sorted({s for sub in subs.values() for s in sub.symbols}))

    def _sender(self) -> None:
        while True:
            to, subject, body_html, body_text, unsub = self.outbox.get()
            try:
                self.brevo.send(self.sender, to, subject, body_html, body_text, unsub)
            except Exception as e:
                log.warning("email to %s failed: %s", _mask(to), e)

    # -- sign-up
    def request(self, email: str, symbols: list[str], level: str, ip: str) -> str:
        """Sends a confirmation email. Returns a short status for the page."""
        email = email.strip().lower()
        if not EMAIL_RE.match(email):
            return "invalid_email"
        if level not in LEVELS[1:]:
            level = "extreme"
        symbols = sorted(set(symbols))[:24]
        if not symbols:
            return "no_symbols"
        now = time.time()
        for k in (email, ip):
            self.signups[k] = [t for t in self.signups[k] if now - t < 3600]
            if len(self.signups[k]) >= (3 if k == email else 10):
                return "slow_down"
        if not self._take_budget(now):
            return "busy"
        for k in (email, ip):
            self.signups[k].append(now)
        token = self.signer.sign({"a": "sub", "e": email, "s": symbols, "l": level}, ttl=86400)
        link = f"{self.url}/alerts/confirm?t={token}"
        names = ", ".join(_pretty(s) for s in symbols)
        what = "extreme moves (crash-sized)" if level == "extreme" else "major and extreme moves"
        self._queue(email, "Confirm your Market Pulse alerts",
                    _html(f"<p>Someone (hopefully you) asked Market Pulse to email this address about "
                          f"<b>{html.escape(what)}</b> on: {html.escape(names)}.</p>"
                          f'<p><a href="{link}">Yes, send me these alerts</a></p>'
                          f"<p style='color:#5d5a52'>If this wasn't you, ignore this email and "
                          f"nothing happens. The link expires in 24 hours.</p>"),
                    f"Confirm Market Pulse alerts for {what} on {names}:\n{link}\n\n"
                    f"If this wasn't you, ignore this email.", None)
        return "sent"

    def confirm(self, token: str) -> Subscriber | None:
        body = self.signer.verify(token)
        if not body or body.get("a") != "sub" or self.list_id is None:
            return None
        sub = Subscriber(body["e"], frozenset(body["s"]), body["l"])
        self.brevo.upsert(self.list_id, sub.email, sorted(sub.symbols), sub.level)
        with self.lock:
            self.subs[sub.email] = sub
        self.on_new_symbols(sorted(sub.symbols))
        return sub

    def unsubscribe(self, token: str) -> str | None:
        body = self.signer.verify(token)
        if not body or body.get("a") != "unsub" or self.list_id is None:
            return None
        self.brevo.remove(self.list_id, body["e"])
        with self.lock:
            self.subs.pop(body["e"], None)
        return body["e"]

    def unsubscribe_url(self, email: str) -> str:
        return f"{self.url}/alerts/unsubscribe?t={self.signer.sign({'a': 'unsub', 'e': email})}"

    # -- the actual alerts
    def on_anomaly(self, a) -> int:
        """Queue emails for one anomaly. Returns how many were queued."""
        if a.level not in LEVELS[1:]:
            return 0
        rank = LEVELS.index(a.level)
        now = time.time()
        with self.lock:
            targets = [s for s in self.subs.values()
                       if a.symbol in s.symbols and rank >= LEVELS.index(s.level)]
        sent = 0
        for sub in targets:
            if not self._allowed(sub.email, a.symbol, now):
                continue
            unsub = self.unsubscribe_url(sub.email)
            when = time.strftime("%H:%M:%S UTC", time.gmtime(a.ts))
            name = _pretty(a.symbol)
            kind = a.kind.replace("_", " ")
            reasons = "".join(f"<li>{html.escape(r)}</li>" for r in a.reasons)
            self._queue(
                sub.email, f"[{a.level}] {name}: {kind} at {a.price:g}",
                _html(f"<p><b>{html.escape(name)}</b> · {html.escape(kind)} · <b>{a.level}</b> · {when}</p>"
                      f"<ul>{reasons}</ul>"
                      f'<p><a href="{self.url}/#live">Open the live desk</a></p>'
                      f"<p style='color:#5d5a52;font-size:12px'>You get at most one email per symbol per hour "
                      f'and {self.per_day_cap} a day. <a href="{unsub}">Unsubscribe</a></p>'),
                f"{name} {kind} ({a.level}) at {a.price:g}, {when}\n" + "\n".join(a.reasons)
                + f"\n\nLive desk: {self.url}/#live\nUnsubscribe: {unsub}",
                unsub)
            sent += 1
        return sent

    def _allowed(self, email: str, symbol: str, now: float) -> bool:
        with self.lock:
            if now - self.lim.per_symbol.get((email, symbol), 0) < self.symbol_gap:
                return False
            day = [t for t in self.lim.per_day[email] if now - t < 86400]
            if len(day) >= self.per_day_cap:
                return False
            if not self._take_budget(now, locked=True):
                return False
            self.lim.per_symbol[(email, symbol)] = now
            self.lim.per_day[email] = day + [now]
            return True

    def _take_budget(self, now: float, locked: bool = False) -> bool:
        def take():
            self.lim.total = [t for t in self.lim.total if now - t < 86400]
            if len(self.lim.total) >= self.daily_total:
                return False
            self.lim.total.append(now)
            return True
        if locked:
            return take()
        with self.lock:
            return take()

    def _queue(self, to, subject, body_html, body_text, unsub) -> None:
        try:
            self.outbox.put_nowait((to, subject, body_html, body_text, unsub))
        except queue.Full:
            log.warning("email outbox full, dropping mail to %s", _mask(to))

    def stats(self) -> dict:
        with self.lock:
            return {"ready": self.ready, "subscribers": len(self.subs),
                    "sent_24h": len([t for t in self.lim.total if time.time() - t < 86400])}


def _pretty(sym: str) -> str:
    return sym[:-4] if sym.endswith("-USD") else sym


def _mask(email: str) -> str:
    user, _, host = email.partition("@")
    return f"{user[:2]}***@{host}"


def _html(inner: str) -> str:
    return ("<div style=\"font-family:'Google Sans',Arial,sans-serif;color:#1a1916;font-size:15px;"
            "line-height:1.5;max-width:560px\"><p style='font-size:22px;font-weight:700;margin:0 0 12px'>"
            f"Market Pulse</p>{inner}</div>")
