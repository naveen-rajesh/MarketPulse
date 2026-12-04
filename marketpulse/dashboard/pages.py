"""Small server-rendered pages for the email links.

Confirm and unsubscribe links land on a page with a button instead of acting on
GET, because mail providers' link scanners open every link in every email and
would otherwise confirm or unsubscribe people on their own.
"""
from __future__ import annotations

from html import escape

_STYLE = """
<link href="https://fonts.googleapis.com/css2?family=Google+Sans:wght@400..700&display=swap" rel="stylesheet">
<style>
  body { font-family: "Google Sans", system-ui, sans-serif; background: #f5f1e8; color: #1a1916;
         max-width: 560px; margin: 60px auto; padding: 0 20px; line-height: 1.5; }
  h1 { font-size: 40px; letter-spacing: -1px; margin: 0 0 8px; border-bottom: 3px double #1a1916; padding-bottom: 8px; }
  p { color: #5d5a52; }
  b { color: #1a1916; font-weight: 500; }
  button { font: inherit; background: #1a1916; color: #f5f1e8; border: 0; padding: 10px 18px; cursor: pointer; }
  a { color: #1a1916; }
</style>"""


def _page(title: str, body: str) -> str:
    return (f"<!doctype html><html lang='en'><head><meta charset='utf-8'>"
            f"<meta name='viewport' content='width=device-width, initial-scale=1'>"
            f"<title>{escape(title)} · Market Pulse</title>{_STYLE}</head>"
            f"<body><h1>Market Pulse</h1>{body}<p><a href='/#live'>Back to the desk</a></p></body></html>")


def confirm_page(token: str, valid: bool) -> str:
    if not valid:
        return _page("Link expired", "<p>This confirmation link has expired or isn't valid. "
                                     "Sign up again from the desk and use the new email.</p>")
    return _page("Confirm alerts", f"""
      <p>One click and you're set. You'll only hear from us when something big happens
         on the symbols you picked.</p>
      <form method="post" action="/alerts/confirm">
        <input type="hidden" name="t" value="{escape(token)}">
        <button type="submit">Confirm my email alerts</button>
      </form>""")


def confirmed_page(sub) -> str:
    if sub is None:
        return _page("Couldn't confirm", "<p>That didn't work: the link may have expired, or alerts "
                                         "aren't ready on the server yet. Try again in a minute.</p>")
    names = ", ".join(s[:-4] if s.endswith("-USD") else s for s in sorted(sub.symbols))
    what = "extreme moves" if sub.level == "extreme" else "major and extreme moves"
    return _page("Alerts on", f"<p>Done. <b>{escape(sub.email)}</b> will get an email about "
                              f"<b>{what}</b> on <b>{escape(names)}</b>. Every email has an "
                              f"unsubscribe link.</p>")


def unsubscribe_page(token: str, email: str | None) -> str:
    if email is None:
        return _page("Link not valid", "<p>This unsubscribe link isn't valid.</p>")
    return _page("Unsubscribe", f"""
      <p>Stop all Market Pulse alerts to <b>{escape(email)}</b>?</p>
      <form method="post" action="/alerts/unsubscribe">
        <input type="hidden" name="t" value="{escape(token)}">
        <button type="submit">Unsubscribe</button>
      </form>""")


def unsubscribed_page(email: str | None) -> str:
    if email is None:
        return _page("Couldn't unsubscribe", "<p>That didn't work. Try the link again in a minute.</p>")
    return _page("Unsubscribed", f"<p><b>{escape(email)}</b> won't get any more alerts.</p>")
