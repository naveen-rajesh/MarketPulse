"""A tiny stand-in for the Brevo v3 endpoints the alerter uses."""
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class FakeBrevo:
    def __init__(self):
        self.sent: list[dict] = []
        self.lists: dict[int, dict] = {}
        self.contacts: dict[str, dict] = {}
        self.attrs: set[str] = set()
        self.folders = [{"id": 1, "name": "Your first folder"}]
        fake = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _send(self, code, body=None):
                self.send_response(code)
                self.send_header("content-type", "application/json")
                self.end_headers()
                if body is not None:
                    self.wfile.write(json.dumps(body).encode())

            def _body(self):
                n = int(self.headers.get("content-length") or 0)
                return json.loads(self.rfile.read(n) or b"{}")

            def do_GET(self):
                if self.headers.get("api-key") != "k":
                    return self._send(401, {"message": "bad key"})
                if self.path.startswith("/v3/contacts/lists?"):
                    return self._send(200, {"lists": [{"id": i, **v} for i, v in fake.lists.items()]})
                if self.path.startswith("/v3/contacts/folders"):
                    return self._send(200, {"folders": fake.folders})
                m = re.match(r"/v3/contacts/lists/(\d+)/contacts", self.path)
                if m:
                    lid = int(m.group(1))
                    cs = [c for c in fake.contacts.values() if lid in c["listIds"]]
                    return self._send(200, {"contacts": cs, "count": len(cs)})
                self._send(404)

            def do_POST(self):
                if self.headers.get("api-key") != "k":
                    return self._send(401, {"message": "bad key"})
                b = self._body()
                if self.path == "/v3/smtp/email":
                    fake.sent.append(b)
                    return self._send(201, {"messageId": "x"})
                m = re.match(r"/v3/contacts/attributes/normal/(\w+)", self.path)
                if m:
                    if m.group(1) in fake.attrs:
                        return self._send(400, {"code": "duplicate_parameter"})
                    fake.attrs.add(m.group(1))
                    return self._send(201)
                if self.path == "/v3/contacts/lists":
                    lid = len(fake.lists) + 7
                    fake.lists[lid] = {"name": b["name"], "folderId": b["folderId"]}
                    return self._send(201, {"id": lid})
                if self.path == "/v3/contacts":
                    c = fake.contacts.setdefault(b["email"], {"email": b["email"], "listIds": []})
                    c["attributes"] = b["attributes"]
                    c["listIds"] = sorted(set(c["listIds"]) | set(b["listIds"]))
                    return self._send(204)
                m = re.match(r"/v3/contacts/lists/(\d+)/contacts/remove", self.path)
                if m:
                    for e in b["emails"]:
                        if e in fake.contacts:
                            fake.contacts[e]["listIds"].remove(int(m.group(1)))
                    return self._send(201, {"contacts": {"success": b["emails"]}})
                self._send(404)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v3"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
