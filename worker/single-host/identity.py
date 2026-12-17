"""Single-user authorization code provider for the isolated evaluation cluster.

The browser only reaches /approve. Discovery and code redemption stay on a
second listener in the private network. A short-lived pass comes from the
operator's terminal, never from the browser or a permanent default password.
"""

import base64
import hashlib
import hmac
import html
import json
import secrets
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

CLIENT = "virtax-console"
ISSUER = "http://127.0.0.1:7482"
PUBLIC = "http://127.0.0.1:7481"
CALLBACK = "http://127.0.0.1:7480"
HERE = Path(__file__).resolve().parents[1] / "client"
LOCK = threading.Lock()
CODES = {}


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def claims(data):
    return encode(json.dumps(data, separators=(",", ":")).encode())


def take_pass(value):
    path = HERE / "pass"
    try:
        until, digest = path.read_text().split()
        if time.time() >= int(until) or not hmac.compare_digest(
            hashlib.sha256(value.encode()).hexdigest(), digest
        ):
            return False
        path.unlink()
        return True
    except (OSError, ValueError):
        return False


def fields(data):
    values = parse_qs(data, max_num_fields=12)
    if any(len(v) != 1 for v in values.values()):
        raise ValueError("duplicate parameter")
    return {k: v[0] for k, v in values.items()}


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        # In particular, keep codes and state parameters out of access logs.
        pass

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def reply(self, body, status=200, location=None):
        is_json = isinstance(body, dict)
        data = (json.dumps(body) if is_json else body).encode()
        self.send_response(status)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "same-origin")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; frame-ancestors 'none'; base-uri 'none'",
        )
        self.send_header(
            "Content-Type",
            "application/json" if is_json else "text/html; charset=utf-8",
        )
        self.send_header("Content-Length", str(len(data)))
        if location:
            self.send_header("Location", location)
        self.end_headers()
        self.wfile.write(data)

    @property
    def private(self):
        return self.server.server_port == 7482

    def do_GET(self):
        if self.private and self.path == "/.well-known/openid-configuration":
            return self.reply(
                {
                    "issuer": ISSUER,
                    "authorization_endpoint": PUBLIC + "/approve",
                    "token_endpoint": ISSUER + "/token",
                }
            )
        if self.private or self.headers.get("Host") != urlsplit(PUBLIC).netloc:
            return self.reply("Unknown host", 403)
        try:
            url = urlsplit(self.path)
            args = fields(url.query)
            if (
                url.path != "/approve"
                or args["client_id"] != CLIENT
                or args["redirect_uri"] != CALLBACK
                or args["response_type"] != "code"
            ):
                raise ValueError
            state, nonce = html.escape(args["state"]), html.escape(args["nonce"])
        except (ValueError, KeyError):
            return self.reply("Begin sign-in from the Virtax console.", 400)
        self.reply(f"""<!doctype html><meta charset=utf-8><title>Sign in to Virtax</title>
        <main><h1>Sign in to your Virtax cluster</h1>
        <p>Run <code>vx-cluster code</code> in your terminal. The code works once for two minutes.</p>
        <form method=post action=/approve>
        <input type=hidden name=state value="{state}"><input type=hidden name=nonce value="{nonce}">
        <label>Code <input type=password name=pass required autofocus autocomplete=one-time-code></label>
        <button type=submit>Sign in</button></form></main>""")

    def do_POST(self):
        try:
            length = int(self.headers["Content-Length"])
            if not 0 < length <= 4096:
                raise ValueError
            args = fields(self.rfile.read(length).decode())
            if self.private and self.path == "/token":
                return self.token(args)
            if (
                self.private
                or self.path != "/approve"
                or self.headers.get("Origin") != PUBLIC
                or self.headers.get("Host") != urlsplit(PUBLIC).netloc
            ):
                return self.reply("Approval requires the local sign-in page.", 403)
            nonce, state = args["nonce"], args["state"]
            with LOCK:
                if not take_pass(args["pass"]):
                    return self.reply(
                        "Invalid or expired code. Go back and run vx-cluster code.", 403
                    )
                code = secrets.token_urlsafe(32)
                CODES[code] = (time.monotonic() + 60, nonce)
                for old in list(CODES):
                    if CODES[old][0] <= time.monotonic():
                        del CODES[old]
            return self.reply(
                "", 303, CALLBACK + "/?" + urlencode({"state": state, "code": code})
            )
        except (KeyError, TypeError, ValueError):
            return self.reply("Invalid request", 400)

    def token(self, args):
        secret = (HERE / "client-secret").read_bytes()
        if (
            args["grant_type"] != "authorization_code"
            or args["client_id"] != CLIENT
            or args["redirect_uri"] != CALLBACK
            or not hmac.compare_digest(args["client_secret"].encode(), secret)
        ):
            return self.reply({"error": "invalid_client"}, 401)
        with LOCK:
            expires, nonce = CODES.pop(args["code"], (0, None))
        if time.monotonic() >= expires:
            return self.reply({"error": "invalid_grant"}, 400)
        now = int(time.time())
        header = claims({"alg": "HS256", "typ": "JWT"})
        payload = claims(
            {
                "iss": ISSUER,
                "sub": "local-user",
                "aud": CLIENT,
                "exp": now + 60,
                "iat": now,
                "nonce": nonce,
                "email": "user@virtax.test",
                "email_verified": True,
                "name": "Local user",
            }
        )
        message = f"{header}.{payload}"
        signature = encode(hmac.digest(secret, message.encode(), "sha256"))
        self.reply({"id_token": f"{message}.{signature}"})


if __name__ == "__main__":
    internal = ThreadingHTTPServer(("127.0.0.1", 7482), Provider)
    threading.Thread(target=internal.serve_forever, daemon=True).start()
    ThreadingHTTPServer(("127.0.0.1", 7481), Provider).serve_forever()
