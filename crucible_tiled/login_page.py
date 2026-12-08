"""A sign-in page for Tiled's web interface, at /login under the root path.

Tiled's web interface sends ``Authorization: Bearer <token>`` with every API call,
taking the token from the browser's localStorage (``tiled_access_token``). It has
no way to set that token when Tiled has no authentication of its own, and it ignores
``?api_key=`` in the page address. This page fills the gap until Crucible Hub can
hand over a sign-in: the caller pastes a Crucible API key, the page checks it by
calling this server's API with it (which asks Crucible), stores it for the web
interface and opens the browser view. "Sign out" removes it.

The key never goes into a URL or a form submission: it only travels in the
Authorization header of that check, as with every other request the web interface
makes. localStorage is per origin, so any page on the same origin can read the key;
the page says so. The page itself holds nothing secret and is the same for everyone.
"""

from __future__ import annotations

import base64
import hashlib
import html

TOKEN_KEY = "tiled_access_token"  # where Tiled's web interface (tiled 0.2.23) reads its token

_STYLE = """
body { font: 16px/1.5 system-ui, sans-serif; margin: 0; background: #f6f7f9; color: #1d2330; }
main { max-width: 34rem; margin: 3rem auto; padding: 0 1rem; }
h1 { font-size: 1.4rem; margin: 0 0 1rem; }
form, .box { background: #fff; border: 1px solid #d7dbe2; border-radius: 8px; padding: 1.25rem; }
label { display: block; font-weight: 600; margin-bottom: .4rem; }
input { width: 100%; box-sizing: border-box; padding: .55rem .6rem; font: inherit; border: 1px solid #b9c0cc; border-radius: 6px; }
button { margin-top: .9rem; padding: .5rem 1rem; font: inherit; border-radius: 6px; border: 1px solid #2b5fd9; background: #2b5fd9; color: #fff; cursor: pointer; }
button.secondary { background: #fff; color: #2b5fd9; }
#status { min-height: 1.5em; margin: .9rem 0 0; }
#status.error { color: #b42318; }
.box { margin-top: 1rem; }
p.note { color: #4a5363; font-size: .9rem; }
"""

_SCRIPT = """
(function () {
  var KEY = "%(token_key)s";
  var base = document.documentElement.getAttribute("data-base");
  var form = document.getElementById("signin");
  var input = document.getElementById("key");
  var status = document.getElementById("status");
  var stored = document.getElementById("stored");
  var signout = document.getElementById("signout");

  function say(text, isError) {
    status.textContent = text;
    status.className = isError ? "error" : "";
  }
  function store() {
    try { return window.localStorage; } catch (e) { return null; }
  }
  function refresh() {
    var s = store();
    stored.hidden = !(s && s.getItem(KEY));
  }

  form.addEventListener("submit", function (event) {
    event.preventDefault();
    var key = input.value.trim();
    if (!key) { say("Paste a Crucible API key first.", true); return; }
    var s = store();
    if (!s) { say("This browser does not allow storing the key for this site.", true); return; }
    say("Checking the key with Crucible\\u2026", false);
    fetch(base + "api/v1/search/datasets?page[limit]=1", {
      headers: { "Authorization": "Bearer " + key, "Accept": "application/json" },
      cache: "no-store", credentials: "omit", redirect: "error"
    }).then(function (response) {
      if (response.ok) {
        s.setItem(KEY, key);
        input.value = "";
        say("Signed in. Opening the data browser\\u2026", false);
        window.location.assign(base + "ui/browse/");
      } else if (response.status === 401) {
        say("Crucible did not accept this key. Check that it is a current Crucible API key.", true);
      } else {
        say("Could not check the key: the server answered " + response.status + ". Try again later.", true);
      }
    }).catch(function () {
      say("Could not reach the server to check the key. Try again later.", true);
    });
  });

  signout.addEventListener("click", function () {
    var s = store();
    if (s) {
      s.removeItem(KEY);
      s.removeItem("tiled_refresh_token");
      s.removeItem("tiled_identity");
    }
    refresh();
    say("Signed out: the key is no longer stored in this browser.", false);
  });

  refresh();
})();
""" % {"token_key": TOKEN_KEY}

_BODY = """<main>
<h1>Sign in to Crucible data</h1>
<form id="signin" autocomplete="off">
  <label for="key">Crucible API key</label>
  <input id="key" name="key" type="password" spellcheck="false" autocapitalize="off" placeholder="crucible_..." required>
  <button type="submit">Sign in</button>
  <p id="status" role="status" aria-live="polite"></p>
</form>
<div class="box" id="stored" hidden>
  A key is stored in this browser for the data browser.
  <button type="button" class="secondary" id="signout">Sign out</button>
</div>
<p class="note">Create an API key in Crucible Hub. You see the datasets that key may read.
The key is kept in this browser's storage for this site until you sign out, and pages on
this site can read it, so sign out on shared computers.</p>
<p class="note"><a href="ui/browse/">Open the data browser</a></p>
</main>"""


def _csp_hash(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


CONTENT_SECURITY_POLICY = (
    "default-src 'none'; "
    f"script-src {_csp_hash(_SCRIPT)}; "
    f"style-src {_csp_hash(_STYLE)}; "
    "connect-src 'self'; "
    "img-src 'self'; "
    "base-uri 'self'; "
    "form-action 'none'; "
    "frame-ancestors 'none'"
)


def render(root_path: str) -> bytes:
    """The page for a server under root_path ("" or e.g. "/tiled")."""
    base = html.escape(root_path.rstrip("/") + "/", quote=True)
    return (
        "<!doctype html>\n"
        f'<html lang="en" data-base="{base}">\n'
        "<head>\n"
        '<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f'<base href="{base}">\n'
        "<title>Sign in - Crucible data</title>\n"
        f"<style>{_STYLE}</style>\n"
        "</head>\n"
        f"<body>\n{_BODY}\n<script>{_SCRIPT}</script>\n</body>\n</html>\n"
    ).encode()


_HEADERS = [
    (b"content-type", b"text/html; charset=utf-8"),
    (b"cache-control", b"no-store"),
    (b"content-security-policy", CONTENT_SECURITY_POLICY.encode()),
    (b"x-content-type-options", b"nosniff"),
    (b"x-frame-options", b"DENY"),
    (b"referrer-policy", b"no-referrer"),
]


class LoginPage:
    """Serves the sign-in page at /login (and /login/), and passes every other request on."""

    PATHS = ("/login", "/login/")

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        from .app import _local_path

        if scope["type"] == "http" and _local_path(scope) in self.PATHS:
            method = scope.get("method", "GET")
            if method not in ("GET", "HEAD"):
                await send({"type": "http.response.start", "status": 405,
                            "headers": [(b"allow", b"GET, HEAD"), (b"content-type", b"text/plain")]})
                await send({"type": "http.response.body", "body": b"Method Not Allowed"})
                return
            body = render(scope.get("root_path", ""))
            await send({"type": "http.response.start", "status": 200,
                        "headers": _HEADERS + [(b"content-length", str(len(body)).encode())]})
            await send({"type": "http.response.body", "body": b"" if method == "HEAD" else body})
            return
        await self.app(scope, receive, send)

    def __getattr__(self, name):
        return getattr(self.app, name)
