"""The /login page for Tiled's web interface: how it is served, and what its script does."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import shutil
import subprocess

import httpx
import pytest
import uvicorn

from tiled.server.simple import ThreadedServer

from crucible_tiled import login_page
from crucible_tiled.app import create_app

from . import fake_crucible


def _serve(app):
    return ThreadedServer(uvicorn.Config(app, host="127.0.0.1", port=0, log_level="warning")).run_in_thread()


@pytest.fixture(scope="module")
def crucible_url():
    with _serve(fake_crucible.app) as url:
        yield url


@pytest.fixture(scope="module")
def app(crucible_url, tmp_path_factory):
    return create_app(crucible_url, cache_dir=str(tmp_path_factory.mktemp("cache")), min_free_bytes=0)


@pytest.fixture(scope="module")
def url(app):
    with _serve(app) as url:
        yield url.rstrip("/")


def _inline(body: str, tag: str) -> str:
    return re.search(rf"<{tag}>(.*?)</{tag}>", body, re.S).group(1)


def _sha(text: str) -> str:
    return "'sha256-" + base64.b64encode(hashlib.sha256(text.encode()).digest()).decode() + "'"


def test_page_is_served_with_strict_headers(url):
    response = httpx.get(f"{url}/login")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["x-content-type-options"] == "nosniff"
    csp = response.headers["content-security-policy"]
    assert "default-src 'none'" in csp and "frame-ancestors 'none'" in csp and "form-action 'none'" in csp
    # Only this page's own script and style may run: their hashes are in the policy.
    assert _sha(_inline(response.text, "script")) in csp
    assert _sha(_inline(response.text, "style")) in csp
    assert 'data-base="/"' in response.text
    assert login_page.TOKEN_KEY in response.text


def test_trailing_slash_and_head(url):
    assert httpx.get(f"{url}/login/").status_code == 200
    head = httpx.head(f"{url}/login")
    assert head.status_code == 200 and head.content == b""


def test_only_get_and_head(url):
    response = httpx.post(f"{url}/login", data={"key": "crucible_x"})
    assert response.status_code == 405 and response.headers["allow"] == "GET, HEAD"


def test_page_uses_the_root_path(app):
    # Behind a proxy at /tiled (UVICORN_ROOT_PATH=/tiled), links and API calls stay under it.
    async def get():
        transport = httpx.ASGITransport(app=app, root_path="/tiled")
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            return await client.get("/tiled/login")

    import anyio

    response = anyio.run(get)
    assert response.status_code == 200
    assert 'data-base="/tiled/"' in response.text and '<base href="/tiled/">' in response.text


def test_root_path_is_escaped():
    assert 'data-base="/a&quot;&gt;&lt;x/"' in login_page.render('/a"><x').decode()


def test_other_requests_still_reach_tiled(url):
    assert httpx.get(f"{url}/api/v1/").status_code == 200
    assert httpx.get(f"{url}/api/v1/search/datasets").status_code == 401


# The page's script, run in Node with a minimal stand-in for the browser, against the real server.
DRIVER = r"""
const [base, script, actions] = [process.argv[1], require("fs").readFileSync(0, "utf8"), JSON.parse(process.argv[2])];  // node -e: arguments start at argv[1]
const storage = new Map(), log = [];
const el = (id) => (el.cache[id] ||= { id, value: "", hidden: false, textContent: "", className: "", handlers: {},
  addEventListener(type, fn) { this.handlers[type] = fn; } });
el.cache = {};
global.document = { documentElement: { getAttribute: () => base }, getElementById: el };
global.window = { localStorage: { getItem: (k) => storage.get(k) ?? null, setItem: (k, v) => storage.set(k, v),
  removeItem: (k) => storage.delete(k) }, location: { assign: (to) => log.push(["navigate", to]) } };
const realFetch = fetch;
global.fetch = (u, opts) => { log.push(["fetch", u, opts.headers.Authorization ? "with key" : "no key"]); return realFetch(u, opts); };
eval(script);
(async () => {
  for (const [kind, value] of actions) {
    if (kind === "submit") { el("key").value = value; el("signin").handlers.submit({ preventDefault() {} }); }
    if (kind === "signout") el("signout").handlers.click();
    if (kind === "preset") storage.set("tiled_access_token", value);
    await new Promise((r) => setTimeout(r, 400));
    log.push(["state", el("status").textContent, el("status").className, storage.get("tiled_access_token") ?? null, el("stored").hidden]);
  }
  console.log(JSON.stringify(log));
})();
"""


def _run_script(url, actions):
    if not shutil.which("node"):
        pytest.skip("needs node to run the page's script")
    body = httpx.get(f"{url}/login").text
    out = subprocess.run(["node", "-e", DRIVER, f"{url}/", json.dumps(actions)], input=_inline(body, "script"),
                         capture_output=True, text=True, timeout=30, check=True)
    return json.loads(out.stdout)


def test_script_stores_a_key_crucible_accepts_and_opens_the_browser(url):
    log = _run_script(url, [["submit", "  alice-key  "]])
    assert ["fetch", f"{url}/api/v1/search/datasets?page[limit]=1", "with key"] in log
    assert ["navigate", f"{url}/ui/browse/"] in log
    state = [entry for entry in log if entry[0] == "state"][-1]
    assert state[3] == "alice-key"  # stored, trimmed, under the key Tiled's web interface reads
    assert "Signed in" in state[1]


def test_script_refuses_a_key_crucible_rejects(url):
    log = _run_script(url, [["submit", "crucible_not-a-real-key"]])
    state = [entry for entry in log if entry[0] == "state"][-1]
    assert state[3] is None and state[2] == "error" and "did not accept" in state[1]
    assert not any(entry[0] == "navigate" for entry in log)


def test_script_signs_out(url):
    log = _run_script(url, [["preset", "alice-key"], ["signout", None]])
    state = [entry for entry in log if entry[0] == "state"][-1]
    assert state[3] is None and state[4] is True and "Signed out" in state[1]


def test_script_needs_a_key(url):
    log = _run_script(url, [["submit", "   "]])
    assert not any(entry[0] == "fetch" for entry in log)
    assert [entry for entry in log if entry[0] == "state"][-1][2] == "error"
