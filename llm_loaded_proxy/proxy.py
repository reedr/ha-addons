"""OpenAI-compatible proxy in front of a llama.cpp router that sends every request to the
model the router already has loaded, with an optional fallback server for when the router is down.

A llama.cpp router (llama-server in router mode) loads whatever model a request names. Clients
that can't follow a model switch (Frigate's GenAI config names one model) then drag a big model
in while the PC is busy. This proxy asks the router's /v1/models which model is loaded and puts
that name in the request's "model" field before forwarding it. Everything else (headers, the
API key, streaming responses) passes straight through. For the router the proxy stores no
credentials: it uses the caller's own Authorization header for its /v1/models lookup.

If nothing is loaded (a model swap is in progress), it waits up to wait_seconds for a model to
finish loading. If none does, it uses fallback_model when one is set, else the fallback server
when one is set, else answers 503 so the caller skips that request instead of loading a model.

Fallback server (0.2.0): any OpenAI-compatible server that serves whatever it has loaded, such
as Unsloth Studio. When the router can't be reached, times out, or answers with a server error,
the request goes to fallback_upstream with fallback_api_key instead of the caller's key, and the
proxy keeps using the fallback for retry_seconds before trying the router again. While on the
fallback, GET /v1/models answers in the router's format (the fallback's loaded model with status
"loaded"), so clients that pick "the loaded model" keep working. A request already streaming
from the router when it fails can't move; only new requests do.

GET /healthz (no auth) reports which server is in use, the last model seen loaded and the last
rewrite.
"""

import asyncio
import json
import logging
import os
import time

from aiohttp import ClientError, ClientSession, ClientTimeout, web

OPTIONS_FILE = os.environ.get("OPTIONS_FILE", "/data/options.json")
DEFAULTS = {
    "upstream": "http://10.0.1.161:8080",
    "listen_port": 8080,
    "wait_seconds": 30,
    "cache_seconds": 5,
    "fallback_model": "",
    "log_requests": True,
    "fallback_upstream": "",
    "fallback_api_key": "",
    "fallback_thinking": False,
    "status_timeout": 10,
    "retry_seconds": 60,
}
# Hop-by-hop and length/encoding headers: aiohttp recomputes or decodes these itself.
SKIP_REQUEST_HEADERS = {"host", "content-length", "transfer-encoding", "connection", "accept-encoding"}
SKIP_RESPONSE_HEADERS = {"content-length", "transfer-encoding", "connection", "content-encoding", "keep-alive"}
MODEL_LIST_PATHS = {"/v1/models", "/models"}

log = logging.getLogger("llm_loaded_proxy")


class Unavailable(Exception):
    """The router can't be used right now (unreachable, timed out, or a server error)."""


def load_options():
    opts = dict(DEFAULTS)
    try:
        with open(OPTIONS_FILE) as f:
            opts.update({k: v for k, v in json.load(f).items() if v is not None})
    except FileNotFoundError:
        log.warning("no %s, using defaults", OPTIONS_FILE)
    opts["upstream"] = opts["upstream"].rstrip("/")
    opts["fallback_upstream"] = (opts["fallback_upstream"] or "").rstrip("/")
    return opts


def fallback_path(path_qs):
    """Router paths may omit /v1 (llama.cpp accepts /chat/completions); OpenAI-style servers
    such as Unsloth Studio only serve the /v1 form."""
    if path_qs.startswith("/v1/") or path_qs.startswith("/api/"):
        return path_qs
    return "/v1" + path_qs


class Proxy:
    def __init__(self, opts):
        self.opts = opts
        self.session = None
        self._cache = (0.0, None)      # (monotonic time, router's loaded model or None)
        self._fb_cache = (0.0, None)   # same, for the fallback server
        self.down_until = 0.0          # monotonic time before which the router is skipped
        self.down_reason = None
        self.last_loaded = None
        self.last_fallback_loaded = None
        self.last_rewrite = None
        self.last_switch = None

    @property
    def has_fallback(self):
        return bool(self.opts["fallback_upstream"])

    def router_skipped(self):
        return self.has_fallback and time.monotonic() < self.down_until

    def mark_down(self, reason):
        if not self.has_fallback:
            return
        if not self.router_skipped():
            log.warning("router unavailable (%s): using fallback %s for %s s",
                        reason, self.opts["fallback_upstream"], self.opts["retry_seconds"])
            self.last_switch = {"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "to": "fallback", "reason": reason}
        self.down_until = time.monotonic() + self.opts["retry_seconds"]
        self.down_reason = reason
        self._cache = (0.0, None)

    def mark_up(self):
        if self.down_reason is not None:
            log.info("router back: leaving fallback")
            self.last_switch = {"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "to": "router"}
            self.down_reason = None
        self.down_until = 0.0

    async def start(self, app):
        # No total timeout: a request can sit behind a model load for minutes.
        self.session = ClientSession(timeout=ClientTimeout(total=None, sock_connect=10, sock_read=900),
                                     auto_decompress=True)

    async def stop(self, app):
        await self.session.close()

    # --- router -------------------------------------------------------------------------------

    async def statuses(self, auth):
        headers = {"Authorization": auth} if auth else {}
        try:
            async with self.session.get(self.opts["upstream"] + "/v1/models", headers=headers,
                                        timeout=ClientTimeout(total=self.opts["status_timeout"])) as r:
                if r.status >= 500:
                    raise Unavailable(f"/v1/models HTTP {r.status}")
                r.raise_for_status()
                data = await r.json(content_type=None)
        except (ClientError, asyncio.TimeoutError, OSError) as e:
            if getattr(e, "status", 0) and e.status < 500:
                raise   # 401/403 etc.: the caller's key, not an outage
            raise Unavailable(f"/v1/models: {type(e).__name__} {e}".strip()) from e
        return {m.get("id"): ((m.get("status") or {}).get("value") or "") for m in data.get("data", [])}

    async def loaded_model(self, auth):
        """The model the router has loaded, waiting through a swap; None if nothing loads in time."""
        at, model = self._cache
        if model and time.monotonic() - at < self.opts["cache_seconds"]:
            return model
        deadline = time.monotonic() + self.opts["wait_seconds"]
        while True:
            st = await self.statuses(auth)
            loaded = [k for k, v in st.items() if v == "loaded"]
            if loaded:
                self._cache = (time.monotonic(), loaded[0])
                self.last_loaded = loaded[0]
                return loaded[0]
            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(2)

    # --- fallback -----------------------------------------------------------------------------

    def fallback_headers(self, headers):
        h = {k: v for k, v in headers.items() if k.lower() != "authorization"}
        if self.opts["fallback_api_key"]:
            h["Authorization"] = "Bearer " + self.opts["fallback_api_key"]
        return h

    async def fallback_model_id(self):
        """The fallback server's loaded model: OpenAI-style list with a `loaded` flag (Unsloth
        Studio) or llama.cpp-style `status`; a single listed model counts as loaded."""
        at, model = self._fb_cache
        if model and time.monotonic() - at < self.opts["cache_seconds"]:
            return model
        async with self.session.get(self.opts["fallback_upstream"] + "/v1/models",
                                    headers=self.fallback_headers({}),
                                    timeout=ClientTimeout(total=self.opts["status_timeout"])) as r:
            r.raise_for_status()
            data = (await r.json(content_type=None)).get("data", [])
        loaded = [m.get("id") for m in data
                  if m.get("loaded") is True or (m.get("status") or {}).get("value") == "loaded"]
        if not loaded and len(data) == 1:
            loaded = [data[0].get("id")]
        model = loaded[0] if loaded else None
        self._fb_cache = (time.monotonic(), model)
        self.last_fallback_loaded = model
        return model

    async def model_list_response(self):
        """GET /v1/models while on the fallback, in the router's shape."""
        try:
            model = await self.fallback_model_id()
        except Exception as e:
            return self.error(502, f"fallback status unavailable: {e}")
        data = []
        if model:
            data.append({"id": model, "object": "model", "owned_by": "llm_loaded_proxy-fallback",
                         "created": int(time.time()), "status": {"value": "loaded"},
                         "architecture": {"input_modalities": ["text", "image"]}})
        return web.json_response({"object": "list", "data": data})

    async def to_fallback(self, request, body, headers, payload, asked):
        if request.method == "GET" and request.path in MODEL_LIST_PATHS:
            return await self.model_list_response()
        return await self.send_to_fallback(request, body, headers, payload, asked)

    async def send_to_fallback(self, request, body, headers, payload, asked):
        try:
            model = await self.fallback_model_id()
        except Exception as e:
            log.warning("fallback %s unavailable: %s", self.opts["fallback_upstream"], e)
            return self.error(502, f"router and fallback unavailable: {e}")
        if payload is not None:
            if not model:
                return self.error(503, "fallback has no model loaded")
            payload["model"] = model
            if not self.opts["fallback_thinking"] and "enable_thinking" not in payload:
                payload["enable_thinking"] = False
            body = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
            self.note_rewrite(request, asked, model, " (fallback server)")
        url = self.opts["fallback_upstream"] + fallback_path(request.rel_url.path_qs)
        try:
            return await self.forward(request, url, self.fallback_headers(headers), body)
        except (ClientError, asyncio.TimeoutError, OSError) as e:
            log.warning("fallback request failed: %s", e)
            return self.error(502, f"fallback request failed: {e}")

    # --- plumbing -----------------------------------------------------------------------------

    @staticmethod
    def error(status, message):
        return web.json_response({"error": {"message": f"llm_loaded_proxy: {message}", "type": "unavailable"}},
                                 status=status)

    def note_rewrite(self, request, asked, model, note=""):
        self.last_rewrite = {"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "path": request.path,
                             "asked": asked, "sent": model, "via": "fallback" if note else "router"}
        if self.opts["log_requests"]:
            log.info("%s %s: model %r -> %r%s", request.method, request.path, asked, model, note)

    async def forward(self, request, url, headers, body, retry_on_5xx=False):
        """Stream the upstream's answer back. With retry_on_5xx, a server error is raised as
        Unavailable before anything is sent, so the caller can try the fallback instead."""
        async with self.session.request(request.method, url, headers=headers, data=body or None) as up:
            if retry_on_5xx and up.status >= 500:
                detail = (await up.text())[:200]
                raise Unavailable(f"HTTP {up.status} {detail}".strip())
            resp = web.StreamResponse(status=up.status, reason=up.reason)
            for k, v in up.headers.items():
                if k.lower() not in SKIP_RESPONSE_HEADERS:
                    resp.headers[k] = v
            await resp.prepare(request)
            async for chunk in up.content.iter_any():
                await resp.write(chunk)
            await resp.write_eof()
            return resp

    async def healthz(self, request):
        on_fallback = self.router_skipped()
        return web.json_response({
            "upstream": self.opts["upstream"],
            "fallback_upstream": self.opts["fallback_upstream"] or None,
            "active": "fallback" if on_fallback else "router",
            "fallback_reason": self.down_reason if on_fallback else None,
            "retry_in": round(self.down_until - time.monotonic()) if on_fallback else None,
            "last_loaded": self.last_loaded,
            "last_fallback_loaded": self.last_fallback_loaded,
            "last_rewrite": self.last_rewrite,
            "last_switch": self.last_switch,
        })

    async def handle(self, request):
        body = await request.read()
        headers = {k: v for k, v in request.headers.items() if k.lower() not in SKIP_REQUEST_HEADERS}
        payload = None
        if request.method == "POST" and body:
            try:
                payload = json.loads(body)
            except ValueError:
                payload = None
            if not isinstance(payload, dict):
                payload = None
        asked = payload.get("model") if payload is not None else None

        if self.router_skipped():
            return await self.to_fallback(request, body, headers, payload, asked)

        note = ""
        if payload is not None:
            try:
                model = await self.loaded_model(request.headers.get("Authorization"))
            except Unavailable as e:
                log.warning("could not read %s/v1/models: %s", self.opts["upstream"], e)
                if self.has_fallback:
                    self.mark_down(str(e))
                    return await self.to_fallback(request, body, headers, payload, asked)
                return self.error(502, f"router status unavailable: {e}")
            except Exception as e:  # the router rejected the key, or answered nonsense
                log.warning("could not read %s/v1/models: %s", self.opts["upstream"], e)
                return self.error(502, f"router status unavailable: {e}")
            self.mark_up()
            if model is None:
                if self.opts["fallback_model"]:
                    model, note = self.opts["fallback_model"], " (fallback model)"
                elif self.has_fallback:
                    log.info("%s %s: no model loaded after %s s, using the fallback server",
                             request.method, request.path, self.opts["wait_seconds"])
                    return await self.to_fallback(request, body, headers, payload, asked)
                else:
                    log.info("%s %s: no model loaded after %s s, refusing (asked for %r)",
                             request.method, request.path, self.opts["wait_seconds"], asked)
                    return self.error(503, "no model loaded")
            payload["model"] = model
            body = json.dumps(payload).encode()
            headers["Content-Type"] = "application/json"
            self.note_rewrite(request, asked, model)
            if note and self.opts["log_requests"]:
                log.info("  %s", note.strip(" ()"))

        url = self.opts["upstream"] + request.rel_url.path_qs
        try:
            return await self.forward(request, url, headers, body, retry_on_5xx=self.has_fallback)
        except Unavailable as e:
            # Server error before any reply: this request goes to the fallback, but the router
            # isn't marked down (a 500 can be about this request rather than an outage).
            log.warning("router answered %s %s: %s; trying the fallback", request.method, request.path, e)
            return await self.to_fallback(request, body, headers, payload, asked)
        except (ClientError, asyncio.TimeoutError, OSError) as e:
            if not self.has_fallback:
                raise
            self.mark_down(f"request: {type(e).__name__} {e}".strip())
            return await self.to_fallback(request, body, headers, payload, asked)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    opts = load_options()
    proxy = Proxy(opts)
    app = web.Application(client_max_size=64 * 1024 * 1024)   # base64 images
    app.on_startup.append(proxy.start)
    app.on_cleanup.append(proxy.stop)
    app.router.add_get("/healthz", proxy.healthz)
    app.router.add_route("*", "/{tail:.*}", proxy.handle)
    log.info("forwarding to %s, port %s, wait %s s, fallback model %r, fallback server %r (retry %s s)",
             opts["upstream"], opts["listen_port"], opts["wait_seconds"], opts["fallback_model"],
             opts["fallback_upstream"] or None, opts["retry_seconds"])
    web.run_app(app, port=int(opts["listen_port"]), access_log=None, print=None)


if __name__ == "__main__":
    main()
