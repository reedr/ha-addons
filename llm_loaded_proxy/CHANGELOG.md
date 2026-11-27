# Changelog

## 0.2.0

- Fallback server: when the router can't be reached, times out on `/v1/models` (`status_timeout`), or answers with a server error, requests go to `fallback_upstream` (any OpenAI-compatible server that serves its loaded model, e.g. Unsloth Studio) with `fallback_api_key`. The proxy stays on the fallback for `retry_seconds`, then tries the router again.
- A swap that doesn't finish within `wait_seconds` also goes to the fallback server when there's no `fallback_model`.
- While on the fallback, `GET /v1/models` answers in the router's format (the fallback's model, status `loaded`).
- Thinking is turned off on the fallback (`enable_thinking: false`) unless `fallback_thinking` is on or the caller set it.
- `/healthz` adds `active`, `fallback_reason`, `retry_in`, `last_fallback_loaded` and `last_switch`.

## 0.1.0

- First release: rewrites `model` to the router's loaded model, waits through swaps, 503 when nothing loads, `/healthz`.
