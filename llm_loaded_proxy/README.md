# LLM Loaded-Model Proxy

An OpenAI-compatible proxy for a [llama.cpp](https://github.com/ggml-org/llama.cpp) router (llama-server in router mode). It sends every request to whatever model the router already has loaded.

The router loads whichever model a request names. A client that names one fixed model, such as Frigate's GenAI config, therefore pulls that model in even while you've swapped to a smaller one on purpose. This proxy:

1. reads the router's `GET /v1/models` and picks the model whose status is `loaded`;
2. replaces the `model` field of each JSON `POST` (chat completions and similar) with that name;
3. forwards the request unchanged otherwise (headers, API key, query string), and streams the response back.

It stores no credentials. The `/v1/models` lookup reuses the caller's own `Authorization` header.

## Swaps and failures

| Situation | Result |
|---|---|
| A model is loaded | Request goes to that model |
| Nothing loaded yet (swap in progress) | Waits up to `wait_seconds` for one to finish loading |
| Still nothing after `wait_seconds` | Uses `fallback_model` if set, else **503** (the caller skips; no model is loaded) |
| Router unreachable, or it rejects the key | **502** (no fallback server) |

## Fallback server (0.2.0)

Set `fallback_upstream` to another OpenAI-compatible server that answers with whatever model it has loaded, such as [Unsloth Studio](https://unsloth.ai) on another machine, and put its key in `fallback_api_key` (the caller's key is for the router, so it isn't passed on).

| Situation | Result |
|---|---|
| Router unreachable, `/v1/models` slower than `status_timeout`, or a server error there | Request goes to the fallback; the proxy stays on the fallback for `retry_seconds`, then tries the router again |
| Router answers a request with a server error before any reply | That request is retried on the fallback; the router isn't marked down |
| Swap not finished after `wait_seconds` and no `fallback_model` | Request goes to the fallback |
| Router rejects the key (401/403) | **502**, as before: that's a setup problem, not an outage |
| Fallback down too, or nothing loaded there | **502** / **503** |

On the fallback, the proxy names the fallback's loaded model in each request, turns thinking off (`enable_thinking: false`) unless `fallback_thinking` is on or the caller set it, and adds `/v1` to paths that lack it. `GET /v1/models` answers in the router's format (the fallback's model with status `loaded`), so clients that pick "the loaded model" keep working. A response already streaming from the router when it fails can't move; only new requests do.

## Options

| Option | Default | Meaning |
|---|---|---|
| `upstream` | `http://10.0.1.161:8080` | The llama.cpp router |
| `wait_seconds` | 30 | How long to wait for a model during a swap |
| `cache_seconds` | 5 | How long to reuse a `/v1/models` answer |
| `fallback_model` | empty | Model to name when nothing loads in time (empty = answer 503) |
| `log_requests` | true | Log each rewrite (`model 'gemma' -> 'gemma-12b'`) |
| `fallback_upstream` | empty | Fallback server base URL, e.g. `http://10.0.1.220:8888` (empty = no fallback) |
| `fallback_api_key` | empty | Bearer key for the fallback server |
| `fallback_thinking` | false | Leave the fallback model's thinking on |
| `status_timeout` | 10 | Seconds to wait for the router's `/v1/models` before using the fallback |
| `retry_seconds` | 60 | How long to stay on the fallback before trying the router again |

## Use from another add-on (Frigate)

Other add-ons reach it by its add-on hostname on port 8080, shown on the add-on's Info page (`<repo-id>-llm-loaded-proxy`). For Frigate:

```yaml
genai:
  default:
    provider: openai
    base_url: http://<repo-id>-llm-loaded-proxy:8080
    api_key: <your router key>
    model: loaded        # any name; the proxy replaces it
```

The host port (8080/tcp) is off by default. Turn it on in the add-on's Network settings only if something outside the add-on network needs it.

`GET /healthz` (no auth) reports which server is active (`router` or `fallback`) and why, the last models seen loaded on each, the last rewrite and the last switch.

## Use from Home Assistant

Home Assistant reaches add-ons by the same hostname. For an OpenAI-compatible integration (e.g. Local OpenAI LLM), set the base URL to `http://<repo-id>-llm-loaded-proxy:8080/v1`.
