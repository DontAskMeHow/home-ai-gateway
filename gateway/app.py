"""Домашний AI-шлюз: OpenAI-совместимый прокси над self-hosted парком моделей.

Слой отвечает за:
  - один вход для всех потребителей (чат, список моделей, здоровье, метрики, учёт);
  - маршрутизацию по алиасам с таймаутами, ретраями и запасными апстримами;
  - авторизацию по виртуальным ключам: неизвестный или пустой — 401;
  - учёт токенов по четырём букетам и стоимости по двум таблицам цен;
  - лимиты на ключ (rpm / tpm / дневной бюджет) с настоящим отклонением запроса;
  - честную деградацию: не стало апстрима — 503; транзиентные 5xx для
    терпеливых ключей (`patient`) — ретраи той же модели с бэк-оффом, пока
    апстрим жив по пробам; сеть и read-таймауты не ретраятся.

Адреса и токены живут в конфиге (`config.local.yaml`), здесь их нет.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from . import config as cfg_mod
from . import limits as limits_mod
from . import metrics as metrics_mod
from . import store

DEFAULT_KEY = "default"


def _auth_key(request: Request, cfg: dict) -> str | None:
    """Имя ключа из Authorization; None — неизвестный или отсутствующий токен.

    Конфиг без ключей (локальные пробы) сохраняет прежнее поведение: default.
    """
    token = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    if not cfg["keys"]:
        return DEFAULT_KEY
    for name, conf in cfg["keys"].items():
        expected = conf.get("token") or name
        if token and token == expected:
            return name
    return None


def _key_conf(cfg: dict, key_name: str) -> dict:
    if key_name in cfg["keys"]:
        return cfg["keys"][key_name]
    return {"models": list(cfg["upstreams"]), "rpm": 60, "tpm": 200_000,
            "daily_budget_usd": 10.0}


def _buckets(usage: dict, answer: str, prompt_text: str) -> tuple[int, int, int, int]:
    """Четыре букета из usage; при отсутствии usage — оценка по длине текста."""
    details = usage.get("prompt_tokens_details") or {}
    out_details = usage.get("completion_tokens_details") or {}
    prompt = int(usage.get("prompt_tokens") or 0)
    completion = int(usage.get("completion_tokens") or 0)
    cached = int(details.get("cached_tokens") or 0)
    reasoning = int(out_details.get("reasoning_tokens") or 0)
    if not prompt:
        prompt = store.estimate_tokens(prompt_text)
    if not completion:
        completion = store.estimate_tokens(answer)
    return prompt, cached, completion, reasoning


def _answer_text(payload: dict) -> str:
    try:
        message = payload["choices"][0]["message"]
    except (KeyError, IndexError, TypeError):
        return ""
    parts = [message.get("content") or "",
             message.get("reasoning") or message.get("reasoning_content") or ""]
    return " ".join(part for part in parts if part)


def _prompt_text(payload: dict) -> str:
    parts = [str(message.get("content") or "")
             for message in payload.get("messages") or [] if isinstance(message, dict)]
    return " ".join(parts)


async def _body_json(request: Request) -> dict:
    """Толергантный разбор тела: консоль Windows умеет присылать OEM-кодировку."""
    raw = await request.body()
    for encoding in ("utf-8", "cp1251", "cp866"):
        try:
            return json.loads(raw.decode(encoding))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
    return {}


def _usage_from_sse(text: str) -> tuple[dict, str]:
    """Usage из финального чанка и склеенный текст ответа SSE-потока."""
    usage: dict = {}
    pieces: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("data:"):
            continue
        body = line[5:].strip()
        if not body or body == "[DONE]":
            continue
        try:
            obj = json.loads(body)
        except json.JSONDecodeError:
            continue
        if isinstance(obj.get("usage"), dict):
            usage = obj["usage"]
        for choice in obj.get("choices") or []:
            piece_source = choice.get("delta") or choice.get("message") or {}
            piece = (piece_source.get("content")
                     or piece_source.get("reasoning")
                     or piece_source.get("reasoning_content") or "")
            if piece:
                pieces.append(piece)
    return usage, "".join(pieces)


def _responses_prompt_text(payload: dict) -> str:
    """Текст промпта из тела responses API (`input` — строка или список частей)."""
    source = payload.get("input")
    if isinstance(source, str):
        return source
    parts: list[str] = []
    for item in source or []:
        if isinstance(item, dict):
            content = item.get("content")
            if isinstance(content, str):
                parts.append(content)
            elif isinstance(content, list):
                parts.extend(str(part.get("text") or "")
                             for part in content if isinstance(part, dict))
        else:
            parts.append(str(item))
    return " ".join(part for part in parts if part)


def _responses_answer_text(payload: dict) -> str:
    """Текст ответа responses API (для оценки токенов при пустом usage)."""
    pieces: list[str] = []
    for item in payload.get("output") or []:
        if not isinstance(item, dict) or item.get("type") != "message":
            continue
        for part in item.get("content") or []:
            if isinstance(part, dict) and "text" in (part.get("type") or ""):
                pieces.append(str(part.get("text") or ""))
    return " ".join(pieces)


def _buckets_responses(usage: dict, answer: str,
                       prompt_text: str) -> tuple[int, int, int, int]:
    """Букеты из usage responses API: input/output-токены и их details."""
    in_details = usage.get("input_tokens_details") or {}
    out_details = usage.get("output_tokens_details") or {}
    prompt = int(usage.get("input_tokens") or 0)
    completion = int(usage.get("output_tokens") or 0)
    cached = int(in_details.get("cached_tokens") or 0)
    reasoning = int(out_details.get("reasoning_tokens") or 0)
    if not prompt:
        prompt = store.estimate_tokens(prompt_text)
    if not completion:
        completion = store.estimate_tokens(answer)
    return prompt, cached, completion, reasoning


def _usage_from_sse_responses(text: str) -> tuple[dict, str]:
    """Usage из события response.completed и текст из дельт SSE responses API."""
    usage: dict = {}
    pieces: list[str] = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("data:"):
            continue
        body = line[5:].strip()
        if not body or body == "[DONE]":
            continue
        try:
            obj = json.loads(body)
        except json.JSONDecodeError:
            continue
        event = obj.get("type") or ""
        if event == "response.completed":
            response_obj = obj.get("response") or {}
            if isinstance(response_obj.get("usage"), dict):
                usage = response_obj["usage"]
        if event == "response.output_text.delta":
            delta = obj.get("delta")
            if delta:
                pieces.append(str(delta))
    return usage, "".join(pieces)


def _chat_stream_done(text: str, usage: dict) -> bool:
    """Штатное завершение chat-SSE: маркер [DONE] или usage в финальном чанке."""
    return "data: [DONE]" in text or bool(usage)


def _responses_stream_done(text: str, usage: dict) -> bool:
    """Штатное завершение responses-SSE: [DONE], response.completed или usage."""
    return "data: [DONE]" in text or "response.completed" in text or bool(usage)


async def _probe_loop(client: httpx.AsyncClient, cfg: dict, health: dict,
                      errors: dict, probe_fails: dict) -> None:
    interval = float(cfg.get("probe_interval_s", 30))
    while True:
        for name, up in cfg["upstreams"].items():
            url = up["base_url"].rstrip("/") + "/models"
            headers = {}
            if up.get("api_key"):
                headers["Authorization"] = f"Bearer {up['api_key']}"
            try:
                resp = await client.get(url, headers=headers, timeout=10.0)
                health[name] = resp.status_code < 400
                errors[name] = "" if health[name] else f"HTTP {resp.status_code}"
            except Exception as exc:
                health[name] = False
                errors[name] = f"{type(exc).__name__}: {exc}"[:160]
            probe_fails[name] = 0 if health[name] else probe_fails.get(name, 0) + 1
        await asyncio.sleep(interval)


def create_app(config_path: str | None = None) -> FastAPI:
    cfg = cfg_mod.load(config_path)
    conn = store.connect(cfg.get("db", "./data/gateway.db"))
    jsonl_path = cfg.get("log", "./data/usage.jsonl")
    health: dict[str, bool] = {name: False for name in cfg["upstreams"]}
    errors: dict[str, str] = {name: "не опрослен" for name in cfg["upstreams"]}
    # последовательные неудачи проб (30 с): 4+ подряд = апстрим мёртв ~2 мин,
    # ретраи терпеливого режима отключаются — модель реально недоступна
    probe_fails: dict[str, int] = {name: 0 for name in cfg["upstreams"]}
    retry_counts: dict[str, int] = {name: 0 for name in cfg["upstreams"]}
    active_counts: dict[str, int] = {name: 0 for name in cfg["upstreams"]}
    external_active: dict[str, tuple[float, dict[str, int]]] = {}
    samples: deque[float] = deque(maxlen=2000)

    def _merged_active() -> dict[str, int]:
        merged = dict(active_counts)
        now_mono = time.monotonic()
        expired = [k for k, (exp, _cnts) in external_active.items() if now_mono > exp]
        for k in expired:
            external_active.pop(k, None)
        for _exp, cnts in external_active.values():
            for m_name, cnt in cnts.items():
                merged[m_name] = merged.get(m_name, 0) + cnt
        return merged

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # До апстримов по умолчанию идём напрямую: системный прокси рабочих машин
        # часто не пропускает внутренние адреса. Включается ключом `trust_env: true`.
        app.state.client = httpx.AsyncClient(trust_env=bool(cfg.get("trust_env", False)))
        task = asyncio.create_task(_probe_loop(app.state.client, cfg, health, errors,
                                                probe_fails))
        store.prune(conn, int(cfg.get("retention_days", 90)))
        try:
            yield
        finally:
            task.cancel()
            await app.state.client.aclose()
            conn.close()

    app = FastAPI(title="home ai gateway", lifespan=lifespan)

    def chain_of(alias: str) -> list[str]:
        names = [alias]
        for extra in cfg["upstreams"][alias].get("fallback") or []:
            if extra not in names:
                names.append(extra)
        return names

    def _gpt_week() -> dict | None:
        """Токены GPT с начала текущего недельного окна.

        Якорь сброса — `gpt_week_reset_at` в конфиге (MSK или любой offset);
        окно до якоря — предыдущая неделя, после — каждая следующая от якоря.
        """
        anchor = cfg.get("gpt_week_reset_at")
        limit = cfg.get("gpt_week_limit_tokens")
        if not anchor or not limit:
            return None
        start = datetime.fromisoformat(anchor).astimezone(timezone.utc)
        now = datetime.now(timezone.utc)
        if now < start:
            window_start = start - timedelta(weeks=1)
        else:
            weeks = int((now - start).total_seconds() // (7 * 86400))
            window_start = start + timedelta(weeks=weeks)
        since_z = window_start.strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"tokens": store.tokens_since(conn, since_z), "limit": int(limit)}

    async def call_upstream(client: httpx.AsyncClient, name: str, payload: dict,
                            stream: bool, path: str = "/chat/completions",
                            patient: bool = False):
        up = cfg["upstreams"][name]
        url = up["base_url"].rstrip("/") + path
        headers = {"Content-Type": "application/json"}
        if up.get("api_key"):
            headers["Authorization"] = f"Bearer {up['api_key']}"
        body = dict(payload)
        body["model"] = up["model"]
        timeout = httpx.Timeout(float(up["timeout_s"]), connect=10.0)

        # Паузы между попытками: мгновенные `retries` + терпеливый бэк-офф.
        # Терпеливый режим (ключ `patient`) ретраит транзиентные 5xx только
        # пока апстрим жив по пробам (4+ подряд неудач — ретраи отключены).
        pauses = [0.0] * int(up.get("retries", 0))
        if patient and probe_fails.get(name, 0) < 4:
            pauses += [float(p) for p in up.get("retry_backoff_s") or []]

        last_error = "апстрим не настроен"
        for attempt, pause in enumerate((0.0, *pauses)):
            if attempt:
                retry_counts[name] = retry_counts.get(name, 0) + 1
                if pause:
                    await asyncio.sleep(pause)
            try:
                if stream:
                    request = client.build_request("POST", url, json=body,
                                                   headers=headers, timeout=timeout)
                    resp = await client.send(request, stream=True)
                else:
                    resp = await client.post(url, json=body, headers=headers,
                                             timeout=timeout)
                if resp.status_code >= 500:
                    last_error = f"{name}: HTTP {resp.status_code}"
                    if stream:
                        await resp.aclose()
                    continue
                return resp
            except (httpx.ConnectTimeout, httpx.ConnectError) as exc:
                # сеть до апстрима отвалилась — ретраи бессмысленны
                raise RuntimeError(f"{name}: {type(exc).__name__}") from exc
            except httpx.TimeoutException as exc:
                # read-таймаут: генерация уже шла дольше timeout_s, не дублируем
                raise RuntimeError(f"{name}: {type(exc).__name__}") from exc
            except Exception as exc:
                # прочие обрывы транспорта (ReadError, RemoteProtocolError…) —
                # отказ без ретрая, с честной записью в журнал
                raise RuntimeError(f"{name}: {type(exc).__name__}") from exc
        raise RuntimeError(last_error)

    def finish(key_name: str, upstream: str, prompt: int, cached: int, completion: int,
               reasoning: int, started: float, status: str,
               prompt_text: str = "") -> dict:
        up = cfg["upstreams"][upstream]
        cost_tco = store.compute_cost(up["price"], prompt, cached, completion)
        cost_api = store.compute_cost(up["api_price"], prompt, cached, completion)
        latency_ms = (time.perf_counter() - started) * 1000
        samples.append(latency_ms / 1000)
        info = None
        if prompt_text:
            digest = hashlib.sha1(prompt_text.encode("utf-8")).hexdigest()
            info = {"prompt_chars": len(prompt_text), "prompt_hash": digest[:12]}
        return store.record(conn, jsonl_path, key=key_name, model=upstream,
                            prompt=prompt, cached=cached, completion=completion,
                            reasoning=reasoning, latency_ms=latency_ms, status=status,
                            cost_tco=cost_tco, cost_api=cost_api, prompt_info=info)

    @app.get("/healthz")
    async def healthz():
        return {"config": os.path.basename(str(cfg.get("_path", ""))),
                "upstreams": health, "probe_errors": errors,
                "totals": store.totals(conn)}

    @app.get("/v1/models")
    async def models():
        data = [{"id": up["model"], "object": "model", "owned_by": name}
                for name, up in cfg["upstreams"].items()]
        data += [{"id": name, "object": "model", "owned_by": "alias"}
                 for name in cfg["upstreams"]]
        return {"object": "list", "data": data}

    @app.get("/v1/usage")
    async def usage(since: int = 7, key: str | None = None):
        return {"rows": store.report(conn, since_days=since, key=key)}

    @app.get("/metrics")
    async def metrics():
        text = metrics_mod.render(conn, health, list(samples), week=_gpt_week(),
                                  retries=retry_counts, active=_merged_active())
        return StreamingResponse(iter([text]),
                                 media_type="text/plain; version=0.0.4")

    _model_re = re.compile(r"^[a-zA-Z0-9._:/-]{1,120}$")

    def _norm_ts(raw_ts: object) -> str | None:
        if not raw_ts:
            return None
        if isinstance(raw_ts, str):
            try:
                dt = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                return None
        return None

    @app.post("/v1/ingest")
    async def ingest(request: Request):
        key_name = _auth_key(request, cfg)
        if key_name is None:
            return JSONResponse({"error": {"message": "неизвестный или отсутствующий ключ",
                                           "type": "AuthenticationError"}},
                                status_code=401)
        key_conf = _key_conf(cfg, key_name)
        if cfg["keys"] and not key_conf.get("ingest", False):
            return JSONResponse({"error": {"message": f"ключу {key_name} не разрешён ingest",
                                           "type": "ForbiddenError"}},
                                status_code=403)
        payload = await _body_json(request)
        if not isinstance(payload, dict):
            return JSONResponse({"error": {"message": "ожидается JSON-объект",
                                           "type": "BadRequestError"}}, status_code=400)

        if "active" in payload:
            active_raw = payload.get("active")
            if not isinstance(active_raw, dict):
                return JSONResponse({"error": {"message": "`active` должен быть объектом",
                                               "type": "BadRequestError"}}, status_code=400)
            try:
                ttl_s = min(max(float(payload.get("active_ttl_s", 45)), 5.0), 300.0)
            except (TypeError, ValueError):
                ttl_s = 45.0
            clean_counts: dict[str, int] = {}
            for m_name, val in active_raw.items():
                if not isinstance(m_name, str) or not _model_re.match(m_name):
                    continue
                try:
                    ival = int(val)
                except (TypeError, ValueError):
                    continue
                if ival > 0:
                    clean_counts[m_name] = ival
            external_active[key_name] = (time.monotonic() + ttl_s, clean_counts)

        events = payload.get("events") or []
        if not isinstance(events, list):
            return JSONResponse({"error": {"message": "`events` должен быть списком",
                                           "type": "BadRequestError"}}, status_code=400)

        now_utc = datetime.now(timezone.utc)
        inserted_cnt = 0
        dup_cnt = 0
        for idx, ev in enumerate(events):
            if not isinstance(ev, dict):
                return JSONResponse({"error": {"message": f"events[{idx}] не объект",
                                               "type": "BadRequestError"}}, status_code=400)
            model = ev.get("model")
            if not isinstance(model, str) or not _model_re.match(model):
                return JSONResponse({"error": {"message": f"events[{idx}]: некорректный `model`",
                                               "type": "BadRequestError"}}, status_code=400)
            try:
                prompt = max(0, int(ev.get("prompt", 0)))
                cached = max(0, int(ev.get("cached", 0)))
                completion = max(0, int(ev.get("completion", 0)))
                reasoning = max(0, int(ev.get("reasoning", 0)))
                latency_ms = max(0.0, float(ev.get("latency_ms", 0.0)))
            except (TypeError, ValueError):
                return JSONResponse({"error": {"message": f"events[{idx}]: некорректные числовые поля",
                                               "type": "BadRequestError"}}, status_code=400)
            cached = min(cached, prompt)
            reasoning = min(reasoning, completion)
            status_val = str(ev.get("status") or "ok")[:80]
            event_id_raw = ev.get("event_id")
            event_id = str(event_id_raw)[:160] if event_id_raw is not None else None
            ts_str = _norm_ts(ev.get("ts"))
            price_tbl, api_price_tbl = cfg_mod.model_prices(cfg, model)
            cost_tco = store.compute_cost(price_tbl, prompt, cached, completion)
            cost_api = store.compute_cost(api_price_tbl, prompt, cached, completion)
            _row, inserted = store.record_ingest(
                conn, jsonl_path, event_id=event_id, key=key_name, model=model,
                prompt=prompt, cached=cached, completion=completion,
                reasoning=reasoning, latency_ms=latency_ms, status=status_val,
                cost_tco=cost_tco, cost_api=cost_api, ts=ts_str,
            )
            if inserted:
                inserted_cnt += 1
                if latency_ms > 0:
                    if ts_str is None:
                        samples.append(latency_ms / 1000.0)
                    else:
                        ev_dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
                        if (now_utc - ev_dt).total_seconds() <= 600:
                            samples.append(latency_ms / 1000.0)
            else:
                dup_cnt += 1

        return {"inserted": inserted_cnt, "duplicates": dup_cnt, "total": len(events)}

    @app.post("/v1/chat/completions")
    async def chat(request: Request):
        payload = await _body_json(request)
        if not payload.get("messages"):
            return JSONResponse({"error": {"message": "нужны сообщения в `messages`",
                                           "type": "BadRequestError"}}, status_code=400)
        key_name = _auth_key(request, cfg)
        if key_name is None:
            return JSONResponse({"error": {"message": "неизвестный или отсутствующий ключ",
                                           "type": "AuthenticationError"}},
                                status_code=401)
        key_conf = _key_conf(cfg, key_name)

        alias = cfg_mod.resolve_upstream(cfg, payload.get("model"))
        if alias is None:
            return JSONResponse({"error": {"message": f"неизвестная модель: "
                                                       f"{payload.get('model')}",
                                           "type": "BadRequestError"}}, status_code=400)
        if key_conf.get("models") and alias not in key_conf["models"]:
            return JSONResponse({"error": {"message": f"ключу {key_name} недоступна "
                                                       f"модель {alias}",
                                           "type": "ForbiddenError"}}, status_code=403)

        ok, verdict = limits_mod.check(conn, key_name, key_conf)
        headers = dict(verdict["headers"])
        if not ok:
            return JSONResponse({"error": {"message": verdict["reason"],
                                           "type": "RateLimitError"}},
                                status_code=429, headers=headers)

        chain = chain_of(alias)
        stream = bool(payload.get("stream"))
        prompt_text = _prompt_text(payload)
        patient = bool(key_conf.get("patient"))
        client: httpx.AsyncClient = request.app.state.client
        started = time.perf_counter()

        for name in chain:
            active_counts[name] = active_counts.get(name, 0) + 1
            try:
                resp = await call_upstream(client, name, payload, stream,
                                           patient=patient)
            except RuntimeError as exc:
                active_counts[name] = max(0, active_counts.get(name, 1) - 1)
                finish(key_name, name, 0, 0, 0, 0, started, f"error:{exc}"[:80],
                       prompt_text)
                if name is chain[-1]:
                    return JSONResponse({"error": {"message": str(exc),
                                                   "type": "UpstreamUnavailable"}},
                                        status_code=503, headers=headers)
                continue

            if stream:
                headers["x-gateway-upstream"] = name

                async def relay(response=resp, upstream=name):
                    collected: list[str] = []
                    status: str | None = None
                    try:
                        try:
                            async for chunk in response.aiter_text():
                                collected.append(chunk)
                                yield chunk
                        except Exception as exc:
                            status = f"error:stream:{type(exc).__name__}"[:80]
                        finally:
                            await response.aclose()
                        text = "".join(collected)
                        usage_obj, answer = _usage_from_sse(text)
                        if status is None:
                            status = ("ok" if _chat_stream_done(text, usage_obj)
                                      else "error:stream_aborted")
                        prompt, cached, completion, reasoning = _buckets(
                            usage_obj, answer, prompt_text)
                        finish(key_name, upstream, prompt, cached, completion,
                               reasoning, started, status, prompt_text)
                    except (GeneratorExit, asyncio.CancelledError):
                        # клиент ушёл до конца стрима: апстрим закрыть, учёт честный
                        await response.aclose()
                        usage_obj, answer = _usage_from_sse("".join(collected))
                        prompt, cached, completion, reasoning = _buckets(
                            usage_obj, answer, prompt_text)
                        finish(key_name, upstream, prompt, cached, completion,
                               reasoning, started, "error:client_aborted",
                               prompt_text)
                        raise
                    finally:
                        active_counts[upstream] = max(0, active_counts.get(upstream, 1) - 1)

                return StreamingResponse(relay(), media_type="text/event-stream",
                                         headers=headers)

            active_counts[name] = max(0, active_counts.get(name, 1) - 1)
            data = resp.json()
            usage_obj = data.get("usage") or {}
            answer = _answer_text(data)
            prompt, cached, completion, reasoning = _buckets(usage_obj, answer,
                                                            prompt_text)
            finish(key_name, name, prompt, cached, completion, reasoning, started, "ok",
                   prompt_text)
            headers.update(limits_mod.check(conn, key_name, key_conf)[1]["headers"])
            headers["x-gateway-upstream"] = name
            return JSONResponse(data, headers=headers)

        return JSONResponse({"error": {"message": "все апстримы недоступны",
                                       "type": "UpstreamUnavailable"}},
                            status_code=503, headers=headers)

    @app.post("/v1/responses")
    async def responses(request: Request):
        payload = await _body_json(request)
        if not payload.get("model") or "input" not in payload:
            return JSONResponse({"error": {"message": "нужны `model` и `input`",
                                           "type": "BadRequestError"}}, status_code=400)
        key_name = _auth_key(request, cfg)
        if key_name is None:
            return JSONResponse({"error": {"message": "неизвестный или отсутствующий ключ",
                                           "type": "AuthenticationError"}},
                                status_code=401)
        key_conf = _key_conf(cfg, key_name)

        alias = cfg_mod.resolve_upstream(cfg, payload.get("model"))
        if alias is None:
            return JSONResponse({"error": {"message": f"неизвестная модель: "
                                                       f"{payload.get('model')}",
                                           "type": "BadRequestError"}}, status_code=400)
        if key_conf.get("models") and alias not in key_conf["models"]:
            return JSONResponse({"error": {"message": f"ключу {key_name} недоступна "
                                                       f"модель {alias}",
                                           "type": "ForbiddenError"}}, status_code=403)

        ok, verdict = limits_mod.check(conn, key_name, key_conf)
        headers = dict(verdict["headers"])
        if not ok:
            return JSONResponse({"error": {"message": verdict["reason"],
                                           "type": "RateLimitError"}},
                                status_code=429, headers=headers)

        chain = chain_of(alias)
        stream = bool(payload.get("stream"))
        prompt_text = _responses_prompt_text(payload)
        patient = bool(key_conf.get("patient"))
        client: httpx.AsyncClient = request.app.state.client
        started = time.perf_counter()

        for name in chain:
            active_counts[name] = active_counts.get(name, 0) + 1
            try:
                resp = await call_upstream(client, name, payload, stream,
                                           path="/responses", patient=patient)
            except RuntimeError as exc:
                active_counts[name] = max(0, active_counts.get(name, 1) - 1)
                finish(key_name, name, 0, 0, 0, 0, started, f"error:{exc}"[:80],
                       prompt_text)
                if name is chain[-1]:
                    return JSONResponse({"error": {"message": str(exc),
                                                   "type": "UpstreamUnavailable"}},
                                        status_code=503, headers=headers)
                continue

            if stream:
                headers["x-gateway-upstream"] = name

                async def relay(response=resp, upstream=name):
                    collected: list[str] = []
                    status: str | None = None
                    try:
                        try:
                            async for chunk in response.aiter_text():
                                collected.append(chunk)
                                yield chunk
                        except Exception as exc:
                            status = f"error:stream:{type(exc).__name__}"[:80]
                        finally:
                            await response.aclose()
                        text = "".join(collected)
                        usage_obj, answer = _usage_from_sse_responses(text)
                        if status is None:
                            status = ("ok" if _responses_stream_done(text, usage_obj)
                                      else "error:stream_aborted")
                        prompt, cached, completion, reasoning = _buckets_responses(
                            usage_obj, answer, prompt_text)
                        finish(key_name, upstream, prompt, cached, completion,
                               reasoning, started, status, prompt_text)
                    except (GeneratorExit, asyncio.CancelledError):
                        # клиент ушёл до конца стрима: апстрим закрыть, учёт честный
                        await response.aclose()
                        usage_obj, answer = _usage_from_sse_responses(
                            "".join(collected))
                        prompt, cached, completion, reasoning = _buckets_responses(
                            usage_obj, answer, prompt_text)
                        finish(key_name, upstream, prompt, cached, completion,
                               reasoning, started, "error:client_aborted",
                               prompt_text)
                        raise
                    finally:
                        active_counts[upstream] = max(0, active_counts.get(upstream, 1) - 1)

                return StreamingResponse(relay(), media_type="text/event-stream",
                                         headers=headers)

            active_counts[name] = max(0, active_counts.get(name, 1) - 1)
            data = resp.json()
            usage_obj = data.get("usage") or {}
            answer = _responses_answer_text(data)
            prompt, cached, completion, reasoning = _buckets_responses(
                usage_obj, answer, prompt_text)
            finish(key_name, name, prompt, cached, completion, reasoning, started, "ok",
                   prompt_text)
            headers.update(limits_mod.check(conn, key_name, key_conf)[1]["headers"])
            headers["x-gateway-upstream"] = name
            return JSONResponse(data, headers=headers)

        return JSONResponse({"error": {"message": "все апстримы недоступны",
                                       "type": "UpstreamUnavailable"}},
                            status_code=503, headers=headers)

    return app


def serve(config_path: str | None = None) -> None:
    """Запуск сервера: `python -m gateway.app`."""
    import uvicorn

    cfg = cfg_mod.load(config_path)
    app = create_app(config_path)
    uvicorn.run(app, host=cfg["listen"]["host"], port=int(cfg["listen"]["port"]))


if __name__ == "__main__":
    serve()
