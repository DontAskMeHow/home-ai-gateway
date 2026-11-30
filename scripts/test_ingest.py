"""Локальный тест эндпоинта /v1/ingest, дедупликации, active heartbeat и миграции БД.

    docker run --rm --network host -v "$PWD:/app" -w /app \
        home-ai-gateway:1.7 python scripts/test_ingest.py
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx

GW_PORT = 18083
GW_BASE = f"http://127.0.0.1:{GW_PORT}"


def check(label: str, ok: bool, detail: str = "") -> bool:
    print(f"{'PASS' if ok else 'FAIL'} {label}{(' — ' + detail) if detail else ''}")
    return ok


def write_config(tmp: Path) -> Path:
    cfg = f"""
listen:
  host: 127.0.0.1
  port: {GW_PORT}
probe_interval_s: 30
retention_days: 7
db: {tmp}/gw.db
log: {tmp}/usage.jsonl
upstreams:
  gemini-hydrogen:
    base_url: http://127.0.0.1:1/unused/v1
    model: gemini-4-hydrogen
    timeout_s: 10
    retries: 0
    price: {{input: 0, cached_input: 0, output: 0}}
    api_price: {{input: 1.5, cached_input: 0.15, output: 7.5}}
ingest_prices:
  gemini-neon:
    price: {{input: 0, cached_input: 0, output: 0}}
    api_price: {{input: 3.0, cached_input: 0.3, output: 15.0}}
keys:
  ingester:
    token: sk-test-ingest
    ingest: true
    models: []
  reader:
    token: sk-test-reader
    ingest: false
"""
    path = tmp / "config.yaml"
    path.write_text(cfg, encoding="utf-8")
    return path


def seed_legacy_db(db_path: Path) -> None:
    """Создаёт старую БД без колонки event_id и с одной существующей строкой."""
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE events (
            id         INTEGER PRIMARY KEY,
            ts         TEXT NOT NULL,
            key        TEXT NOT NULL,
            model      TEXT NOT NULL,
            prompt     INTEGER NOT NULL DEFAULT 0,
            cached     INTEGER NOT NULL DEFAULT 0,
            completion INTEGER NOT NULL DEFAULT 0,
            reasoning  INTEGER NOT NULL DEFAULT 0,
            latency_ms REAL NOT NULL DEFAULT 0,
            status     TEXT NOT NULL,
            cost_tco   REAL NOT NULL DEFAULT 0,
            cost_api   REAL NOT NULL DEFAULT 0
        );
        INSERT INTO events (ts, key, model, prompt, cached, completion, reasoning,
                            latency_ms, status, cost_tco, cost_api)
        VALUES ('2026-11-30T00:00:00Z', 'reader', 'gemini-hydrogen', 100, 20, 50, 10,
                1000.0, 'ok', 0.0, 0.0005);
        """
    )
    conn.commit()
    conn.close()


def wait_up(client: httpx.Client) -> None:
    for _ in range(60):
        try:
            if client.get(f"{GW_BASE}/healthz").status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.2)
    raise RuntimeError("шлюз не поднялся")


def main() -> int:
    tmp = Path(tempfile.mkdtemp(prefix="gw-ingest-test-"))
    db_path = tmp / "gw.db"
    seed_legacy_db(db_path)

    gw = subprocess.Popen(
        [sys.executable, "run.py", str(write_config(tmp))],
        cwd=str(Path(__file__).resolve().parent.parent),
    )
    results: list[bool] = []
    try:
        client = httpx.Client(trust_env=False, timeout=15.0)
        wait_up(client)

        # T5: миграция старой БД сохранила существующую строку и добавила event_id
        conn = sqlite3.connect(str(db_path))
        cols = {r[1] for r in conn.execute("PRAGMA table_info(events)").fetchall()}
        legacy_cnt = conn.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        conn.close()
        results.append(check("T5 миграция БД: колонка event_id и старая строка на месте",
                             "event_id" in cols and legacy_cnt == 1,
                             f"cols={sorted(cols)}, cnt={legacy_cnt}"))

        # T1: 401 и 403
        r_noauth = client.post(f"{GW_BASE}/v1/ingest", json={"events": []})
        r_bad = client.post(f"{GW_BASE}/v1/ingest",
                            headers={"Authorization": "Bearer sk-unknown"},
                            json={"events": []})
        r_forb = client.post(f"{GW_BASE}/v1/ingest",
                             headers={"Authorization": "Bearer sk-test-reader"},
                             json={"events": []})
        results.append(check("T1 авторизация /v1/ingest (401/401/403)",
                             r_noauth.status_code == 401
                             and r_bad.status_code == 401
                             and r_forb.status_code == 403,
                             f"{r_noauth.status_code}/{r_bad.status_code}/{r_forb.status_code}"))

        # T2: запись событий для upstream и ingest_prices + проверка метрик
        now_utc = datetime.now(timezone.utc)
        recent_ts = (now_utc - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        old_ts = (now_utc - timedelta(hours=30)).strftime("%Y-%m-%dT%H:%M:%SZ")
        batch = {
            "events": [
                {
                    "event_id": "ag:resp-1",
                    "ts": recent_ts,
                    "model": "gemini-neon",
                    "prompt": 1000,
                    "cached": 800,
                    "completion": 500,
                    "reasoning": 300,
                    "latency_ms": 5000.0,
                    "status": "ok",
                },
                {
                    "event_id": "ag:resp-2",
                    "ts": old_ts,
                    "model": "gemini-hydrogen",
                    "prompt": 2000,
                    "cached": 1000,
                    "completion": 400,
                    "reasoning": 100,
                    "latency_ms": 4000.0,
                    "status": "ok",
                },
            ]
        }
        r_ok = client.post(f"{GW_BASE}/v1/ingest",
                           headers={"Authorization": "Bearer sk-test-ingest"},
                           json=batch)
        body_ok = r_ok.json()
        results.append(check("T2 запись 2 событий через /v1/ingest",
                             r_ok.status_code == 200
                             and body_ok == {"inserted": 2, "duplicates": 0, "total": 2},
                             str(body_ok)))

        m = client.get(f"{GW_BASE}/metrics").text
        # api_cost для neon: (200*3.0 + 800*0.3 + 500*15.0)/1e6 = (600+240+7500)/1e6 = 0.008340
        # старое событие (30ч назад) не должно попасть в скользящую гистограмму samples (count == 1)
        results.append(check("T2 метрики: счётчики, букеты, api_cost и свежая гистограмма",
                             'gateway_requests_total 3' in m
                             and 'gateway_key_tokens_total{key="ingester",bucket="prompt"} 3000' in m
                             and 'gateway_model_tokens_total{model="gemini-neon"} 1500' in m
                             and 'gateway_model_bucket_tokens_total{model="gemini-neon",bucket="reasoning"} 300' in m
                             and 'gateway_model_cost_usd{model="gemini-neon",price="api"} 0.008340' in m
                             and 'gateway_model_generation_requests_total{model="gemini-neon"} 1' in m
                             and 'gateway_model_duration_seconds{model="gemini-neon",quantile="0.5"} 5.000' in m
                             and 'gateway_request_duration_seconds_count 1' in m,
                             "metrics check"))

        # T3: идемпотентность
        r_dup = client.post(f"{GW_BASE}/v1/ingest",
                            headers={"Authorization": "Bearer sk-test-ingest"},
                            json=batch)
        body_dup = r_dup.json()
        jsonl_lines = [l for l in (tmp / "usage.jsonl").read_text().splitlines() if l.strip()]
        m_after = client.get(f"{GW_BASE}/metrics").text
        results.append(check("T3 идемпотентность: повторный batch игнорируется",
                             r_dup.status_code == 200
                             and body_dup == {"inserted": 0, "duplicates": 2, "total": 2}
                             and len(jsonl_lines) == 2
                             and 'gateway_requests_total 3' in m_after,
                             f"{body_dup}, jsonl={len(jsonl_lines)}"))

        # T4: external_active heartbeat + TTL
        r_act = client.post(f"{GW_BASE}/v1/ingest",
                            headers={"Authorization": "Bearer sk-test-ingest"},
                            json={"events": [], "active": {"gemini-neon": 2}, "active_ttl_s": 5.0})
        m_act = client.get(f"{GW_BASE}/metrics").text
        has_act = 'gateway_model_active_requests{model="gemini-neon"} 2' in m_act
        time.sleep(5.4)
        m_exp = client.get(f"{GW_BASE}/metrics").text
        expired = 'gateway_model_active_requests{model="gemini-neon"}' not in m_exp
        results.append(check("T4 external_active heartbeat появляется и протухает по TTL",
                             r_act.status_code == 200 and has_act and expired,
                             f"has_act={has_act}, expired={expired}"))
    finally:
        gw.terminate()
        gw.wait(timeout=10)

    print(f"\n{'OK' if all(results) else 'ЕСТЬ ПАДЕНИЯ'}: {sum(results)}/{len(results)}")
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
