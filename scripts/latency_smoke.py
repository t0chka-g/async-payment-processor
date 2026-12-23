"""Локальный latency smoke без SLA: API POST/GET и публикация Outbox"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import time
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import asyncpg
import httpx


def _percentile(samples: list[float], percentile: float) -> float:
    """Возвращает nearest-rank percentile по выборке в миллисекундах"""
    if not samples:
        raise ValueError("samples must not be empty")
    ordered = sorted(samples)
    rank = max(1, int(round((percentile / 100.0) * len(ordered))))
    return ordered[min(rank, len(ordered)) - 1]


def _summary(samples: list[float]) -> dict[str, float]:
    """Считает min, median, p95 и max"""
    return {
        "min_ms": min(samples),
        "median_ms": statistics.median(samples),
        "p95_ms": _percentile(samples, 95),
        "max_ms": max(samples),
        "mean_ms": statistics.fmean(samples),
    }


async def _measure_api(
    client: httpx.AsyncClient,
    *,
    api_key: str,
    webhook_url: str,
    samples: int,
    warmup: int,
) -> tuple[list[float], list[float], list[str]]:
    """Измеряет latency прогретых POST и GET"""
    post_samples: list[float] = []
    get_samples: list[float] = []
    payment_ids: list[str] = []
    total = warmup + samples
    for index in range(total):
        payload = {
            "amount": "1500.00",
            "currency": "RUB",
            "description": "Latency smoke",
            "metadata": {"sample": str(index)},
            "webhook_url": webhook_url,
        }
        started = time.perf_counter()
        created = await client.post(
            "/api/v1/payments",
            headers={
                "X-API-Key": api_key,
                "Idempotency-Key": f"latency-{uuid4()}",
                "Content-Type": "application/json",
            },
            json=payload,
        )
        post_ms = (time.perf_counter() - started) * 1000
        created.raise_for_status()
        payment_id = str(created.json()["payment_id"])

        started = time.perf_counter()
        fetched = await client.get(
            f"/api/v1/payments/{payment_id}",
            headers={"X-API-Key": api_key},
        )
        get_ms = (time.perf_counter() - started) * 1000
        fetched.raise_for_status()
        if index >= warmup:
            post_samples.append(post_ms)
            get_samples.append(get_ms)
            payment_ids.append(payment_id)
    return post_samples, get_samples, payment_ids


async def _measure_outbox(
    database_url: str,
    payment_ids: list[str],
    *,
    timeout_seconds: float,
) -> list[float]:
    """Измеряет время от создания платежа до published_at первоначального события"""
    dsn = database_url.replace("postgresql+asyncpg://", "postgresql://")
    connection = await asyncpg.connect(dsn)
    samples: list[float] = []
    try:
        deadline = time.monotonic() + timeout_seconds
        pending = set(payment_ids)
        created_at: dict[str, datetime] = {}
        while pending and time.monotonic() < deadline:
            rows = await connection.fetch(
                """
                SELECT p.id::text AS payment_id,
                       p.created_at,
                       o.published_at
                FROM payments p
                JOIN outbox o ON o.aggregate_id = p.id
                WHERE p.id = ANY($1::uuid[])
                  AND o.deduplication_key = 'payment:' || p.id::text || ':created'
                """,
                list(pending),
            )
            now_rows = {row["payment_id"]: row for row in rows}
            for payment_id in list(pending):
                row = now_rows.get(payment_id)
                if row is None:
                    continue
                created_at[payment_id] = row["created_at"]
                published_at = row["published_at"]
                if published_at is None:
                    continue
                delta_ms = (published_at - row["created_at"]).total_seconds() * 1000
                samples.append(delta_ms)
                pending.remove(payment_id)
            if pending:
                await asyncio.sleep(0.05)
        if pending:
            raise TimeoutError(
                f"Outbox publication was not observed for {len(pending)} payments"
            )
    finally:
        await connection.close()
    return samples


async def run_smoke(args: argparse.Namespace) -> dict[str, Any]:
    """Выполняет прогрев и записывает фактические измерения"""
    timeout = httpx.Timeout(10.0)
    async with httpx.AsyncClient(base_url=args.base_url, timeout=timeout) as client:
        live = await client.get("/health/live")
        live.raise_for_status()
        ready = await client.get("/health/ready")
        ready.raise_for_status()
        post_samples, get_samples, payment_ids = await _measure_api(
            client,
            api_key=args.api_key,
            webhook_url=args.webhook_url,
            samples=args.samples,
            warmup=args.warmup,
        )
    outbox_samples = await _measure_outbox(
        args.database_url,
        payment_ids,
        timeout_seconds=args.outbox_timeout,
    )
    return {
        "measured_at": datetime.now(UTC).isoformat(),
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "base_url": args.base_url,
            "samples": args.samples,
            "warmup": args.warmup,
            "concurrency": 1,
            "note": "Local smoke measurements, not an SLA",
        },
        "post_latency": _summary(post_samples),
        "get_latency": _summary(get_samples),
        "outbox_publish_latency": _summary(outbox_samples),
        "raw_post_ms": post_samples,
        "raw_get_ms": get_samples,
        "raw_outbox_ms": outbox_samples,
    }


def parse_args() -> argparse.Namespace:
    """Читает параметры smoke-измерения"""
    parser = argparse.ArgumentParser(description="Local latency smoke without SLA")
    parser.add_argument(
        "--base-url",
        default=os.getenv("API_BASE_URL", "http://127.0.0.1:58001"),
    )
    parser.add_argument(
        "--api-key",
        default=os.getenv("API_KEY", "local-dev-only-api-key"),
    )
    parser.add_argument(
        "--database-url",
        default=os.getenv(
            "DATABASE_URL",
            "postgresql+asyncpg://payments:payments@127.0.0.1:55433/payments",
        ),
    )
    parser.add_argument(
        "--webhook-url",
        default=os.getenv("SMOKE_WEBHOOK_URL", "https://merchant.example/hooks"),
    )
    parser.add_argument("--samples", type=int, default=40)
    parser.add_argument("--warmup", type=int, default=5)
    parser.add_argument("--outbox-timeout", type=float, default=20.0)
    parser.add_argument("--output", default="")
    return parser.parse_args()


def main() -> None:
    """Запускает smoke и печатает JSON с фактическими результатами"""
    args = parse_args()
    result = asyncio.run(run_smoke(args))
    rendered = json.dumps(result, indent=2, ensure_ascii=False)
    print(rendered)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(rendered)
            handle.write("\n")


if __name__ == "__main__":
    main()
