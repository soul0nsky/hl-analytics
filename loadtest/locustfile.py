"""Нагрузка на hl-analytics: поток метрик от 100 IoT-устройств.

Каждый пользователь Locust — источник событий одного устройства, constant_throughput(5)
даёт 5 запросов в секунду на пользователя: 100 users = 500 RPS, 210 users ≈ 1040 RPS
(200 users дают 990–996 RPS: constant_throughput — потолок, а не среднее).
9 из 10 запросов — POST /ingest, 1 из 10 — GET /analyze.

Синтетика: база устройства 200–800 rps (своя у каждого устройства, детерминированно),
гауссов шум 5 %, 2 % событий — выбросы +50…+100 % с разметкой "injected": true.
"""
import itertools
import random
import time

from locust import FastHttpUser, constant_throughput, tag, task

DEVICES = 100
NOISE = 0.05
ANOMALY_SHARE = 0.02
_counter = itertools.count()


class Device(FastHttpUser):
    wait_time = constant_throughput(5)

    def on_start(self):
        n = next(_counter) % DEVICES
        self.device = f"dev-{n:03d}"
        self.base = random.Random(n).uniform(200, 800)

    @tag("ingest")
    @task(9)
    def ingest(self):
        injected = random.random() < ANOMALY_SHARE
        if injected:
            rps = self.base * random.uniform(1.5, 2.0)
        else:
            rps = max(0.0, self.base * (1 + random.gauss(0, NOISE)))
        self.client.post("/ingest", json={
            "device_id": self.device,
            "timestamp": int(time.time() * 1000),
            "cpu": round(random.uniform(20, 60), 1),
            "rps": round(rps, 2),
            "injected": injected,
        })

    @tag("analyze")
    @task(1)
    def analyze(self):
        dev = f"dev-{random.randrange(DEVICES):03d}"
        # 404 до первых событий устройства — не ошибка теста.
        with self.client.get(f"/analyze?device={dev}", name="/analyze", catch_response=True) as r:
            if r.status_code in (200, 404):
                r.success()
