import json
import logging
import os
import signal
import time
from datetime import datetime

import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379")
QUEUE_NAME = "orders:queue"
RESULT_TTL = 3600

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

running = True


def _stop(sig, frame):
    global running
    running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def process_order(order: dict) -> dict:
    log.info("processando pedido %s", order["order_id"])

    steps = [
        ("validando", 0.3),
        ("reservando estoque", 0.5),
        ("cobrando", 0.8),
        ("confirmando", 0.2),
    ]
    for step, delay in steps:
        log.info("  %s...", step)
        time.sleep(delay)

    return {
        **order,
        "status": "completed",
        "processed_at": datetime.utcnow().isoformat(),
        "total_items": sum(i.get("qty", 1) for i in order.get("items", [])),
    }


def main():
    r = redis.from_url(REDIS_URL, encoding="utf-8", decode_responses=True)

    for attempt in range(10):
        try:
            r.ping()
            log.info("redis ok")
            break
        except redis.exceptions.ConnectionError:
            log.warning("aguardando redis... (%d/10)", attempt + 1)
            time.sleep(3)
    else:
        raise SystemExit("redis indisponível")

    log.info("aguardando pedidos em '%s'", QUEUE_NAME)

    while running:
        try:
            result = r.brpop(QUEUE_NAME, timeout=5)
            if result is None:
                continue

            _, raw = result
            order = json.loads(raw)
            processed = process_order(order)

            r.setex(f"order:result:{processed['order_id']}", RESULT_TTL, json.dumps(processed))
            r.incr("stats:orders:processed")

        except redis.exceptions.ConnectionError as exc:
            log.error("conexão perdida: %s", exc)
            time.sleep(5)
        except json.JSONDecodeError:
            log.error("payload inválido, ignorando")
        except Exception as exc:
            log.exception("erro: %s", exc)
            time.sleep(1)

    log.info("worker encerrado")


if __name__ == "__main__":
    main()
