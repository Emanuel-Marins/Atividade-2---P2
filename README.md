# redis-demo

FastAPI + Redis para estudar cache, filas e rate limiting.

## Subir

```bash
docker compose up --build
```

Docs: http://localhost:8000/docs

## Endpoints

**Cache (TTL 30s)**
```bash
curl -i http://localhost:8000/products/1
# X-Cache: MISS na primeira, HIT nas seguintes
```

**Fila**
```bash
curl -X POST http://localhost:8000/orders \
  -H "Content-Type: application/json" \
  -d '{"customer": "Ana", "items": [{"product_id": "1", "qty": 2}]}'

curl http://localhost:8000/orders/queue/status
docker logs worker -f
```

**Rate limiting (10 req/60s por IP)**
```bash
for i in $(seq 1 12); do
  echo -n "req $i: "
  curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8000/data
done
```

## Parar

```bash
docker compose down       # mantém dados
docker compose down -v    # limpa tudo
```
