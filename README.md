# Tomato Live: order dispatch and live tracking backend

FastAPI + Postgres + Redis. One deployable with clear modules: Order API, async dispatch worker (Redis queue),
rider-location ingestion (Redis GEO), realtime gateway (SSE), signed payment webhook, AI support.

- Interactive API docs: **`/docs`** (OpenAPI JSON at `/openapi.json`)
- Design and concurrency notes: see [ARCHITECTURE.md](ARCHITECTURE.md)

## Run it locally (Windows / Mac / Linux)

```bash
docker compose up -d                 # Postgres 16 + Redis 7
python -m venv .venv                 # Windows: .venv\Scripts\Activate.ps1   Mac/Linux: source .venv/bin/activate
pip install -r requirements.txt
copy .env.example .env               # Mac/Linux: cp .env.example .env
uvicorn app.main:app --reload        # PowerShell: set env first, see below
```

The app reads real environment variables (not the `.env` file by itself). In PowerShell:

```powershell
Get-Content .env | ForEach-Object { if ($_ -match '^\s*([^#=]+)=(.*)$') { Set-Item "env:$($matches[1])" $matches[2] } }
uvicorn app.main:app --reload
```

Open http://localhost:8000/docs. An admin is seeded from `ADMIN_EMAIL` / `ADMIN_PASSWORD`.

## Tests, simulator

```bash
pytest                                                    # 11 integration tests incl. dispatch races (real Postgres + Redis)
python scripts/simulate.py --riders 100 --orders 300 --seconds 120   # load simulator, asserts zero double assignment
```

The simulator needs the server running with `ENABLE_EVAL_HOOKS=true`.

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | local Postgres | Postgres connection |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection |
| `JWT_SECRET` | dev value | **set in production** |
| `ADMIN_EMAIL` / `ADMIN_PASSWORD` | admin@tomato.test / admin-change-me | seeded admin |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC secret for `/api/payments/webhook` |
| `ENABLE_EVAL_HOOKS` | `false` | enables `POST /api/eval/actors` |
| `OFFER_TTL_SECONDS` | 30 | time a rider has to accept |
| `RIDER_OFFLINE_AFTER_SECONDS` | 60 | silence before a rider is offline |
| `DISPATCH_RADIUS_METERS` | 5000 | first search radius (widens per failed attempt) |
| `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` | empty | optional LLM for `/api/support/ask` (any OpenAI-compatible API) |
| `RATE_LIMIT_*` | see `app/config.py` | per-user / per-IP limits |

## API summary

All JSON. Auth: `Authorization: Bearer <JWT>`. Errors always look like
`{"error": {"code", "message", "details", "request_id"}}`.

| Endpoint | Who | Notes |
|---|---|---|
| `POST /api/auth/register`, `/api/auth/login` | public | roles: customer, restaurant (needs lat/lng), rider |
| `POST /api/orders` | customer | `Idempotency-Key` header makes retries return the same order (`Idempotent-Replay: true`) |
| `GET /api/orders/{id}` | owner / assigned rider / admin | includes `id`, `status`, `total`, ETA |
| `POST /api/orders/{id}/status` | role-dependent | `{"status": "READY"}`; illegal move => `409 ILLEGAL_TRANSITION` |
| `GET /api/orders/{id}/track` | owner / admin | **SSE** stream (see below) |
| `POST /api/riders/{id}/location` | that rider | `{"lat","lng"}` every ~5 s |
| `GET /api/riders/{id}/offers` | that rider | `{"offers":[{"offer_id","order_id",...}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept` / `/reject` | that rider | `409 OFFER_EXPIRED` after the 30 s window |
| `POST /api/payments/webhook` | payment provider | HMAC-signed, see below |
| `POST /api/orders/{id}/pay` | customer | mock provider: sends a correctly signed webhook for you |
| `POST /api/support/ask` | any logged-in user | `{"question", "order_id"?}` |
| `GET /api/ops/delays`, `GET /api/admin/stats` | admin | delay classification, counts |
| `POST /api/eval/actors` | test hook | needs `ENABLE_EVAL_HOOKS=true` |

### Order lifecycle

`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`, and `CANCELLED` from PLACED/ACCEPTED (customer) or
PLACED/ACCEPTED/READY (restaurant). Payment success moves PLACED to ACCEPTED; accepting an unpaid order is `402`.
When the restaurant marks READY, dispatch offers it to the nearest online rider with a free slot.

### Payment webhook

`POST /api/payments/webhook`, header `X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`,
body `{"id", "type": "payment.succeeded", "data": {"order_id", "amount"}}`.
Bad or missing signature => 401; timestamp older than 5 minutes => 401; a repeated event `id` => 200 with
`"duplicate": true` and no second effect.

### Live tracking (SSE)

`GET /api/orders/{id}/track` with `Authorization: Bearer ...` (or `?token=<jwt>` for browser `EventSource`).
Events (`event:` name, JSON in `data:`):

- `snapshot`: first message: status, rider position, `eta_seconds`, pickup and delivery points
- `status`: status changed (`order_id`, `status`, `rider`, `eta_seconds`)
- `rider_assigned`: a rider accepted the order
- `location`: rider moved: `rider: {id, lat, lng}`, `eta_seconds`, `eta_at`
- `eta`: periodic ETA refresh every 10 s while nothing else happens (also a keep-alive)

The stream ends after DELIVERED or CANCELLED.

```js
const es = new EventSource(`/api/orders/${id}/track?token=${jwt}`);
es.addEventListener("location", e => console.log(JSON.parse(e.data)));
```

### AI support

`POST /api/support/ask {"question": "where is my order?"}` (add `"order_id"` to pick one; otherwise the caller's
latest order is used). The answer is built from tool calls (`get_order`, `get_rider_location`, `classify_delay`, ...)
that read real data, returned in `grounded_in`. An unknown order id gets "I couldn't find that order", never an
invented status. Delay reasons (kitchen slow, no rider, rider offline, ...) are also exposed to ops at `/api/ops/delays`.

## Deploy

`render.yaml` is a Render blueprint (web service from the `Dockerfile` + Postgres + Redis). Set
`ENABLE_EVAL_HOOKS=true` and `WEBHOOK_SECRET=whsec_aiopen_r2_test` on the deployment for the automated tests.
Any host that can run the Docker image with `DATABASE_URL` and `REDIS_URL` works.
