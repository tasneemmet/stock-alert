# Part A setup

1. `composer create-project laravel/laravel api`
2. `cd api`, then `php artisan install:api` and `composer require predis/predis`
3. Copy `app`, `config`, `database`, `routes` from this folder into `api`.
4. In `.env`:

```
DB_CONNECTION=pgsql
DB_URL=postgresql://USER:PASS@HOST/DB?sslmode=require
REDIS_CLIENT=predis
REDIS_URL=redis://default:PASS@HOST:PORT
REDIS_PREFIX=
MATCH_MODE=hash
ALERTS_OUTBOX=false
```

`REDIS_PREFIX` must stay empty, or the engine will not find the keys.

5. `php artisan migrate`, then `php artisan serve`

## Test (bash)

```
curl -i -X POST http://127.0.0.1:8000/api/alerts -H "Accept: application/json" -H "Content-Type: application/json" -d '{"user_id":1,"symbol":"AAPL","target_price":190,"direction":"above"}'
```

## T1

- Naive: stop Redis, send the request twice without `Idempotency-Key`. Expect 500 twice and two rows in `alerts`.
- Fix: set `ALERTS_OUTBOX=true`, restart the server, run `php artisan outbox:work`. Stop Redis, send once (201), start Redis: the alert appears.

## Other commands

- `php artisan alerts:warmup` (at startup, after Redis loses data, after changing `MATCH_MODE`)
- `php artisan alerts:seed AAPL 100000`
