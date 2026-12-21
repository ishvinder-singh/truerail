# Manual checks

Each check breaks something and says what you should see. They need `make up` and one terminal.

```sh
KEY=tr_00000000000000000000000000000002_demo-books
ADMIN=tr_00000000000000000000000000000001_demo-admin
pay() {
  curl -s localhost:8080/v1/payments -H "Authorization: Bearer $KEY" \
    -H "Idempotency-Key: ${2:-$(uuidgen)}" -H 'Content-Type: application/json' \
    -d "{\"amount\": 10000, \"currency\": \"EUR\", \"payment_token\": \"$1\"}"; echo
}
db() { docker compose exec -T postgres psql -U truerail -d "${2:-truerail}" -c "$1"; }
```

After each payment, run the queries in [queries.sql](queries.sql) in your database client.

## 1. A normal payment

`pay tok_ok` answers `captured`, provider `alpha`, fee 300. Query 4 shows three entries:

| Account | Side | Amount |
|---|---|---|
| provider_receivable | debit | 10000 |
| merchant_payable | credit | 9700 |
| fee_revenue | credit | 300 |

## 2. The same request twice

Run `pay tok_ok order-7` twice. Both answers have the same `id`. Then run `pay tok_any_authorize_declined_final order-7`. It answers 422 `idempotency_key_reused`, because the key belongs to another request.

## 3. The provider charges the card, but its answer is lost

`pay tok_alpha_authorize_timeout_done` takes 8 seconds and answers `processing`. A few seconds later, query 1 shows `captured` at `alpha`. Query 3 shows that the authorization needed two attempts: the request and a lookup. The provider has one charge:

```sh
db "SELECT provider, captured_amount, voided FROM charges ORDER BY created_at DESC LIMIT 1" pspsim
```

## 4. The request is lost

`pay tok_alpha_authorize_timeout_lost` also answers `processing`. Then query 3 shows `alpha` as `failed` with "reference cancelled", and `bravo` with a successful authorization and capture. Truerail blocked the reference at `alpha` before it asked `bravo`.

## 5. The API dies during a payment

```sh
pay tok_alpha_authorize_timeout_done order-8 & sleep 2; docker compose kill api; docker compose start api
sleep 3; pay tok_alpha_authorize_timeout_done order-8
```

The repeated request answers 409 `request_in_progress`, because the first one may still be running. After 30 seconds the same command answers `captured`. Query 1 shows one payment.

## 6. The worker is down

Run `docker compose stop worker`, then `pay tok_alpha_authorize_error_done`. The payment stays `processing`. After `docker compose start worker` it becomes `captured`.

## 7. Kafka is down

Run `docker compose stop kafka`, then `pay tok_ok`. The payment is `captured`. Query 8 shows one unsent event. After `docker compose start kafka` it returns to 0 within about 10 seconds.

## 8. Redis is down

Run `docker compose stop redis`, then `pay tok_ok`. The payment is `captured`. Rate limits and provider health are off until `docker compose start redis`.

## 9. Someone edits the ledger

```sh
db "UPDATE ledger_entries SET amount = 1"
```

PostgreSQL answers "ledger_entries is append-only", even to the owner of the database.

## 10. The provider pays too little

Run `pay tok_any_settlement_short`, then close the provider's batch and import its file:

```sh
curl -s -D headers.txt -o alpha.csv -X POST localhost:9090/sim/settlements/alpha
ID=$(awk 'tolower($1) == "settlement-id:" {print $2}' headers.txt | tr -d '\r')
curl -s -H "Authorization: Bearer $ADMIN" -H 'Content-Type: text/csv' --data-binary @alpha.csv \
  "localhost:8080/v1/admin/settlements?provider=alpha&settlement_id=$ID"; echo
sleep 5
curl -s -H "Authorization: Bearer $ADMIN" 'localhost:8080/v1/admin/exceptions?status=open'; echo
```

The worker looks for new rows every few seconds. If the list is empty, repeat the last request. One exception of kind `amount_mismatch` has the amount 5000. Query 6 shows 5000 in `suspense`, and `bank` holds what the provider paid. Resolve the exception with the ID from the last answer:

```sh
curl -s -H "Authorization: Bearer $ADMIN" -H 'Content-Type: application/json' \
  -d '{"action": "write_off", "note": "agreed with alpha"}' localhost:8080/v1/admin/exceptions/ID/resolve; echo
```

Query 6 now shows `suspense` at 0 and 5000 more in `provider_fee_expense`.

## 11. Find a payment in the logs and traces

Run `docker compose logs api | grep '"path":"/v1/payments"' | tail -1` and copy the `trace_id`. Paste it into the search field at [localhost:16686](http://localhost:16686). The trace contains the SQL statements, both provider calls and the Kafka consumers.

## At the end

`docker compose exec worker /usr/local/bin/truerailctl check-ledger` prints "the ledger balances". `make reset` deletes all data.
