# Payment processor

A self-hosted TON payment service built on **ton-webhooks**. It gives every user a
deposit address, records incoming TON, collects deposits into a hot wallet and
withdraws the surplus to a cold wallet. Your application reads payments from a
cursor-based REST feed and handles orders, balances and subscriptions itself.

```text
TON → ton-webhooks → signature check → PostgreSQL ledger → payment feed → your app
                                            ↓
                                  deposits → hot → cold
```

What it does and does not do:

- TON only. Jettons, refunds and arbitrary payouts are not implemented.
- One seed and one network per installation. Deposit wallets are V3R2, the hot
  wallet is V5R1; both come from the same TON mnemonic, which the service holds.
- It sends only two kinds of transfers: a deposit to the hot wallet and the hot
  wallet to the configured cold address.

How it keeps the accounting right:

- A webhook batch and the position it moves are committed in one database
  transaction, and a payment is unique by its transaction hash. A repeated
  delivery changes nothing.
- The transaction chain of every wallet is checked. A missed transaction is
  reported in the status until the wallet is read again; it does not go away by
  itself.
- Transfers are sent only while the subscription is healthy, one message per
  wallet at a time. A failed start-up check (another seed, or a subscription
  of another network or type) blocks sending and new addresses.

What stays with you: back up the seed and the database, never send manually from
the managed wallets, and replicate PostgreSQL only synchronously. See
[operations](docs/operations.md).

## Installation

The steps are the same for testnet and mainnet. Try testnet first: `.env.example`
is set up for it.

You need Docker with Compose v2, a TON mnemonic of your own, the address of a cold
wallet, a public HTTPS address for the webhook, and a TON Center API key of the
chosen network. The key is used for both APIs and must allow two `transactions`
subscriptions (the working one and its replacement during recovery). With N
deposit addresses, each subscription needs N + 1 address slots including the hot
wallet. The two subscriptions together need 2 × (N + 1) slots. Python 3.10+ is
needed only for `deploy.sh`, the backup script and the example consumer.

| | Testnet | Mainnet |
| --- | --- | --- |
| `PP_NETWORK` | `testnet` | `mainnet` |
| `PP_WEBHOOKS_API_URL` | `https://testnet.toncenter.com/api/webhooks/v1` | `https://toncenter.com/api/webhooks/v1` |
| `PP_INDEXER_API_URL` | `https://testnet.toncenter.com/api/v3` | `https://toncenter.com/api/v3` |
| `PP_COLD_WALLET_ADDRESS` | non-bounceable, `0Q…` | non-bounceable, `UQ…` |
| ton-webhooks API reference | [testnet.toncenter.com/api/webhooks/](https://testnet.toncenter.com/api/webhooks/) | [toncenter.com/api/webhooks/](https://toncenter.com/api/webhooks/) |

1. **Create a paused subscription.** `WH` is the ton-webhooks URL from the table,
   `KEY` your API key, and the URL in the body is your public webhook address.
   Dedicate this subscription to one installation, leave transaction filters empty,
   and let the processor manage its addresses. Generate the key once for this
   creation request and reuse it with the same body on every retry.

   ```sh
   CREATE_KEY=$(uuidgen)
   ```

   ```sh
   curl --fail-with-body -X POST "$WH/subscriptions" \
     -H "X-API-Key: $KEY" -H "Idempotency-Key: $CREATE_KEY" \
     -H 'Content-Type: application/json' \
     -d '{"url":"https://payments.example.com/webhook","event_type":"transactions","start_mc_seqno":"latest","addresses":[]}'
   ```

   Keep `subscription.id` and `secret` for the next two steps. Keep the signing
   secret out of logs. Generate a new key when creating a separate subscription.

2. **Fill `.env`.** Copy `.env.example` to `.env` with mode `0600`. Set the four
   settings of the table, `PP_SUBSCRIPTION_ID`, and `PP_RUN_UID`/`PP_RUN_GID` to
   `id -u`/`id -g` of the account that owns the secrets. Leave
   `PP_SENDING_ENABLED=false` for now.

3. **Create the secrets.** Make `secrets/production/` with mode `0700` and these
   files with mode `0600`:

   | File | Contents |
   | --- | --- |
   | `db_password` | A new database password, e.g. `openssl rand -hex 32` |
   | `database_url` | `postgres://pp:<that password>@db:5432/pp?sslmode=disable` |
   | `seed` | Your TON mnemonic, words separated by single spaces |
   | `service_api_key` | The TON Center API key |
   | `consumer_token` | A new bearer token of at least 32 characters, e.g. `openssl rand -hex 32` |
   | `subscription_secret` | The `whsec_…` secret from step 1 |

   The directory is mounted at `/run/secrets`; `PP_SECRETS_DIR` names another
   one. A secret can also be given inline in `.env`: use `PP_X` instead of
   `PP_X_FILE`, never both. The mnemonic in the test fixtures is public: never
   use it for an installation.

4. **Set up the reverse proxy.** Forward only `POST /webhook` of your public
   address to port 6603, with the body and the `webhook-id`, `webhook-timestamp`
   and `webhook-signature` headers unchanged, and allow bodies up to 64 MiB.
   Port 6604 is the private API: never publish it.

5. **Start the service** and wait until it has added its addresses to the
   subscription, that is until `addresses.not_in_subscription` is `0`:

   ```sh
   docker compose up -d --wait db
   docker compose up -d --build app
   docker compose logs --tail=100 app
   curl --fail http://127.0.0.1:6604/v1/status
   ```

6. **Resume the subscription** and wait for `is_synced=true` in the status.
   `SUBSCRIPTION_ID` is the ID from step 1:

   ```sh
   curl --fail-with-body -X POST "$WH/subscriptions/$SUBSCRIPTION_ID/resume" \
     -H "X-API-Key: $KEY"
   ```

7. **Check a payment.** Issue an address with the API below, send TON to it, and
   see the payment in the feed.

8. **Enable sending.** Set `PP_SENDING_ENABLED=true` and recreate only the app:
   `docker compose up -d --no-deps app`. Deposits are now collected into the hot
   wallet and its surplus goes to the cold address. The hot wallet needs no
   funding: its first withdrawal deploys it. Its address is in the `wallets` line
   of the log at start.

An installation never changes its network: the network is recorded in the
database at the first start. A mainnet installation after a testnet one is a
separate one, with its own directory, seed, database and subscription. On the
same host also give it its own `PP_COMPOSE_PROJECT`, `PP_CONSUMER_NETWORK` and
ports.

## API

Both methods are on the private listener and require
`Authorization: Bearer <consumer token>`.

```sh
curl --fail http://127.0.0.1:6604/v1/deposit-addresses \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"user_id":"customer-123","asset":"TON"}'
curl --fail 'http://127.0.0.1:6604/v1/payments?after=0&limit=100' \
  -H "Authorization: Bearer $TOKEN"
```

**`POST /v1/deposit-addresses`** returns `{"address":"…","asset":"TON"}`: the
address of the user, the same on every call. `user_id` is 1–256 bytes of UTF-8
without control characters. Show the non-bounceable address to the payer exactly
as returned. A bounceable transfer to an undeployed deposit can be returned if
it covers the bounce fee. A 503 answer carries `Retry-After`; a retry returns the
same address.

**`GET /v1/payments`** returns `{"payments":[…],"next":123}`: the payments with
`seq` greater than `after`, oldest first. Pass `next` as `after` of the following
request; an empty page is normal. `limit` is 1–1000, 100 by default. `user_id`
and `min_amount` narrow the answer; read the feed without them to see every
payment. A payment has:

| Field | Meaning |
| --- | --- |
| `seq` | Position in the feed. It grows, with gaps: it is not a count of payments |
| `tx_hash` | Hash of the transaction, 64 hex characters. Unique |
| `user_id` | The user the address was issued to; empty for an address restored after a database restore |
| `asset` | `TON` |
| `deposit_address` | The address that was paid, as issued |
| `amount` | nanoTON, an integer in a string |
| `source` | Raw address of the sender; may be empty |
| `time`, `lt` | Unix seconds and logical time of the transaction |

In your application, apply a payment, remember its `tx_hash` and save `next` in
one transaction. The cursor alone does not protect from a double credit after the
processor database was restored; `tx_hash` does. Keep your own record of which
address belongs to which user. [examples/consume.py](examples/consume.py) shows
such a reader with SQLite:
`PP_CONSUMER_TOKEN_FILE=secrets/production/consumer_token python3 examples/consume.py`.

`GET /readyz`, `/v1/status` and `/metrics` are on the same listener without a
token. `/readyz` says that the process and the database are up; `is_synced`,
`reasons` and `sending` in the status say whether payments arrive and transfers
go out. Prometheus metrics have the `payment_processor_` prefix; dashboards and
alerts are up to your monitoring.

## Configuration

`.env.example` lists the required settings and the Compose options. Every
setting of the service starts with `PP_`; a secret can be read from a file with
the `_FILE` suffix. Amounts are in nanoTON.

| Setting | Default | Meaning |
| --- | --- | --- |
| `PP_SWEEP_MIN_BALANCE_NANO` | `100000000` (0.1 TON) | A deposit is collected when its payments reach this |
| `PP_HOT_WALLET_MAX_BALANCE_NANO` | `50000000000` | The hot wallet withdraws to cold above this |
| `PP_HOT_WALLET_RESIDUAL_BALANCE_NANO` | `5000000000` | What a withdrawal leaves on the hot wallet |
| `PP_COLD_MIN_AMOUNT_NANO` | `10000000000` | The smallest withdrawal |
| `PP_HOT_WALLET_MIN_BALANCE_NANO` | `1000000000` | Below this the metrics report a low hot balance |
| `PP_SUBSCRIPTION_MAX_LAG_BLOCKS` | `300` | The subscription counts as lagging beyond this |
| `PP_SUBSCRIPTION_POLL_INTERVAL` | `10s` | How often the subscription is polled |
| `PP_HOT_CHECK_INTERVAL` | `1m` | How often the hot wallet balance is read |
| `PP_SEND_UNTIL_MARGIN` | `60s` | The wait after a message expires before the next one for that wallet |
| `PP_WEBHOOK_TIMESTAMP_TOLERANCE` | `5m` | The accepted age of a webhook |
| `PP_WEBHOOK_MAX_BODY_BYTES` | `67108864` | The largest webhook body |
| `PP_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |

The thresholds must satisfy: min < residual < max, and cold minimum ≤ max −
residual. The cold address must not be the hot wallet of the seed.

Compose publishes the webhook listener on `PP_WEBHOOK_BIND_ADDRESS:PP_WEBHOOK_PORT`
and the private one on `PP_PRIVATE_BIND_ADDRESS:PP_PRIVATE_PORT`, both on
`127.0.0.1` by default. To reach the private API from containers of another
Compose project, set `PP_CONSUMER_NETWORK` to their network and
`PP_CONSUMER_NETWORK_EXTERNAL=true`; the address there is
`http://ton-payment-processor:8081`.

## Updating

```sh
git pull --ff-only
./deploy.sh --check
./deploy.sh
```

`deploy.sh` needs a clean checkout. It builds the image of the current commit,
makes a local backup of the database, recreates only the app and waits until it
is synced. A failed build or backup leaves the running app untouched. It never
rolls back and never changes the sending flag. Backups stay on the host: copy
them elsewhere and prune them yourself. Backups, restore and the replacement of
a subscription are described in [operations](docs/operations.md).

## Development

Use the Go toolchain of `go.mod`, a C compiler for the race detector, Docker and
Compose. `make build`, `make lint` and `make test` run locally; `make
test-integration` starts a PostgreSQL from `compose.dev.yaml` and runs every Go
test with the race detector. The tests create and drop their own databases.
Instead of Compose, `PP_TEST_DATABASE_URL` can name a PostgreSQL role with
`CREATE DATABASE`; `PP_TEST_REQUIRE_DB=1` forbids skipping. The checks of the
scripts run with `python3 -m unittest discover -s scripts -p 'test_*.py'`.

The address vectors use a public test mnemonic. The webhook fixtures are public
blockchain transactions; the synthetic ones say what was edited. The ton-webhooks
contract the tests check against is `internal/testsub/ton-webhooks-openapi.yaml`.

Licensed under [MIT](LICENSE). Third-party dependencies keep their own licenses.
