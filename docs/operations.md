# Operations

Run commands from the checkout containing `.env`. Do not change an existing seed,
network, cold destination, Compose project or database volume as part of an update.
Never clear send reservations, payment history to force retries. The network is
recorded in the database at the first start; a start on the other network is refused,
because deposit addresses are the same in both. On upgrade, a database whose
network is still unset takes its network only after the stored wallets and the
subscription pass the startup checks.

## Status and sending

```sh
docker compose ps
docker compose logs --tail=100 app
curl --fail http://127.0.0.1:6604/v1/status
# Also works while app is stopped:
docker compose run --rm --no-deps app status
```

Use the private address/port from `.env` if different. Until the subscriptions API
answers, startup waits and listeners remain closed. While `reasons` is nonempty,
`is_synced=false`; `sending.blocked` reports startup validation failures, which also
block new addresses, and `sending.deferred` explains temporary holds. A stale status
timestamp is not healthy just because `/metrics` still answers. Issuing a new address
may fail when the subscription is unavailable, its address quota is exhausted,
`recover-addresses` is required or a startup check failed (`addresses.issuance_blocked`);
an already issued address is still returned to its user.

To stop new sends, set `PP_SENDING_ENABLED=false` and run
`docker compose up -d --no-deps app`. This does not cancel already submitted messages.
To stop all processing use `docker compose stop app`; the database can stay running.
The worker automatically resumes after a temporary delivery lag clears. Never manually
send from the hot or deposit wallets while the service manages them.

## Backups and restore

```sh
python3 scripts/backup.py
```

This writes a custom-format `backups/pp-*.dump` and a SHA-256 sidecar, both private.
The archive is published only after `pg_dump` and `pg_restore --list` succeed. This
validates readability, not a full restore: periodically restore into a separate database
and verify its data. Schedule regular backups, copy completed archives off-host, and
manage retention with your storage tools. There is no bundled cloud uploader or pruning.
Back up the seed, `.env`, subscription secrets and consumer state separately; the
PostgreSQL archive does not contain the seed.

For high availability, replicate PostgreSQL only synchronously: `synchronous_commit`
of at least `on` with the standby in `synchronous_standby_names`. A batch is
acknowledged to ton-webhooks right after its commit and is never delivered again, so a
standby that misses the last commits loses those payments, and the feed can reuse
`seq` values a consumer has already read. Startup cannot detect a loss of the last
minute. If an asynchronous standby, a point-in-time recovery or anything else loses
committed transactions, treat the database as restored from a backup.

After restoring the processor database:

1. Keep app stopped and sending disabled. Verify the backup checksum; restore the
   archive into the intended database using `pg_restore --no-owner --no-acl`. Do not
   overwrite a live database. Preserve the old subscription: it contains addresses
   issued after the backup. Pause it if necessary, but do not delete it.
2. With `.env` still pointing to that old subscription, run
   `docker compose run --rm --no-deps app recover-addresses`. It recovers missing
   addresses with empty `user_id`. A seed mismatch or a search beyond 100,000 subwallet
   numbers needs investigation; the command does not partially apply a failed recovery.
3. Follow **Replace a subscription** below, even if startup does not detect the restore.
   Detection has a one-minute tolerance and cannot detect every lost address.
4. Verify subscription coverage, synchronization, consumer deduplication and cursor
   before enabling sending again. The consumer must resolve empty `user_id` using its
   own durable address mapping; unresolved payments require review.

On subscription replacement the feed sequence jumps forward by 1,000,000 to pass
previous consumer cursors. This is a bounded margin, not a guarantee for arbitrary
backup age or volume. If the consumer cursor still exceeds the replayed feed, replay
from an earlier cursor with transaction-hash deduplication instead of silently waiting.

## Replace a subscription

Use this for broken transaction chains, skipped events, an expired/lost subscription,
a database restore, or the reason `addresses_missing_in_subscription`: the subscription
holds fewer addresses than the service added, as after a restore of the ton-webhooks
database, and payments to the missing ones are not delivered. `WH` and `KEY` below are
explicitly set shell variables for the webhooks API URL and API key; `.env` is not a
shell script.

For missing addresses, both the CLI and the running service save the last block
where a poll confirmed full address coverage. If there was no such poll, recovery
starts at or before the old subscription's start block. This bound survives a
restart and remains in force even if the address count returns to normal.

For a broken chain the new subscription replays from the wallet's verified
position. The wallet stays in `broken_chains` until verification reaches the
latest transaction previously seen for that wallet.

1. Read `recovery_mc_seqno` from `status`. If `broken_chains.without_position > 0`, find
   the masterchain block at or before `broken_chains.earliest_created_at` through the
   v3 API; use the earlier of that block and `recovery_mc_seqno`.
2. Create a paused `transactions` subscription with the same callback and that numeric
   `start_mc_seqno` (the creation request is shown in the README). Use a new
   idempotency key, keep the filters empty, and save the subscription ID and secret.
   If the API returns `409 start_too_old`, inspect `details.earliest_mc_seqno`. Do not
   move the start forward across an unaccounted interval. Recover missing history from
   an authoritative source first; historical backfill tooling is not included.
3. Update `PP_SUBSCRIPTION_ID` and the signing secret, then start/recreate app with
   `docker compose up -d --no-deps app`. Existing addresses will be added automatically.
4. Wait for `addresses.not_in_subscription=0` before resuming. Adding addresses to an
   already progressing subscription does not replay the history before its cursor, so
   the processor accepts a replacement only while it is paused at its initial
   cursor with no delivery prepared or pending.

   ```sh
   curl --fail-with-body -X POST "$WH/subscriptions/$SUBSCRIPTION_ID/resume" \
     -H "X-API-Key: $KEY"
   ```

5. Wait for `is_synced=true` and verify payments. Delete the old subscription only after
   any needed `recover-addresses` has completed. Deliveries signed with the old secret
   receive 401 after the switch; this is expected.

A new subscription starting later than the recovery position is rejected. A temporarily
paused subscription can normally be resumed in place after fixing its `status_reason`:
endpoint failures, a gone callback, payload limits or unavailable source data. If it is
expired, replace it using the procedure above. Retry delivery cannot repair an event
already acknowledged as skipped; correct the cause, then replay with a new subscription.
