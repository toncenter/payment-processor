-- Accounting, subscription progress and wallet number allocation.
-- Addresses are stored as 33 bytes: a signed workchain byte and the 32-byte
-- account ID. LTs fit into bigint; amounts are integers in minimal
-- units.

create table wallets (
    address           bytea primary key check (octet_length(address) = 33),
    role              text not null check (role in ('deposit', 'hot')),
    -- wallet V3R2 subwallet_id of a deposit, uint32.
    subwallet_id      bigint check (subwallet_id between 0 and 4294967295),
    -- Empty for the hot wallet and for addresses restored by
    -- recover-addresses.
    user_id           text check (user_id <> ''),
    asset             text not null,
    created_at        timestamptz not null default now(),
    -- Subscription the address was added to.
    subscribed_to     uuid,

    -- Verified position of the transaction chain.
    verified_lt       bigint,
    verified_hash     bytea check (octet_length(verified_hash) = 32),
    verified_mc_seqno integer,
    -- The verified transaction deleted the account. An empty chain of a new
    -- address counts as "after deletion".
    verified_deleted  boolean not null default true,
    -- The chain starts with the first received transaction, whatever its
    -- prev_trans reference: addresses restored by recover-addresses.
    chain_from_first  boolean not null default false,

    -- LT of the last applied transaction and of the last transaction that
    -- deleted the account.
    last_lt           bigint not null default 0,
    deleted_lt        bigint not null default 0,

    -- One message in flight per wallet.
    send_until        timestamptz,
    send_attempts     integer not null default 0 check (send_attempts >= 0),

    check ((verified_lt is null) = (verified_hash is null)),
    check ((verified_lt is null) = (verified_mc_seqno is null)),
    check (role = 'hot' or subwallet_id is not null),
    check (role = 'deposit' or user_id is null)
);

-- A subwallet_id is never assigned twice.
create unique index wallets_deposit_subwallet_idx on wallets (subwallet_id) where role = 'deposit';
-- One hot wallet per deployment.
create unique index wallets_single_hot_idx on wallets (role) where role = 'hot';
-- The primary address of a user is the earliest one.
create index wallets_user_idx on wallets (user_id, asset, created_at) where user_id is not null;

create table payments (
    -- Feed position; grows in commit order because ledger.Apply runs under
    -- an advisory lock. Gaps are possible.
    seq             bigint generated always as identity primary key,
    tx_hash         bytea not null unique check (octet_length(tx_hash) = 32),
    user_id         text check (user_id <> ''),
    asset           text not null,
    deposit_address bytea not null references wallets (address),
    amount          numeric(78, 0) not null check (amount > 0),
    -- Null when the sender is not a std address.
    source          bytea check (octet_length(source) = 33),
    tx_time         timestamptz not null,
    lt              bigint not null
);

create index payments_deposit_lt_idx on payments (deposit_address, lt);
create index payments_user_seq_idx on payments (user_id, seq);

-- Feed entries are never changed or deleted.
create function payments_immutable() returns trigger language plpgsql as $$
begin
    raise exception 'payments rows are immutable';
end;
$$;

create trigger payments_immutable
    before update or delete on payments
    for each row execute function payments_immutable();

create trigger payments_no_truncate
    before truncate on payments
    for each statement execute function payments_immutable();

-- Position of the working subscription: a single row.
create table progress (
    singleton        boolean primary key default true check (singleton),
    subscription_id  uuid not null,
    -- Masterchain block up to which the data of this subscription is in the DB.
    mc_seqno         integer not null,
    -- First block of the earliest batch with a skipped event.
    skipped_mc_seqno integer,
    last_batch_at    timestamptz
);

-- Highest number reserved for a deposit, including numbers with no wallet row.
-- Updated in the same transaction as issuance/recovery under the issue lock.
create table wallet_allocator (
    singleton boolean primary key default true check (singleton),
    last_subwallet_id bigint not null check (last_subwallet_id between 0 and 4294967295)
);
insert into wallet_allocator (last_subwallet_id) values (0);
