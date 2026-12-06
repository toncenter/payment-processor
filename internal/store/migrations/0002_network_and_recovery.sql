-- The network the database belongs to. Deposit addresses are the same in
-- mainnet and testnet, so a database started on the other network would
-- record its transfers as payments. Set at the first start, checked at
-- every later one.
alter table progress add column network text check (network in ('mainnet', 'testnet'));

-- The last block a poll confirmed with every address in the subscription,
-- and the bound frozen from it when addresses went missing: a new
-- subscription must start at or before that bound.
alter table progress
    add column coverage_mc_seqno integer,
    add column missing_from_mc_seqno integer;

-- The highest LT seen before a broken chain is read again in order. The
-- wallet stays reported as broken until verification reaches it.
alter table wallets add column replay_until_lt bigint;
