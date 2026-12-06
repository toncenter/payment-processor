#!/usr/bin/env python3
"""Builds webhook fixtures from real mainnet transactions.

Each case lists transaction hashes. Transactions are read from the v3 API of
the indexer (GET /api/v3/transactions?hash=...) and wrapped, unchanged, in the
events.batch envelope of ton-webhooks. As in ton-webhooks deliveries
(delivery-format.md 3.1), ton-marker is not called: message_content.decoded and
decoded_opcode become null. Nothing else in a real transaction is edited.

Synthetic cases cover situations not found in the sampled mainnet history.
They start from real transactions and apply the edits listed in the case;
the fixture says "synthetic": true and names every edit. Replace them with
real transactions from test wallets when those exist.

Expectations are written by hand from the transactions, not produced by the
service code.

Usage (from this directory):
    python3 -I build.py            # fetches missing transactions with curl
Fetched transactions are cached in .cache/ (not committed).
"""
import base64
import copy
import json
import os
import subprocess
import sys
import urllib.parse

API = "https://toncenter.com/api/v3/transactions?hash="
CACHE = ".cache"
SUBSCRIPTION = "0192f0c4-7d3e-7c4b-9a51-6f2d8e1b4a10"

# V3R2 wallet service: V3R2 deposits swept with mode 160 to this hot.
HOT_A = "0:86FE15F5BBE0A296CFEFCA2B276FF687F8DD112EDD8FDEAFB19DA4A34777CB8F"
COLD_A = "0:1B1C8EB99852A97C44E591950BCFA9F126D3B595092FCBBA2AEDDE687BC10D34"
DEP_A = "0:8603F249AADC2BC7887E844BF38E7762C618B0B1747EFA672A78B803BCACE937"
# Another service: deposits deploy themselves, then sweep to this hot.
HOT_B = "0:E13BC9DB04D3F9947F2F414D0D0414402734AB67835834E2D49D0D2C9CC95803"
DEP_B = "0:007E2AF8F8F2FF40469A8A8C22725B200D4EFF7F0E9AC024DE42F7C182EE8C98"
DEP_B2 = "0:211B704B236C08026C2A37B270A86FE80147F77B0A592EB2C7EA2CF30E59A16C"
DEP_B3 = "0:CD8B215E23AF43159CBE835E02800BD1CAFDCED9632961AA7F34EBA583D85F56"
# Any cold for cases where withdrawals do not occur.
COLD_X = "0:83DFD552E63729B472FCBCC8C45EBCC6691702558B68EC7527E1BA403A0F31A8"

A_PAY1 = "yoEp409QOfb7DYOfMrjs1iiqM/URrngvw061OxQlY+g="
A_SWEEP1 = "gLGVHW9YSbNsN71WGSddatVD9U1cI5kyjC/Y5/yKefU="
A_PAY2 = "wbyi+jn1jy6PIv5nTsP0hr4g1eGz2iFdntBVvkScxn4="
A_PAY3 = "WMamxXznlSR340+7lqZL7wCNLTTlaQxZMhR1924ypBI="
A_PAY4 = "cjeC3e26vfmNfC7l9vPZYEfc3B03ve7dIMnVfOy1/xo="
A_SWEEP2 = "X0JAYEODf+5UMrX25deRkBTTiV7K7Bl9+2vrWeyJ2m0="


def deposit(address, user="user-1", subwallet=1, **kw):
    return dict(address=address, role="deposit", user_id=user, subwallet_id=subwallet, **kw)


def hot(address, **kw):
    return dict(address=address, role="hot", **kw)


CASES = [
    dict(
        name="deposit_lifecycle",
        description="TON to an undeployed deposit, sweep with destruction, "
        "re-creation in a later block by new payments including a 7646 nanoTON one, second sweep.",
        hot=HOT_A, cold=COLD_X,
        wallets=[deposit(DEP_A), hot(HOT_A)],
        txs=[A_PAY1, A_SWEEP1, A_PAY2, A_PAY3, A_PAY4, A_SWEEP2],
        expect=dict(
            kinds=["payment", "sweep", "payment", "payment", "payment", "sweep"],
            payments={A_PAY1: "1499000000000", A_PAY2: "1200000000000", A_PAY3: "300000000000", A_PAY4: "7646"},
            wallets={DEP_A: dict(last_lt="112237584000001", deleted_lt="112237584000001",
                                 verified_lt="112237584000001", broken=False)},
        ),
    ),
    dict(
        name="deposit_bounce_and_own_transfers",
        description="payments to an undeployed deposit, the deposit sends to itself "
        "(not to hot) and receives from itself (a managed wallet), sweep of the active deposit, "
        "then a bounceable transfer to the deleted deposit bounces.",
        hot=HOT_B, cold=COLD_X,
        wallets=[deposit(DEP_B), hot(HOT_B)],
        txs=["/cZ68Wr/olctZWJMNs0TUDJEKA6ej9mn9+aykSZJrAY=", "eOnkN3T+CYm7pH+ovwg1KCmAXEDa0+WshyL0yzKhFzU=",
             "vZF7n/bbevrHIlkzh/nDN99rjipJdL5UC70Qb5+Wo9c=", "VaTQlmab6gR4Z5gAkvzjA3MnXNvpdnmreFvlydNo+to=",
             "c1crVQg5OmM5D0F6x7oQUDSXMt4isp765VVpBkwU3os=", "T9cPlpp3eeLyEOT9ZRm2ZPIxGbpuov6FK80/fuirU8o="],
        expect=dict(
            kinds=["payment", "payment", "anomaly", "anomaly", "sweep", "rejected"],
            payments={"/cZ68Wr/olctZWJMNs0TUDJEKA6ej9mn9+aykSZJrAY=": "10200000000",
                      "eOnkN3T+CYm7pH+ovwg1KCmAXEDa0+WshyL0yzKhFzU=": "59469"},
            wallets={DEP_B: dict(last_lt="107116436000059", deleted_lt="107116436000059",
                                 verified_lt="107116436000059", broken=False)},
        ),
    ),
    dict(
        name="deposit_transfer_not_to_hot",
        description="a deposit sends its whole balance by an external message to an address "
        "that is not hot. The chain starts with this transaction (imported address).",
        hot=HOT_B, cold=COLD_X,
        wallets=[deposit(DEP_B2, chain_from_first=True), hot(HOT_B)],
        txs=["qd+D1WFYR7KpvUuCVQaSVWXXhjCT16zDsxrOlo3B/4Q="],
        expect=dict(
            kinds=["anomaly"], payments={},
            wallets={DEP_B2: dict(last_lt="47304216000001", deleted_lt="47304216000001",
                                  verified_lt="47304216000001", broken=False)},
        ),
    ),
    dict(
        name="deposit_failed_sweep_and_nofunds_bounce",
        description="an external message without outgoing messages is a failed sweep attempt; "
        "a bounceable 1000 nanoTON transfer to a deleted deposit cannot pay for the bounce "
        "(bounce phase nofunds), the value stays on the account and is a payment.",
        hot=HOT_B, cold=COLD_X,
        wallets=[deposit(DEP_B3, chain_from_first=True), hot(HOT_B)],
        txs=["lykXi1KzOVb/J3QvcDlKs68HxcMi9hpCHIOFOksKkI8=", "sK0yjlcPM9214281mbvCWHKuwsWDONqITrcPzbb6H3g="],
        expect=dict(
            kinds=["payment", "sweep"],
            payments={"lykXi1KzOVb/J3QvcDlKs68HxcMi9hpCHIOFOksKkI8=": "1000"},
            # The two transactions are not adjacent in the account history.
            wallets={DEP_B3: dict(last_lt="96950238000001", deleted_lt="0",
                                  verified_lt="90638598000021", broken=True)},
        ),
    ),
    dict(
        name="hot_withdrawal",
        description="five consecutive hot transactions: a transfer to an address that is "
        "not cold, three incoming sweeps, a withdrawal to cold.",
        hot=HOT_A, cold=COLD_A,
        wallets=[hot(HOT_A, chain_from_first=True)],
        txs=["VFOyeUtpDFbCylzAtwzlkSAjxy1NysaO1nQ1gHF1Mkk=", "HnrxYCN5tJWtPn1/hHUWb62xSBu9iR4WlR4e92RTcoY=",
             "FOjYGhCpfV6ypoD2K0kQdoi1xb+IN9rsNYdpPU7j+eU=", "CLidB3gyL0jcPw/7tzo1YlCFgAGnd9AyiHmcU03+90E=",
             "4Zz8NrCQVPl/Jl7riMoJBsvgfNCK2ylTCL4JBOFGX8g="],
        expect=dict(
            kinds=["anomaly", "ignored", "ignored", "ignored", "withdrawal"], payments={},
            wallets={HOT_A: dict(last_lt="115132839000001", deleted_lt="0",
                                 verified_lt="115132839000001", broken=False)},
        ),
    ),
    dict(
        name="synthetic_recreate_same_block",
        synthetic=True,
        description="the deposit is re-created in the same block as its deletion, so the next "
        "transaction refers to the deleting one.",
        edits=[f"{A_PAY2}: prev_trans_lt/prev_trans_hash set to {A_SWEEP1}, lt set to its lt + 1, "
               "mc_block_seqno and block_ref set to its block, orig_status set to nonexist"],
        hot=HOT_A, cold=COLD_X,
        wallets=[deposit(DEP_A), hot(HOT_A)],
        txs=[A_PAY1, A_SWEEP1, A_PAY2],
        transform="same_block",
        expect=dict(
            kinds=["payment", "sweep", "payment"],
            payments={A_PAY1: "1499000000000", A_PAY2: "1200000000000"},
            wallets={DEP_A: dict(last_lt="112233238000013", deleted_lt="112233238000012",
                                 verified_lt="112233238000013", broken=False)},
        ),
    ),
    dict(
        name="synthetic_deploy_by_stranger",
        synthetic=True,
        description="a stranger deploys the deposit with an internal message carrying its "
        "StateInit together with a payment; the usual sweep then destroys the active deposit.",
        edits=[f"{A_PAY1}: in_msg.init_state set to the init_state of {A_SWEEP1}, end_status set to active",
               f"{A_SWEEP1}: orig_status set to active"],
        hot=HOT_A, cold=COLD_X,
        wallets=[deposit(DEP_A), hot(HOT_A)],
        txs=[A_PAY1, A_SWEEP1],
        transform="deploy_by_stranger",
        expect=dict(
            kinds=["payment", "sweep"],
            payments={A_PAY1: "1499000000000"},
            wallets={DEP_A: dict(last_lt="112233238000012", deleted_lt="112233238000012",
                                 verified_lt="112233238000012", broken=False)},
        ),
    ),
    dict(
        name="synthetic_replayed_sweep",
        synthetic=True,
        description="after the deposit is swept and paid again, the first sweep message "
        "is delivered once more within valid_until and sweeps the new payments.",
        edits=[f"{A_SWEEP2}: in_msg replaced by the in_msg of {A_SWEEP1}"],
        hot=HOT_A, cold=COLD_X,
        wallets=[deposit(DEP_A), hot(HOT_A)],
        txs=[A_PAY1, A_SWEEP1, A_PAY2, A_PAY3, A_PAY4, A_SWEEP2],
        transform="replayed_sweep",
        expect=dict(
            kinds=["payment", "sweep", "payment", "payment", "payment", "sweep"],
            payments={A_PAY1: "1499000000000", A_PAY2: "1200000000000", A_PAY3: "300000000000", A_PAY4: "7646"},
            wallets={DEP_A: dict(last_lt="112237584000001", deleted_lt="112237584000001",
                                 verified_lt="112237584000001", broken=False)},
        ),
    ),
]


def fetch(h):
    os.makedirs(CACHE, exist_ok=True)
    path = os.path.join(CACHE, base64.urlsafe_b64encode(base64.b64decode(h)).decode().rstrip("=") + ".json")
    if not os.path.exists(path):
        out = subprocess.run(["curl", "-sf", "--max-time", "40", API + urllib.parse.quote(h, safe="")],
                             check=True, capture_output=True).stdout
        txs = json.loads(out)["transactions"]
        if len(txs) != 1:
            sys.exit(f"{h}: {len(txs)} transactions")
        with open(path, "w") as f:
            json.dump(txs[0], f)
    with open(path) as f:
        t = json.load(f)
    if t["hash"] != h:
        sys.exit(f"{h}: got {t['hash']}")
    return t


def strip_decoded(t):
    for m in [t.get("in_msg")] + list(t.get("out_msgs") or []):
        if not m:
            continue
        m["decoded_opcode"] = None
        for k in ("message_content", "init_state"):
            if m.get(k):
                m[k]["decoded"] = None
    return t


def transform(kind, txs):
    by = {t["hash"]: t for t in txs}
    if kind == "same_block":
        sweep, pay = by[A_SWEEP1], by[A_PAY2]
        pay["prev_trans_lt"], pay["prev_trans_hash"] = sweep["lt"], sweep["hash"]
        pay["lt"] = str(int(sweep["lt"]) + 1)
        pay["mc_block_seqno"], pay["block_ref"] = sweep["mc_block_seqno"], copy.deepcopy(sweep["block_ref"])
        pay["orig_status"] = "nonexist"
    elif kind == "deploy_by_stranger":
        by[A_PAY1]["in_msg"]["init_state"] = copy.deepcopy(by[A_SWEEP1]["in_msg"]["init_state"])
        by[A_PAY1]["end_status"] = "active"
        by[A_SWEEP1]["orig_status"] = "active"
    elif kind == "replayed_sweep":
        replay = copy.deepcopy(by[A_SWEEP1]["in_msg"])
        by[A_SWEEP2]["in_msg"] = replay
    return txs


def envelope(case, txs):
    events = []
    for t in txs:
        events.append(dict(id=f"tx:mainnet:{t['hash']}", type="transaction", mc_seqno=t["mc_block_seqno"],
                           matched_addresses=[t["account"]], transaction=t))
    mcs = [t["mc_block_seqno"] for t in txs]
    return dict(type="events.batch", timestamp="2026-11-10T12:00:00Z", data=dict(
        subscription_id=SUBSCRIPTION, network="mainnet", stream="transactions", config_version=1,
        from_cursor=f"fixture-{case['name']}-from", cursor=f"fixture-{case['name']}-to",
        range=dict(from_mc_seqno=min(mcs), to_mc_seqno=max(mcs), partial=False),
        head_mc_seqno=max(mcs), events=events))


def main():
    for case in CASES:
        txs = [strip_decoded(copy.deepcopy(fetch(h))) for h in case["txs"]]
        if case.get("transform"):
            txs = transform(case["transform"], txs)
        out = {k: v for k, v in case.items() if k not in ("txs", "transform")}
        out.setdefault("synthetic", False)
        out["source"] = "mainnet, toncenter v3 GET /api/v3/transactions?hash=, fetched 2026-11-10"
        out["batch"] = envelope(case, txs)
        with open(case["name"] + ".json", "w") as f:
            json.dump(out, f, indent=1, sort_keys=False)
            f.write("\n")
        print(case["name"], len(txs))


if __name__ == "__main__":
    main()
