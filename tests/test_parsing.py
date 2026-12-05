"""Offline tests for the API parsing rules (no network, no Snowflake)."""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from include.extract.bluesky_api import parse_new_bluesky_account

GENESIS = {"did": "did:plc:abc", "cid": "c1", "createdAt": "2026-12-02T12:00:00.014Z", "nullified": False,
           "operation": {"type": "plc_operation", "prev": None, "alsoKnownAs": ["at://alice.bsky.social"],
                         "services": {"atproto_pds": {"endpoint": "https://blusher.us-east.host.bsky.network"}}}}

def test_keeps_bluesky_genesis():
    row = parse_new_bluesky_account(GENESIS)
    assert row["DID"] == "did:plc:abc" and row["HANDLE"] == "alice.bsky.social"

def test_skips_updates_and_other_servers():
    update = {**GENESIS, "operation": {**GENESIS["operation"], "prev": "bafy..."}}
    other = {**GENESIS, "operation": {**GENESIS["operation"],
             "services": {"atproto_pds": {"endpoint": "https://pds.example.com"}}}}
    assert parse_new_bluesky_account(update) is None
    assert parse_new_bluesky_account(other) is None
