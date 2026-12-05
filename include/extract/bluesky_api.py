"""Thin clients for the public Bluesky / AT Protocol APIs used by the pipeline.

Every function returns plain Python objects; nothing here touches Snowflake.
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import requests

from . import config

_session = requests.Session()
_session.headers.update({"User-Agent": config.USER_AGENT})
# one connection pool slot per worker thread, so parallel requests reuse connections
_adapter = requests.adapters.HTTPAdapter(pool_connections=50, pool_maxsize=config.MAX_WORKERS * 2)
_session.mount("https://", _adapter)


def _get(url: str, params=None, retries: int = 4) -> requests.Response:
    """GET with retries on rate limits (429) and server errors (5xx)."""
    for attempt in range(retries):
        try:
            resp = _session.get(url, params=params, timeout=config.HTTP_TIMEOUT)
        except requests.RequestException:
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            wait = int(resp.headers.get("Retry-After", 2 ** (attempt + 1)))
            time.sleep(min(wait, 60))
            continue
        return resp
    return resp


# ---------------------------------------------------------------------------------------
# 1. New accounts: the PLC directory export
# ---------------------------------------------------------------------------------------
def plc_export_page(after_iso: str, count: int = config.PLC_PAGE_SIZE) -> list[dict]:
    """One page of PLC operations created after `after_iso` (JSON lines, oldest first)."""
    resp = _get(config.PLC_EXPORT_URL, params={"count": count, "after": after_iso})
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def parse_new_bluesky_account(op: dict) -> dict | None:
    """Return the account row if `op` is a genesis operation for a Bluesky-hosted account.

    A genesis operation has `prev = null` (it creates the DID). We keep only DIDs whose
    data server (PDS) is run by Bluesky (`*.host.bsky.network`), i.e. normal sign-ups.
    """
    operation = op.get("operation") or {}
    if op.get("nullified") or operation.get("prev") is not None:
        return None
    if operation.get("type") not in ("plc_operation", "create"):
        return None
    pds = ((operation.get("services") or {}).get("atproto_pds") or {}).get("endpoint", "")
    if not pds.endswith(config.BSKY_PDS_SUFFIX):
        return None
    aka = operation.get("alsoKnownAs") or []
    handle = aka[0].replace("at://", "") if aka else None
    return {
        "DID": op["did"],
        "HANDLE": handle,
        "PDS_ENDPOINT": pds,
        "CREATED_AT": op["createdAt"],
        "PLC_CID": op.get("cid"),
        "RAW_JSON": json.dumps(op),
    }


# ---------------------------------------------------------------------------------------
# 2. Account status: ask the account's own server (PDS)
# ---------------------------------------------------------------------------------------
def repo_status(did: str, pds_endpoint: str) -> dict:
    """active / takendown / suspended / deactivated / deleted (RepoNotFound) / error."""
    checked_at = datetime.now(timezone.utc).isoformat()
    try:
        resp = _get(f"{pds_endpoint}/xrpc/com.atproto.sync.getRepoStatus", params={"did": did})
        body = resp.json() if resp.content else {}
    except Exception as exc:  # network error: record it, try again next run
        return {"DID": did, "PDS_ENDPOINT": pds_endpoint, "CHECKED_AT": checked_at,
                "HTTP_STATUS": None, "IS_ACTIVE": None, "STATUS": "error",
                "ERROR": str(exc)[:500], "RAW_JSON": None}
    if resp.status_code == 200:
        status = "active" if body.get("active") else (body.get("status") or "inactive")
        error = None
    else:
        error = body.get("error") or f"HTTP {resp.status_code}"
        status = "deleted" if error == "RepoNotFound" else "error"
    return {"DID": did, "PDS_ENDPOINT": pds_endpoint, "CHECKED_AT": checked_at,
            "HTTP_STATUS": resp.status_code, "IS_ACTIVE": bool(body.get("active")),
            "STATUS": status, "ERROR": error, "RAW_JSON": json.dumps(body)}


# ---------------------------------------------------------------------------------------
# 3. Profiles and posts: the public AppView
# ---------------------------------------------------------------------------------------
def get_profiles(dids: list[str]) -> list[dict]:
    """Up to 25 profiles per call (followers, follows, posts counts, labels, ...)."""
    resp = _get(f"{config.APPVIEW_URL}/app.bsky.actor.getProfiles", params=[("actors", d) for d in dids])
    if resp.status_code != 200:
        return []
    return resp.json().get("profiles", [])


def get_author_posts(did: str, limit: int = 50) -> list[dict]:
    """The account's own recent posts and replies (reposts are skipped)."""
    resp = _get(f"{config.APPVIEW_URL}/app.bsky.feed.getAuthorFeed",
                params={"actor": did, "limit": limit, "filter": "posts_with_replies"})
    if resp.status_code != 200:
        return []
    posts = []
    for item in resp.json().get("feed", []):
        post = item.get("post") or {}
        if item.get("reason") or (post.get("author") or {}).get("did") != did:
            continue  # a repost of someone else's post
        posts.append(post)
    return posts
