"""Settings for the Bluesky extractor, read from environment variables (.env).

Snowflake credentials are never hard-coded: copy `.env.example` to `.env` and fill it in.
Inside Airflow (Astro), the `.env` file at the project root is loaded into every container.
"""
import os
from pathlib import Path

try:  # running locally: load the .env at the repo root
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[2] / ".env")
except ImportError:  # inside Airflow the variables are already in the environment
    pass


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name, default)
    return value if value not in ("", None) else default


REPO_ROOT = Path(__file__).resolve().parents[2]


def _key_path() -> str | None:
    """The key path may be relative to the repo root (e.g. include/rsa_key.p8)."""
    path = _env("SNOWFLAKE_PRIVATE_KEY_PATH")
    if path and not Path(path).is_absolute():
        path = str(REPO_ROOT / path)
    return path


# --- Snowflake -------------------------------------------------------------------------
SNOWFLAKE = {
    "account": _env("SNOWFLAKE_ACCOUNT"),
    "user": _env("SNOWFLAKE_USER"),
    "private_key_file": _key_path(),
    "private_key_file_pwd": _env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"),
    "role": _env("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
    "warehouse": _env("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "database": _env("SNOWFLAKE_DATABASE", "BLUESKY"),
    "schema": _env("SNOWFLAKE_RAW_SCHEMA", "RAW"),
}

# --- Public Bluesky / AT Protocol endpoints (no login needed) ---------------------------
PLC_EXPORT_URL = "https://plc.directory/export"           # DID registrations (account creation)
APPVIEW_URL = "https://public.api.bsky.app/xrpc"          # profiles, author feeds
BSKY_PDS_SUFFIX = ".host.bsky.network"                    # accounts hosted by Bluesky itself
BSKY_MODERATION_DID = "did:plc:ar7c4by46qjdydhdevvrndac"              # Bluesky's own moderation labeler

# --- Sampling and windows ----------------------------------------------------------------
# Most PLC operations are not real Bluesky sign-ups (bulk-created DIDs on other servers),
# so for each clock hour we read the first N pages (1,000 operations each) and keep the
# DIDs created on Bluesky's own servers. Same rule for the backfill and the live runs.
# (Spam bursts can fill the first pages of an hour with non-Bluesky DIDs, so live runs read 8 pages.)
PLC_PAGES_PER_HOUR = int(_env("BSKY_PLC_PAGES_PER_HOUR", "8"))
PLC_PAGE_SIZE = 1000

STATUS_WINDOW_DAYS = int(_env("STATUS_WINDOW_DAYS", "10"))    # keep re-checking accounts this young
POSTS_WINDOW_HOURS = int(_env("POSTS_WINDOW_HOURS", "96"))    # capture posts of accounts this young
MAX_WORKERS = int(_env("EXTRACT_MAX_WORKERS", "12"))           # parallel HTTP requests
HTTP_TIMEOUT = 20
USER_AGENT = "bluesky-spam-monitor/1.0 (MLDS 430 student project)"
