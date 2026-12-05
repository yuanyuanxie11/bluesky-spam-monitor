# Bluesky Spam & Bot Monitor

**How long do spam accounts stay active on Bluesky, and which early signals could catch them sooner?**

An end-to-end ELT pipeline on live, public Bluesky data: Python pulls new sign-ups and their early
activity from the public AT Protocol APIs into **Snowflake**, **dbt** turns them into tested marts,
a **Streamlit** app presents the findings, and **Airflow** re-runs the whole pipeline every 3 hours.

MLDS 430 Data Warehousing final project · Yuanyuan Xie

---

## Questions

**Project questions**
1. **Scale and speed of moderation.** What share of new accounts are taken down within days of
   signing up, and how fast does that happen?
2. **Early behavioral signals.** Before moderation acts, which behaviors separate accounts that are
   later taken down from normal ones (posting rate, links, mentions, profile completeness, handle)?

**Supplementary questions**
3. **Coordinated activity.** Do new accounts post the same text in groups?
4. **Early risk ranking.** Can a simple model on early behavior rank accounts that are later taken
   down above random guessing (precision@k)?

## Key findings

Data: **34,310 new Bluesky accounts** sampled from sign-ups between Nov 23 and Dec 4, 2026, each
re-checked every 3 hours; 5,676 posts captured from 913 accounts before any takedown. Numbers below
come from the run of Dec 4, 2026 and change with every pipeline run.

1. **About 1 in 10 new accounts is taken down, and most takedowns happen on day one.** 3,693 sampled
   accounts (10.8%) have been taken down so far. The share already taken down rises from about 2% of
   accounts checked in their first 6 hours to about 10% by 12–18 hours, then stays near 8–10% for the
   rest of the first week (`mart_takedown_by_age`). Moderation acts fast, so any early-warning signal
   has hours, not days, to work with.
2. **Before their takedown, flagged accounts were *more* active and *more* complete than normal
   sign-ups** (first 24 hours, 20 flagged vs 1,094 normal live-cohort accounts, posts before the flag
   only): 50% posted at all vs 16%, about 0.42 vs 0.03 posts per hour on average, they followed a
   median of 13 accounts vs 1, 65% had a bio vs 17%, and 10% of their posts had a link vs 4%. Their
   handles were slightly longer (11.0 vs 9.8 characters) and more often ended in 3+ digits (28% vs
   19%). The flagged group is still small, so these are directions, not precise effect sizes.
3. **Bluesky enforces mostly by takedown, not labels.** Only 27 sampled accounts carried a
   rule-violation label from Bluesky's moderation service (all `spam`), against 3,693 takedowns.
4. **Coordination shows up in links more than in exact text (supplementary).** A group of new
   accounts named "chloe…" posted near-identical "come find me on Telegram" messages pointing to
   different subdomains of the same link-in-bio site, and some were already taken down. The most
   copied exact text (19 accounts) was a harmless Korean fan comment that was never flagged, a reminder
   that coordination alone is not abuse.


## Architecture

```mermaid
flowchart LR
    subgraph Sources["Public Bluesky APIs (no login)"]
        PLC["PLC directory<br/>new account registrations"]
        PDS["Account servers (PDS)<br/>getRepoStatus: active / takendown"]
        APP["Public AppView<br/>getProfiles, getAuthorFeed"]
    end
    subgraph Extract["Python extractor (include/extract)"]
        E1[accounts] --> E2[status] --> E3[profiles] --> E4[posts]
    end
    subgraph SF["Snowflake: BLUESKY"]
        RAW[(RAW)] --> STG[(STAGING views)] --> INT[(INTERMEDIATE views)] --> MARTS[(MARTS tables)]
    end
    PLC --> E1
    PDS --> E2
    APP --> E3
    APP --> E4
    E4 --> RAW
    MARTS --> ST["Streamlit app"]
    AF{{"Airflow DAG<br/>every 3 hours"}} -.orchestrates.-> Extract
    AF -.dbt build.-> SF
```

| Layer | Tool | What happens |
|---|---|---|
| Extract & load | Python (`requests`, `snowflake-connector-python`) | Incremental API pulls into `BLUESKY.RAW`, raw JSON kept as is |
| Transform | dbt (`include/bluesky_dbt`) | Staging views → intermediate views → mart tables, with data tests and docs |
| Present | Streamlit (`app/streamlit_app.py`) | One tab per question, shared sidebar filters |
| Orchestrate | Airflow / Astro (`dags/bluesky_pipeline_dag.py`) | `extract → status → profiles → posts → dbt build → verify`, every 3 hours |

### Why a live, scheduled pipeline is necessary (not just a nice extra)

Once Bluesky takes an account down, its profile and posts disappear from the API. The only way to
study what spam accounts did *before* they were removed is to keep looking at new accounts while they
are still up. The Airflow DAG does exactly that every 3 hours, and each run also re-checks the status
of every account younger than 10 days, which is what lets us time the takedowns.

## Data

| Source | Endpoint | Used for |
|---|---|---|
| PLC directory (`plc.directory/export`) | DID registrations, paged by time | New accounts and their exact sign-up time |
| Account's own server (`*.host.bsky.network`) | `com.atproto.sync.getRepoStatus` | Status over time: `active`, `takendown`, `deactivated`, deleted |
| Public AppView (`public.api.bsky.app`) | `app.bsky.actor.getProfiles`, `app.bsky.feed.getAuthorFeed` | Profile snapshots (followers, follows, labels) and posts |

**Sampling.** Most PLC registrations are not real sign-ups (bulk-created identities on other servers),
so for each clock hour the extractor reads the first pages of registrations and keeps the accounts
created on Bluesky's own servers. The same rule applies to the 10-day backfill and to every live run.

**"Flagged"** = the account's server reports it `takendown` / `suspended`, or Bluesky's own moderation
service put a rule-violation label on it (`spam`, `impersonation`, `scam`, …; content labels such as
`porn` are not counted).

## Snowflake layout

| Schema | Built by | Objects |
|---|---|---|
| `BLUESKY.RAW` | extractor | `PLC_ACCOUNTS`, `ACCOUNT_STATUS`, `PROFILE_SNAPSHOTS`, `POSTS`, `EXTRACT_STATE`, `EXTRACT_RUNS` |
| `BLUESKY.STAGING` | dbt (views) | `stg_bluesky__accounts`, `stg_bluesky__status_checks`, `stg_bluesky__profile_snapshots`, `stg_bluesky__profile_labels`, `stg_bluesky__posts` |
| `BLUESKY.INTERMEDIATE` | dbt (views) | `int_account_status_history`, `int_account_moderation_labels`, `int_account_first_profile`, `int_duplicate_text` |
| `BLUESKY.MARTS` | dbt (tables) | see below |

### Marts

| Model | Grain | Main joins / logic |
|---|---|---|
| `dim_accounts` | account | accounts ⨝ status history ⨝ moderation labels ⨝ first profile; flag time bounds, censoring flags, handle features |
| `dim_dates` | day | date spine from the first sign-up |
| `fct_status_checks` | account × check | status checks ⨝ accounts, account age at each check |
| `fct_posts` | post | posts ⨝ accounts ⨝ duplicate texts; `posted_before_flag` |
| `mart_daily_cohorts` | sign-up day | new accounts and share flagged within 1 / 7 days (censoring-aware) |
| `mart_takedown_by_age` | account-age bucket | share of accounts already taken down at each age |
| `mart_account_features` | account × window (24h, 72h) | early-behavior features, measured only before the flag |
| `mart_coordinated_text` | normalized post text | texts posted by 2+ new accounts, share of those accounts flagged |

**Tests:** `unique` / `not_null` on every key, `dbt_utils.unique_combination_of_columns` on the
two-column grains, `accepted_values` on account states and windows, `relationships` from facts to
`dim_accounts` / `dim_dates`, and `dbt_utils.accepted_range` on shares and hours.

### Two analysis pitfalls handled in dbt

- **Leakage.** Behavior features use only posts made before the account was flagged, inside the
  observation window, and accounts we never saw before their takedown are excluded from the
  comparison (otherwise "no data" would look like "no activity").
- **Right-censoring and interval timing.** We only know a takedown happened between two checks.
  `dim_accounts` keeps both bounds; "flagged within N days" counts an account only when the answer is
  certain (surely flagged by day N, or surely still clean at day N), and time-to-flag is reported only
  when the two bounds are at most 6 hours apart.

## Streamlit app

Tabs: **Overview** (scale and speed of takedowns), **Behavior** (flagged vs normal, before the flag),
**Coordinated** (supplementary), **Risk ranking** (supplementary: logistic regression trained on
earlier sign-ups, tested on later ones, precision@k vs a simple rule and the base rate), and
**About / Method**. Sidebar filters: sign-up dates, flag definition, observation window (24h / 72h)
and main post language. The app shows aggregates and hashed account IDs only, never handles.

## How to run

**1. Settings**
```bash
cp .env.example .env            # fill in your Snowflake account and user
cp /path/to/rsa_key.p8 include/rsa_key.p8   # Snowflake key-pair auth (git-ignored)
pip install -r requirements-local.txt
```

**2. First load (from your Terminal)**
```bash
python -m include.extract.bluesky_extract setup                       # database, schema, raw tables
python -m include.extract.bluesky_extract accounts --backfill-days 10 # seed 10 days of sign-ups
python -m include.extract.bluesky_extract status
python -m include.extract.bluesky_extract profiles
python -m include.extract.bluesky_extract posts
bash include/scripts/run_dbt.sh build                                 # models + tests
bash include/scripts/run_dbt.sh docs generate && bash include/scripts/run_dbt.sh docs serve
```

**3. Keep it live with Airflow (Astro CLI + Docker)**
```bash
astro dev start          # then turn on the bluesky_pipeline DAG in the Airflow UI
```

**4. App**
```bash
streamlit run app/streamlit_app.py
```

## Repository layout

```
├── dags/bluesky_pipeline_dag.py      Airflow DAG (every 3 hours)
├── include/
│   ├── extract/                      Python extractor: API clients, Snowflake loader, verify step
│   ├── bluesky_dbt/                  dbt project (staging / intermediate / marts, tests, docs)
│   └── scripts/run_dbt.sh            runs dbt with the settings from .env
├── app/streamlit_app.py              Streamlit app
├── tests/                            offline tests of the parsing rules
├── Dockerfile, requirements.txt      Astro Runtime image for Airflow
├── requirements-local.txt            packages for running steps from a Terminal
└── .env.example                      settings template (.env and the key file are git-ignored)
```

## Limits

- Status is checked every 3 hours, so takedown times are known only within a few hours.
- Takedown reasons are not public; a takedown is a strong but imperfect "spam" label.
- Sampling the first pages of each hour is systematic, not perfectly random.
- The live window is a few days, so day-to-day trends are noisy.
