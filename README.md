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

Data: **34,490 new Bluesky accounts** sampled from sign-ups between Nov 23 and Dec 5, 2026, each
re-checked by the pipeline; numbers below are from the run of Dec 5, 2026 (06:02 UTC) and change with
every run.

1. **About 1 in 10 new accounts is taken down within a week, and it happens fast.** 9.3% of the
   accounts we watched for 7 days were flagged within those 7 days. In the live cohort (accounts first
   seen within 24 hours of signing up), half of the flagged accounts were already gone **within 14
   hours** of sign-up. Any early-warning signal has hours, not days, to work with.
2. **Before their takedown, flagged accounts looked *more* active and *more* complete than normal
   sign-ups** (first 24 hours, posts made before the flag only, 25 flagged vs 1,257 normal accounts):

   | In the first 24 hours | Later flagged | Normal |
   |---|---|---|
   | Posted at least once | 48% | 16% |
   | Posted 3+ times | 24% | 6% |
   | Posted a link | 12% | 4% |
   | Has a bio | 64% | 16% |
   | Has a display name | 72% | 22% |
   | Follows 10+ accounts | 56% | 14% |

   Most real sign-ups barely set up their profile in the first day; accounts built to spam arrive
   ready. The flagged group is small, so these are directions, not precise effect sizes.
3. **Early behavior ranks risky accounts well above chance (supplementary).** A logistic regression
   on these features, scored out-of-sample with 5-fold cross-validation, put later-flagged accounts in
   20% of its top 10, vs 10% for a simple rule and 2% for random guessing. With 25 flagged accounts
   this is a first look, not a production model.
4. **Coordination shows up in links more than in exact text (supplementary).** A group of new
   accounts named "chloe…" posted near-identical "come find me on Telegram" messages pointing to
   different subdomains of the same link-in-bio site, and part of them were taken down. The most copied
   exact texts (a Russian profile intro on 21 accounts, a Korean fan comment) were never flagged: copying
   alone is not abuse.
5. **Bluesky enforces mostly by takedown, not labels.** Only 27 sampled accounts carried a
   rule-violation label from Bluesky's moderation service (all `spam`), against ~3,700 takedowns.

## Screenshots

**Streamlit: Overview** (scale and speed of takedowns)
![Overview tab](docs/images/app_overview.png)

**Streamlit: Behavior** (flagged vs normal accounts, before the flag)
![Behavior tab](docs/images/app_behavior.png)

**Streamlit: Coordinated activity** (supplementary)
![Coordinated tab](docs/images/app_coordinated.png)

**Streamlit: Risk ranking** (supplementary)
![Risk ranking tab](docs/images/app_risk_ranking.png)

**Airflow: the `bluesky_pipeline` DAG running every 3 hours**
![Airflow runs](docs/images/airflow_runs.png)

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
| Transform | dbt (`include/bluesky_dbt`, 18 models, 47 tests) | Staging views → intermediate views → mart tables, with data tests and docs |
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
| `mart_coordinated_links` | link domain | domains linked by 2+ new accounts (subdomains grouped), share of those accounts flagged |

### dbt lineage

Generated from the dbt manifest (`dbt docs generate` shows the same graph interactively).

```mermaid
flowchart LR
    subgraph source["RAW (sources)"]
        raw_account_status
        raw_plc_accounts
        raw_posts
        raw_profile_snapshots
    end
    subgraph staging["STAGING (views)"]
        stg_bluesky__accounts
        stg_bluesky__posts
        stg_bluesky__profile_labels
        stg_bluesky__profile_snapshots
        stg_bluesky__status_checks
    end
    subgraph intermediate["INTERMEDIATE (views)"]
        int_account_first_profile
        int_account_moderation_labels
        int_account_status_history
        int_duplicate_text
    end
    subgraph marts["MARTS (tables)"]
        dim_accounts
        dim_dates
        fct_posts
        fct_status_checks
        mart_account_features
        mart_coordinated_links
        mart_coordinated_text
        mart_daily_cohorts
        mart_takedown_by_age
    end
    dim_accounts --> fct_posts
    dim_accounts --> mart_account_features
    dim_accounts --> mart_daily_cohorts
    dim_dates --> mart_daily_cohorts
    fct_posts --> mart_account_features
    fct_posts --> mart_coordinated_links
    fct_posts --> mart_coordinated_text
    fct_status_checks --> mart_takedown_by_age
    int_account_first_profile --> dim_accounts
    int_account_first_profile --> mart_account_features
    int_account_moderation_labels --> dim_accounts
    int_account_status_history --> dim_accounts
    int_duplicate_text --> fct_posts
    int_duplicate_text --> mart_coordinated_text
    raw_account_status --> stg_bluesky__status_checks
    raw_plc_accounts --> stg_bluesky__accounts
    raw_posts --> stg_bluesky__posts
    raw_profile_snapshots --> stg_bluesky__profile_snapshots
    stg_bluesky__accounts --> dim_accounts
    stg_bluesky__accounts --> dim_dates
    stg_bluesky__accounts --> fct_status_checks
    stg_bluesky__posts --> fct_posts
    stg_bluesky__posts --> int_duplicate_text
    stg_bluesky__profile_labels --> int_account_moderation_labels
    stg_bluesky__profile_snapshots --> int_account_first_profile
    stg_bluesky__profile_snapshots --> stg_bluesky__profile_labels
    stg_bluesky__status_checks --> fct_status_checks
    stg_bluesky__status_checks --> int_account_status_history
```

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
**Coordinated** (supplementary), **Risk ranking** (supplementary: logistic regression on early-behavior
features, scored out-of-sample with 5-fold stratified cross-validation, precision@k vs a simple rule and the base rate), and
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
- The live window is a few days, so day-to-day trends are noisy and the flagged live cohort is small.
- Airflow runs locally (Astro CLI + Docker), so it pauses when the laptop sleeps: one run in the
  screenshot took 4h40m for that reason. A managed Airflow (e.g. Astronomer, Amazon MWAA) would avoid it.
