"""Bluesky Spam & Bot Monitor: Streamlit app on top of the dbt marts in Snowflake.

Run locally:  streamlit run app/streamlit_app.py
The app only reads the marts built by dbt (BLUESKY.MARTS.*); it does no heavy computing.
"""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

import altair as alt
import numpy as np
import pandas as pd
import snowflake.connector
import streamlit as st

try:
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
except ImportError:
    pass

st.set_page_config(page_title="Bluesky Spam & Bot Monitor", page_icon="🦋", layout="wide")

NORMAL, FLAGGED = "#2a78d6", "#eb6834"
GROUP_SCALE = alt.Scale(domain=["Normal", "Flagged"], range=[NORMAL, FLAGGED])
MARTS = f"{os.getenv('SNOWFLAKE_DATABASE', 'BLUESKY')}.MARTS"


# ---------------------------------------------------------------------------------------
# Data access: one cached query per mart, refreshed at most once an hour
# ---------------------------------------------------------------------------------------
def _key_path() -> str | None:
    path = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH")
    if path and not Path(path).is_absolute():  # relative to the repo root
        path = str(Path(__file__).resolve().parents[1] / path)
    return path


def _sf_settings() -> dict:
    """Read Snowflake settings from st.secrets (Streamlit Cloud) or environment (.env)."""
    try:
        if "snowflake" in st.secrets:
            return dict(st.secrets["snowflake"])
    except Exception:
        pass
    return {
        "account": os.getenv("SNOWFLAKE_ACCOUNT"),
        "user": os.getenv("SNOWFLAKE_USER"),
        "private_key_file": _key_path(),
        "role": os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        "database": os.getenv("SNOWFLAKE_DATABASE", "BLUESKY"),
    }


@st.cache_resource
def get_connection():
    return snowflake.connector.connect(**{k: v for k, v in _sf_settings().items() if v})


@st.cache_data(ttl=3600, show_spinner="Loading data from Snowflake…")
def load(table: str) -> pd.DataFrame:
    if os.getenv("APP_LOCAL_DATA_DIR"):  # offline testing with CSV extracts of the marts
        return pd.read_csv(Path(os.environ["APP_LOCAL_DATA_DIR"]) / f"{table.lower()}.csv")
    df = get_connection().cursor().execute(f"SELECT * FROM {MARTS}.{table}").fetch_pandas_all()
    df.columns = [c.lower() for c in df.columns]
    return df


def short_id(did: str) -> str:
    """Hashed account ID: the app never shows handles of real users."""
    return hashlib.sha256(did.encode()).hexdigest()[:10]


def pct(x: float) -> str:
    return "–" if pd.isna(x) else f"{x:.1%}"


# ---------------------------------------------------------------------------------------
# Load marts
# ---------------------------------------------------------------------------------------
accounts = load("DIM_ACCOUNTS")
features = load("MART_ACCOUNT_FEATURES")
coordinated = load("MART_COORDINATED_TEXT")
by_age = load("MART_TAKEDOWN_BY_AGE")
links = load("MART_COORDINATED_LINKS")
for col in ["created_at", "flagged_at", "last_checked_at", "first_checked_at"]:
    accounts[col] = pd.to_datetime(accounts[col])
accounts["created_date"] = pd.to_datetime(accounts["created_date"]).dt.date

# ---------------------------------------------------------------------------------------
# Sidebar filters (apply to every tab)
# ---------------------------------------------------------------------------------------
st.sidebar.title("Filters")
min_d, max_d = accounts["created_date"].min(), accounts["created_date"].max()
date_range = st.sidebar.date_input("Sign-up date range", (min_d, max_d), min_value=min_d, max_value=max_d)
flag_def = st.sidebar.selectbox(
    "What counts as flagged?",
    ["Taken down or labeled", "Taken down / suspended", "Moderation label"],
    help="Taken down = the account's server reports takendown/suspended. "
         "Label = Bluesky's moderation service labeled the profile (spam, bot, …).")
window = st.sidebar.radio("Observation window after sign-up", [24, 72], format_func=lambda h: f"first {h}h",
                          horizontal=True)
langs = sorted(features["main_lang"].dropna().unique())
lang = st.sidebar.selectbox("Main post language", ["All"] + langs)
last_refresh = accounts["last_checked_at"].max()
st.sidebar.caption(f"Data last refreshed: **{last_refresh:%Y-%m-%d %H:%M} UTC**  \n"
                   "Updated every 3 hours by Airflow (extract → dbt build).")

start, end = (date_range if isinstance(date_range, tuple) and len(date_range) == 2 else (min_d, max_d))


def flagged_col(df: pd.DataFrame) -> pd.Series:
    if flag_def.startswith("Taken"):
        return df["is_taken_down"].fillna(False)
    if flag_def.startswith("Moderation"):
        return df["has_moderation_label"].fillna(False)
    return df["is_flagged"].fillna(False)


acc = accounts[(accounts["created_date"] >= start) & (accounts["created_date"] <= end)].copy()
acc["flag"] = flagged_col(acc)
acc["group"] = np.where(acc["flag"], "Flagged", "Normal")

feat = features[features["window_hours"] == window].merge(
    acc[["did", "flag", "group", "created_date"]], on="did", how="inner")
if lang != "All":
    feat = feat[feat["main_lang"] == lang]

# ---------------------------------------------------------------------------------------
# Header + KPI row
# ---------------------------------------------------------------------------------------
st.title("🦋 Bluesky Spam & Bot Monitor")
st.caption("How long do spam accounts stay active on Bluesky, and which early signals could catch them sooner? "
           "Built from public Bluesky APIs → Snowflake → dbt → Streamlit, orchestrated by Airflow.")

eligible = acc[acc["is_eligible_7d"]]
live = acc[acc["flag"] & acc["is_live_cohort"].fillna(False)]
k1, k2, k3, k4 = st.columns(4)
k1.metric("New accounts sampled", f"{len(acc):,}")
k2.metric("Flagged within 7 days", pct(eligible["flag"].mean() if len(eligible) else np.nan),
          help="Among accounts watched for at least 7 days (or flagged sooner).")
k3.metric("Median hours to takedown", "–" if live.empty else f"≤ {live['hours_to_flag_upper'].median():.0f} h",
          help="Live cohort (first seen within 24h of sign-up): the first check that saw the account flagged, "
               "so the true time is at most this.")
med = feat.groupby("group")["posts_per_hour"].median()
k4.metric(f"Posts/hour, first {window}h", f"{med.get('Flagged', np.nan):.2f} vs {med.get('Normal', np.nan):.2f}",
          help="Median, flagged vs normal accounts, before any flag.")

tab_overview, tab_behavior, tab_coord, tab_risk, tab_about = st.tabs(
    ["Overview", "Behavior", "Coordinated (supplementary)", "Risk ranking (supplementary)", "About / Method"])

# ---------------------------------------------------------------------------------------
# 1. Overview: scale and speed of moderation
# ---------------------------------------------------------------------------------------
with tab_overview:
    daily = (acc.groupby("created_date")
             .apply(lambda d: pd.Series({
                 "new_accounts": len(d),
                 "pct_flagged_1d": d.loc[d["is_eligible_1d"], "flag"].mean() if d["is_eligible_1d"].any() else np.nan,
                 "pct_flagged_7d": d.loc[d["is_eligible_7d"], "flag"].mean() if d["is_eligible_7d"].any() else np.nan,
                 "pct_flagged_so_far": d["flag"].mean()}), include_groups=False)
             .reset_index())
    daily["created_date"] = pd.to_datetime(daily["created_date"])
    so_far = acc["flag"].mean()
    st.info(f"**Takeaway:** {pct(so_far)} of the sampled new accounts have been flagged so far"
            + ("" if live.empty else f", and in the live cohort half of the flagged accounts were already gone "
               f"**within {live['hours_to_flag_upper'].median():.0f} hours** of signing up."))

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("New accounts per day")
        st.altair_chart(alt.Chart(daily).mark_bar(color="#8a8a85", cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                        .encode(x=alt.X("created_date:T", title="Sign-up date"),
                                y=alt.Y("new_accounts:Q", title="Sampled new accounts"),
                                tooltip=[alt.Tooltip("created_date:T", title="Date"), "new_accounts:Q"]),
                        width="stretch")
    with c2:
        st.subheader("Share flagged, by sign-up day")
        long = daily.melt("created_date", ["pct_flagged_so_far", "pct_flagged_1d", "pct_flagged_7d"],
                          var_name="measure", value_name="share").dropna()
        long["measure"] = long["measure"].map({"pct_flagged_so_far": "flagged so far",
                                               "pct_flagged_1d": "within 1 day",
                                               "pct_flagged_7d": "within 7 days"})
        st.altair_chart(alt.Chart(long).mark_line(point=True, strokeWidth=2)
                        .encode(x=alt.X("created_date:T", title="Sign-up date"),
                                y=alt.Y("share:Q", title="Share of new accounts", axis=alt.Axis(format="%")),
                                color=alt.Color("measure:N", title=None,
                                                scale=alt.Scale(range=["#8a8a85", FLAGGED, "#a33f16"])),
                                tooltip=["created_date:T", "measure:N", alt.Tooltip("share:Q", format=".1%")]),
                        width="stretch")
        st.caption("'Within N days' only counts accounts we have watched for N days (right-censoring guard).")

    st.subheader("Share of new accounts already taken down, by account age")
    age = by_age.copy()
    st.altair_chart(alt.Chart(age).mark_line(point=True, strokeWidth=2, color=FLAGGED).encode(
        x=alt.X("age_bucket_start_days:Q", title="Account age (days since sign-up)"),
        y=alt.Y("pct_taken_down:Q", title="Share taken down", axis=alt.Axis(format="%")),
        tooltip=[alt.Tooltip("age_bucket_start_hours:Q", title="Age from (hours)"),
                 alt.Tooltip("pct_taken_down:Q", format=".1%", title="Taken down"),
                 alt.Tooltip("accounts_checked:Q", title="Accounts checked")]), width="stretch")
    st.caption("Each account counts once per age bucket (6-hour buckets for the first 3 days, then daily). "
               "Uses every status check from the live runs and the backfill; not affected by the sidebar filters.")

    st.subheader("How long until an account is flagged?")
    if live.empty:
        st.write("No flagged accounts in the live cohort yet for these filters.")
    else:
        st.altair_chart(alt.Chart(live[live["hours_to_flag_upper"] <= 24 * 7]).mark_bar(color=FLAGGED)
                        .encode(x=alt.X("hours_to_flag_upper:Q", bin=alt.Bin(step=6),
                                        title="Hours from sign-up to the first check that saw the account flagged"),
                                y=alt.Y("count():Q", title="Flagged accounts"),
                                tooltip=[alt.Tooltip("count():Q", title="Accounts")]),
                        width="stretch")
        st.caption("Live cohort only (first seen within 24h of sign-up). Status is checked every 3 hours, "
                   "so each bar is an upper bound on the takedown time.")

    st.subheader("Where are the sampled accounts now?")
    states = acc["latest_state"].value_counts().rename_axis("state").reset_index(name="accounts")
    st.altair_chart(alt.Chart(states).mark_bar(color="#8a8a85").encode(
        y=alt.Y("state:N", sort="-x", title=None), x=alt.X("accounts:Q", title="Accounts"),
        tooltip=["state:N", "accounts:Q"]), width="stretch")

# ---------------------------------------------------------------------------------------
# 2. Behavior: early signals, flagged vs normal (before any flag)
# ---------------------------------------------------------------------------------------
FEATURES = {
    "posts_per_hour": "Posts per hour",
    "link_share": "Share of posts with a link",
    "mention_share": "Share of posts with an @mention",
    "duplicate_text_share": "Share of posts with copied text",
    "follower_following_ratio": "Followers / following",
    "follows_count": "Accounts followed (first snapshot)",
}
with tab_behavior:
    n_f, n_n = int(feat["flag"].sum()), int((~feat["flag"]).sum())
    if n_f == 0:
        st.warning("No flagged accounts in the live cohort for these filters yet.")
    else:
        medians = feat.groupby("group")[list(FEATURES)].median()
        ratio = medians.loc["Flagged", "link_share"] - medians.loc["Normal", "link_share"]
        st.info(f"**Takeaway:** in their first {window} hours, before any takedown, flagged accounts posted "
                f"{medians.loc['Flagged', 'posts_per_hour']:.2f} posts/hour (median) vs "
                f"{medians.loc['Normal', 'posts_per_hour']:.2f} for normal accounts, and their link share was "
                f"{abs(ratio):.0%} points {'higher' if ratio >= 0 else 'lower'}. ({n_f:,} flagged vs {n_n:,} normal accounts)")
    posted = feat.assign(posted=feat["n_posts"] > 0).groupby("group")["posted"].mean().reset_index()
    cols = st.columns(3)
    for i, (col, label) in enumerate(FEATURES.items()):
        data = feat[["group", col]].dropna()
        if col in ("link_share", "mention_share", "duplicate_text_share"):
            data = data[feat.loc[data.index, "n_posts"] > 0]  # shares only defined for accounts that posted
        upper = data[col].quantile(0.95) if len(data) else 1
        chart = (alt.Chart(data[data[col] <= upper]).mark_boxplot(size=40, extent=1.5, outliers=False)
                 .encode(x=alt.X("group:N", title=None, sort=["Normal", "Flagged"]),
                         y=alt.Y(f"{col}:Q", title=label),
                         color=alt.Color("group:N", scale=GROUP_SCALE, legend=None))
                 .properties(height=260, title=label))
        cols[i % 3].altair_chart(chart, width="stretch")
    st.caption(f"Features use only posts made before the account was flagged, inside the first {window}h "
               "(window cut at the flag time). Top 5% of values hidden to keep the boxes readable.")
    st.subheader("Share of accounts that posted at all")
    st.altair_chart(alt.Chart(posted).mark_bar(size=50).encode(
        x=alt.X("group:N", title=None, sort=["Normal", "Flagged"]),
        y=alt.Y("posted:Q", title="Share of accounts", axis=alt.Axis(format="%")),
        color=alt.Color("group:N", scale=GROUP_SCALE, legend=None),
        tooltip=["group:N", alt.Tooltip("posted:Q", format=".1%")]).properties(height=220),
        width="stretch")
    with st.expander("Median of every feature (table)"):
        st.dataframe(feat.groupby("group")[list(FEATURES)].median().T.rename(index=FEATURES))

# ---------------------------------------------------------------------------------------
# 3. Coordinated activity (supplementary)
# ---------------------------------------------------------------------------------------
with tab_coord:
    top = coordinated.sort_values("n_accounts", ascending=False).head(15).copy()
    if top.empty:
        st.write("No text was posted by two or more sampled accounts yet.")
    else:
        top["text"] = top["example_text"].str.replace(r"\s+", " ", regex=True).str.slice(0, 70)
        st.info(f"**Takeaway:** {len(coordinated):,} post texts were copied by 2+ new accounts; the most copied one "
                f"appears on {int(top['n_accounts'].iloc[0])} accounts, "
                f"{pct(top['pct_accounts_flagged'].iloc[0])} of which were flagged.")
        st.altair_chart(alt.Chart(top).mark_bar().encode(
            y=alt.Y("text:N", sort="-x", title=None, axis=alt.Axis(labelLimit=420)),
            x=alt.X("n_accounts:Q", title="Distinct new accounts posting the same text"),
            color=alt.Color("pct_accounts_flagged:Q", title="% of those accounts flagged",
                            scale=alt.Scale(scheme="oranges", domain=[0, 1]), legend=alt.Legend(format="%")),
            tooltip=["example_text:N", "n_accounts:Q", "n_posts:Q",
                     alt.Tooltip("pct_accounts_flagged:Q", format=".0%"),
                     alt.Tooltip("hours_active:Q", format=".1f", title="hours active")]),
            width="stretch")
        st.caption("Texts are normalized (links, @mentions, #tags, digits removed) before matching.")

    st.subheader("Link domains shared by several new accounts")
    dom = links.sort_values("n_accounts", ascending=False).head(15)
    if dom.empty:
        st.write("No link domain was posted by two or more sampled accounts yet.")
    else:
        st.altair_chart(alt.Chart(dom).mark_bar().encode(
            y=alt.Y("link_domain:N", sort="-x", title=None),
            x=alt.X("n_accounts:Q", title="Distinct new accounts linking to the domain"),
            color=alt.Color("pct_accounts_flagged:Q", title="% of those accounts flagged",
                            scale=alt.Scale(scheme="oranges", domain=[0, 1]), legend=alt.Legend(format="%")),
            tooltip=["link_domain:N", "n_accounts:Q", "n_posts:Q",
                     alt.Tooltip("pct_accounts_flagged:Q", format=".0%")]), width="stretch")
        st.caption("Campaigns often change the wording but link to the same site. Large shared sites appear "
                   "too, so read the bar length together with the share flagged.")

# ---------------------------------------------------------------------------------------
# 4. Risk ranking (supplementary): can early behavior rank future-flagged accounts?
# ---------------------------------------------------------------------------------------
with tab_risk:
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    X_COLS = ["posts_per_hour", "link_share", "mention_share", "reply_share", "duplicate_text_share",
              "follows_count", "followers_count", "handle_length", "handle_digit_count"]
    data = feat.copy()
    data[X_COLS] = data[X_COLS].fillna(0)
    for c in ["has_avatar", "has_description", "has_display_name"]:
        data[c] = data[c].fillna(False).astype(int)
    x_cols = X_COLS + ["has_avatar", "has_description", "has_display_name"]
    data = data.sort_values("created_date")
    split = int(len(data) * 0.7)
    train, test = data.iloc[:split], data.iloc[split:]
    if train["flag"].sum() < 10 or test["flag"].sum() < 5:
        st.warning("Not enough flagged accounts yet to train and test a model for these filters "
                   f"(train: {int(train['flag'].sum())}, test: {int(test['flag'].sum())} flagged). "
                   "The pipeline keeps collecting every 3 hours.")
    else:
        model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000, class_weight="balanced"))
        model.fit(train[x_cols], train["flag"])
        test = test.assign(score=model.predict_proba(test[x_cols])[:, 1],
                           rule=test["link_share"] + test["posts_per_hour"] / 100)
        base = test["flag"].mean()
        ks = np.unique(np.linspace(10, len(test), 40).astype(int))
        curve = []
        for k in ks:
            curve.append({"k": k, "method": "Model (early-behavior features)",
                          "precision": test.nlargest(k, "score")["flag"].mean()})
            curve.append({"k": k, "method": "Simple rule (link share, then posting rate)",
                          "precision": test.nlargest(k, "rule")["flag"].mean()})
        curve = pd.DataFrame(curve)
        p50 = curve[(curve["method"].str.startswith("Model")) & (curve["k"] == ks[min(len(ks) - 1, 3)])]["precision"]
        st.info(f"**Takeaway:** among the top-ranked test accounts, the model's precision is "
                f"{pct(p50.iloc[0])} vs a base rate of {pct(base)} (random guessing). "
                "Trained on earlier sign-ups, tested on later ones.")
        lines = alt.Chart(curve).mark_line(strokeWidth=2).encode(
            x=alt.X("k:Q", title="k = number of top-ranked accounts reviewed"),
            y=alt.Y("precision:Q", title="precision@k (share later flagged)", axis=alt.Axis(format="%"),
                    scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("method:N", title=None, scale=alt.Scale(range=[FLAGGED, NORMAL])),
            tooltip=["k:Q", "method:N", alt.Tooltip("precision:Q", format=".1%")])
        rule = alt.Chart(pd.DataFrame({"y": [base]})).mark_rule(strokeDash=[4, 4], color="#6b6a64").encode(y="y:Q")
        st.altair_chart(lines + rule, width="stretch")
        st.caption("Dashed line = random guessing (base rate). Logistic regression with class weights; "
                   "features come only from activity before any flag.")
        coefs = pd.DataFrame({"feature": x_cols, "weight": model[-1].coef_[0]}).sort_values("weight")
        with st.expander("Model weights (standardized)"):
            st.altair_chart(alt.Chart(coefs).mark_bar().encode(
                y=alt.Y("feature:N", sort="x", title=None), x=alt.X("weight:Q", title="Weight"),
                color=alt.condition("datum.weight > 0", alt.value(FLAGGED), alt.value(NORMAL))),
                width="stretch")
        top_now = test.nlargest(10, "score")[["did", "score", "flag"]]
        top_now["account"] = top_now["did"].map(short_id)
        with st.expander("Top 10 riskiest test accounts (hashed IDs)"):
            st.dataframe(top_now[["account", "score", "flag"]].rename(columns={"flag": "later flagged"}),
                         hide_index=True)

# ---------------------------------------------------------------------------------------
# 5. About / Method
# ---------------------------------------------------------------------------------------
with tab_about:
    st.markdown("""
**Data.** New accounts come from the public PLC directory export (every Bluesky account's
registration). For each clock hour the pipeline reads the first pages of registrations and keeps the
accounts created on Bluesky's own servers. It then re-checks each account's status on its server
(`active`, `takendown`, `deactivated`, deleted), takes profile snapshots and captures posts from the
public AppView, every 3 hours.

**Flagged** = the account's server reports it *taken down / suspended*, or Bluesky's own moderation
service put a label (spam, bot, …) on the profile. Use the sidebar to switch definitions.

**Two pitfalls handled in dbt**
- *Leakage:* behavior features use only posts made before the account was flagged, inside the
  observation window, and the window is cut at the flag time.
- *Right-censoring:* "flagged within N days" only counts accounts we have watched for N days.

**Live vs backfilled accounts.** Accounts first seen within 24h of sign-up form the *live cohort*:
only for them do we know their early behavior and their time to flag. Backfilled accounts (sampled
up to 10 days back on the first run) still count toward the overall flag rates.

**Limits.** Status is checked every 3 hours, so times are upper bounds. Takedown reasons are not
public. Sampling the first pages of each hour is not a perfect random sample.

**Privacy.** The app shows aggregates and hashed account IDs, never handles.
""")
