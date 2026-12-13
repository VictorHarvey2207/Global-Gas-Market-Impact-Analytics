import os
import pandas as pd
import plotly.express as px
import streamlit as st
from pymongo import MongoClient

st.set_page_config(page_title="Global Gas Market Analytics", layout="wide")


# read a parquet folder from hdfs, cached so it is not read again on every click
@st.cache_data(ttl=300)
def load(name):
    df = pd.read_parquet("webhdfs://namenode:9870/market-data/clean/" + name)
    if "source" in df.columns and str(df["source"].dtype) == "category":
        df["source"] = df["source"].astype(str)
    return df


# read the monthly table from mongo
@st.cache_data(ttl=300)
def load_monthly():
    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"), serverSelectionTimeoutMS=3000)
    rows = list(client["market"]["monthly"].find({}, {"_id": 0}))
    return pd.DataFrame(rows)


# load the data, stop the page if something is missing
try:
    monthly = load_monthly()
    quarantine = load("quarantine")
    clean_rows = len(pd.read_parquet("webhdfs://namenode:9870/market-data/clean/clean", columns=["series_id"]))
    if monthly.empty:
        raise ValueError("mongo has no monthly data yet")
except Exception as error:
    st.error("Could not read the data: " + str(error) + ". Is stream_clean.py running?")
    st.stop()

monthly["month"] = pd.to_datetime(monthly["month"])
monthly["series"] = monthly["indicator"] + " (" + monthly["source"] + ")"

st.title("Global Gas Market Impact Analytics")

tab_market, tab_corr, tab_daily, tab_forecast, tab_quality, tab_live = st.tabs(
    ["Market trends", "Correlations", "Daily explorer", "Gas price forecast", "Data quality", "Live news"])


# ---- market trends ----
with tab_market:
    all_series = sorted(monthly["series"].unique())

    # start with the daily henry hub series selected
    default = []
    for s in all_series:
        if "Henry Hub" in s and "Weekly" not in s and "Monthly" not in s:
            default.append(s)
    default = default[:2]

    picked = st.multiselect("Series", all_series, default=default)

    first_month = monthly["month"].min().date()
    last_month = monthly["month"].max().date()
    start, end = st.slider("Period", first_month, last_month, (max(first_month, pd.Timestamp("2000-01-01").date()), last_month))

    index = st.checkbox("Index to 100 at the start (to compare series of different size)", value=len(picked) > 1)

    if len(picked) == 0:
        st.info("Pick at least one series.")
    else:
        # keep the picked series inside the period
        d = monthly[monthly["series"].isin(picked)]
        d = d[d["month"].between(pd.Timestamp(start), pd.Timestamp(end))]
        d = d.sort_values("month")

        if index:
            first_value = d.groupby("series")["median_value"].transform("first")
            d["median_value"] = d["median_value"] / first_value * 100

        fig = px.line(d, x="month", y="median_value", color="series")
        fig.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=20))
        st.plotly_chart(fig, width="stretch")

        with st.expander("Table"):
            st.dataframe(d, width="stretch")


# ---- correlations ----
with tab_corr:
    st.markdown("Correlation of the **monthly changes** (%), the levels would mostly show shared trends.")

    wide = monthly.pivot_table(index="month", columns="series", values="median_value")

    # leave out the volume, weekly and monthly series
    keep = []
    for c in wide.columns:
        if " Volume" not in c and "Weekly" not in c and "Monthly" not in c:
            keep.append(c)
    wide = wide[keep]

    since = st.slider("Start year", int(wide.index.year.min()), int(wide.index.year.max()) - 1, 2010)

    changes = wide[wide.index.year >= since].pct_change(fill_method=None)
    changes = changes.dropna(axis=1, thresh=24)
    corr = changes.corr(min_periods=24)

    fig = px.imshow(corr, zmin=-1, zmax=1, color_continuous_scale="RdBu_r", aspect="auto")
    st.plotly_chart(fig, width="stretch")

    # the series most related to gas
    gas_columns = []
    for c in corr.columns:
        if "Henry Hub" in c:
            gas_columns.append(c)

    if len(gas_columns) > 0:
        gas = st.selectbox("Strongest relationships with", gas_columns)
        top = corr[gas].drop(gas).dropna().sort_values(key=abs, ascending=False).head(8)
        st.dataframe(top.rename("correlation").to_frame().style.format("{:.2f}"))


# ---- daily explorer ----
with tab_daily:
    series = st.selectbox("Series", all_series, key="daily_series")
    row = monthly[monthly["series"] == series].iloc[0]

    # read only this series from the clean data
    filters = [("series_id", "=", row["series_id"]), ("indicator", "=", row["indicator"])]
    daily = pd.read_parquet("webhdfs://namenode:9870/market-data/clean/clean", filters=filters)
    daily["obs_date"] = pd.to_datetime(daily["obs_date"])
    daily = daily.sort_values("obs_date")

    fig = px.line(daily, x="obs_date", y="value")
    fig.update_layout(hovermode="x unified", margin=dict(t=20), xaxis_title="", yaxis_title=row["indicator"])
    st.plotly_chart(fig, width="stretch")
    st.caption(str(len(daily)) + " observations. Stray values are not removed here, the monthly view uses the median.")


# ---- forecast ----
with tab_forecast:
    try:
        forecast = load("ml/forecast")
        predictions = load("ml/predictions")
        metrics = load("ml/metrics")
        importance = load("ml/importance")
    except Exception:
        st.info("No forecast yet, run predict.py once stream_clean.py has filled mongo.")
        forecast = None

    if forecast is not None:
        f = forecast.iloc[0]

        # the forecast numbers
        c = st.columns(3)
        c[0].metric("Last month (" + pd.Timestamp(f["based_on_month"]).strftime("%b %Y") + ") average", "$" + format(f["last_price"], ".2f"))
        c[1].metric("Forecast for " + pd.Timestamp(f["forecast_month"]).strftime("%b %Y"), "$" + format(f["predicted_price"], ".2f"), format(f["predicted_change"], "+.1%"))
        c[2].metric("Model", str(f["model"]).replace("_", " "))
        st.caption("Henry Hub natural gas in $/MMBtu, monthly average. A statistical forecast, not financial advice.")

        # actual vs model vs baseline
        predictions["target_month"] = pd.to_datetime(predictions["target_month"])
        long = predictions.melt(id_vars=["target_month", "split"], value_vars=["actual", "baseline", "predicted"],
                                var_name="series", value_name="price")
        long["series"] = long["series"].map({"actual": "Actual", "baseline": "Baseline (no change)", "predicted": "Model"})

        fig = px.line(long, x="target_month", y="price", color="series")
        fig.update_layout(hovermode="x unified", legend_title_text="", margin=dict(t=20))
        st.plotly_chart(fig, width="stretch")

        # how good the models are on the test months
        st.subheader("How good is it? (test months)")
        test = metrics[metrics["split"] == "test"].sort_values("rmse")
        test["model"] = test["model"].str.replace("_", " ")
        test = test[["model", "rmse", "mae", "directional_accuracy", "n"]]
        test = test.rename(columns={"rmse": "RMSE ($)", "mae": "MAE ($)", "directional_accuracy": "Direction right", "n": "months"})
        st.dataframe(test, width="stretch", hide_index=True)
        st.caption("A model only helps if it beats the baseline row. Direction right = how often it got up or down correct.")

        # what the model uses most
        st.subheader("What the model uses most")
        top = importance.head(10).sort_values("importance")
        fig = px.bar(top, x="importance", y="feature", orientation="h")
        fig.update_layout(margin=dict(t=20))
        st.plotly_chart(fig, width="stretch")


# ---- data quality ----
with tab_quality:
    total = clean_rows + len(quarantine)

    c = st.columns(3)
    c[0].metric("Clean rows", format(clean_rows, ","))
    c[1].metric("Quarantined", format(len(quarantine), ","))
    c[2].metric("Share rejected", format(len(quarantine) / max(1, total), ".1%"))
    st.caption("Repeated observations are dropped silently (the first copy wins), so they are in neither number.")

    by_reason = quarantine.groupby("reject_reason").size().reset_index(name="rows").sort_values("rows")
    fig = px.bar(by_reason, x="rows", y="reject_reason", orientation="h", text="rows")
    fig.update_layout(margin=dict(t=20), yaxis_title="", xaxis_title="Rejected rows")
    st.plotly_chart(fig, width="stretch")

    with st.expander("Sample of quarantined rows"):
        st.dataframe(quarantine.sample(min(200, len(quarantine))), width="stretch")


# ---- live news ----
with tab_live:
    try:
        client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"), serverSelectionTimeoutMS=3000)
        db = client["market"]
        windows = list(db.news_15m.find({}, {"_id": 0}))
    except Exception as error:
        st.info("Could not reach mongo: " + str(error))
        windows = []

    if len(windows) == 0:
        st.info("No news yet. Is stream_news.py running?")
    else:
        w = pd.DataFrame(windows)
        w["window_start"] = pd.to_datetime(w["window_start"])

        # keep the last N hours
        hours = st.slider("Last N hours", 1, 48, 6)
        w = w[w["window_start"] >= w["window_start"].max() - pd.Timedelta(hours=hours)]
        w = w.sort_values("window_start")

        # the numbers on top
        articles_per_topic = w.groupby("topic")["articles"].sum().sort_values(ascending=False)
        total_articles = w["articles"].sum()
        average_tone = (w["avg_tone"] * w["articles"]).sum() / total_articles
        age = (pd.Timestamp.now(tz="UTC") - pd.Timestamp(w["updated_at"].max()).tz_localize("UTC")).total_seconds()

        c = st.columns(4)
        c[0].metric("Articles on these topics", format(int(total_articles), ","))
        c[1].metric("Most covered topic", str(articles_per_topic.index[0]).replace("_", " "))
        c[2].metric("Average tone", format(average_tone, "+.2f"), help="below 0 reads negative, above 0 reads positive")
        c[3].metric("Seconds since update", format(age, ",.0f"))

        # articles per 15 minutes
        fig = px.bar(w, x="window_start", y="articles", color="topic")
        fig.update_layout(legend_title_text="", margin=dict(t=20), xaxis_title="")
        st.plotly_chart(fig, width="stretch")

        # tone per 15 minutes
        fig = px.line(w, x="window_start", y="avg_tone", color="topic")
        fig.update_layout(legend_title_text="", margin=dict(t=20), xaxis_title="")
        st.plotly_chart(fig, width="stretch")

        # latest headlines
        st.subheader("Latest headlines")
        headlines = list(db.headlines.find({"title": {"$ne": None}}, {"_id": 0}).sort("published", -1).limit(15))
        if len(headlines) > 0:
            h = pd.DataFrame(headlines)
            h["topics"] = h["topics"].apply(lambda t: ", ".join(t))
            h = h[["published", "topics", "domain", "title", "tone", "url"]]
            st.dataframe(h, width="stretch", hide_index=True, column_config={"url": st.column_config.LinkColumn("link")})

        rejects = db.live_rejects.count_documents({})
        st.caption(str(rejects) + " live records were rejected (missing id or bad time), they are kept in mongo with the reason.")