
"""
VOGUEMIND | Fashion Analytics Platform
Big Data Pipeline: Kafka -> Spark -> HDFS -> Spark ML -> PostgreSQL
"""

import glob
import json
import os
from contextlib import closing

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

# ============================================================
# CONFIGURATION
# ============================================================

PG = {
    "host": os.environ.get("POSTGRES_HOST", "postgres"),
    "port": int(os.environ.get("POSTGRES_PORT", "5432")),
    "dbname": os.environ.get("POSTGRES_DB", "voguemind"),
    "user": os.environ.get("POSTGRES_USER", "voguemind"),
    "password": os.environ.get("POSTGRES_PASSWORD", "voguemind"),
}

RESULTS_DIR = os.environ.get("VOGUEMIND_RESULTS", "/app/results")
REFRESH = os.environ.get("DASHBOARD_REFRESH", "5s")

WINE, SAND, ROSE = "#74384B", "#C7AA86", "#B98787"
SLATE, GREEN = "#6F7C93", "#557B68"
MUTED, GRID = "#858079", "#EEE9E3"

PALETTE = [WINE, SAND, ROSE, SLATE, GREEN, "#3A3540"]
UNKNOWN = ["(inconnu)", "inconnu", "Unknown", "unknown"]

PAGES = [
    "Accueil",
    "Real-Time Intelligence",
    "Sales Intelligence",
    "Machine Learning Performance"
]

st.set_page_config(
    page_title="VogueMind | Analytics",
    page_icon="✦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ============================================================
# HELPERS
# ============================================================

def html(block):
    """Render HTML without Markdown turning it into code blocks."""
    cleaned = "\n".join(
        line.strip() for line in block.splitlines() if line.strip()
    )
    st.markdown(cleaned, unsafe_allow_html=True)


def query(sql):
    """Run a PostgreSQL query, close the connection, return a DataFrame."""
    try:
        with closing(psycopg2.connect(**PG, connect_timeout=5)) as conn:
            conn.set_client_encoding("UTF8")
            return pd.read_sql_query(sql, conn)
    except Exception as exc:
        st.session_state["last_error"] = str(exc)
        return None


def ok(df):
    return df is not None and not df.empty


def fmt(value, digits=0):
    if value is None or pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}".replace(",", " ")


def section(title, subtitle=None):
    block = f'<div class="section-title">{title}</div>'
    if subtitle:
        block += f'<div class="section-subtitle">{subtitle}</div>'
    html(block)


def metrics(items):
    for col, (label, value) in zip(st.columns(len(items)), items):
        col.metric(label, value)


def table(df, **kwargs):
    st.dataframe(df, hide_index=True, use_container_width=True, **kwargs)


# ============================================================
# CHART HELPERS — RESPONSIVE SIZING FIX
# ============================================================

def show_chart(chart, height=300):
    """
    Make every Altair visualisation occupy the available
    width of its Streamlit column.

    The chart uses a fixed, intentional height and responsive width.
    """

    chart = chart.properties(
        width="container",
        height=height,
        autosize=alt.AutoSize(
            type="fit",
            contains="padding",
            resize=True
        )
    ).configure_view(
        strokeOpacity=0
    ).configure(
        padding=5
    )

    st.altair_chart(
        chart,
        use_container_width=True,
        theme=None
    )


def donut(df, value, inner, height, tooltips):
    """
    Responsive donut chart.
    Uses a dynamic category field and a larger radius
    to make the visualisation use its available chart area.
    """

    if not ok(df) or value not in df.columns:
        st.info("Chart data unavailable.")
        return

    category_candidates = [
        "index_group_name",
        "product_group_name",
        "product_type_name",
        "sales_channel_id",
        "tranche_age"
    ]

    category = next(
        (col for col in category_candidates if col in df.columns),
        None
    )

    if category is None:
        st.info("Category information unavailable.")
        return

    chart_df = df.copy()

    chart_df[value] = pd.to_numeric(
        chart_df[value], errors="coerce"
    )

    chart_df = chart_df.dropna(subset=[category, value])
    chart_df = chart_df[chart_df[value] > 0]

    if chart_df.empty:
        st.info("No valid values available for this chart.")
        return

    chart = alt.Chart(chart_df).mark_arc(
        innerRadius=inner,
        outerRadius=height * 0.43,
        cornerRadius=6,
        padAngle=0.03
    ).encode(
        theta=alt.Theta(
            field=value,
            type="quantitative",
            stack=True
        ),
        color=alt.Color(
            field=category,
            type="nominal",
            title=None,
            scale=alt.Scale(range=PALETTE)
        ),
        tooltip=tooltips
    )

    show_chart(chart, height)


def tips(*pairs):
    return [
        alt.Tooltip(field, title=title)
        for field, title in pairs
    ]


def hbar(df, category, color, height, tooltips):
    """
    Responsive horizontal bar chart.
    Handles missing columns, null values and non-numeric sales.
    """

    if not ok(df):
        st.info("Chart data unavailable.")
        return

    if category not in df.columns or "nb_ventes" not in df.columns:
        st.info("Required chart columns are unavailable.")
        return

    chart_df = df.copy()

    chart_df["nb_ventes"] = pd.to_numeric(
        chart_df["nb_ventes"],
        errors="coerce"
    )

    chart_df = chart_df.dropna(
        subset=[category, "nb_ventes"]
    )

    if chart_df.empty:
        st.info("No valid values available for this chart.")
        return

    chart = alt.Chart(chart_df).mark_bar(
        color=color,
        cornerRadiusEnd=7
    ).encode(
        y=alt.Y(
            field=category,
            type="nominal",
            sort="-x",
            title=None,
            axis=alt.Axis(labelLimit=180)
        ),
        x=alt.X(
            "nb_ventes:Q",
            title=None,
            axis=alt.Axis(format="~s")
        ),
        tooltip=tooltips
    )

    show_chart(chart, height)


PRODUCT_COLUMNS = {
    "article_id": "Article ID",
    "prod_name": "Product",
    "product_type_name": "Product Type",
    "colour_group_name": "Color",
    "nb_ventes": st.column_config.NumberColumn(
        "Sales",
        format="%d"
    ),
    "chiffre_affaires": st.column_config.NumberColumn(
        "Revenue",
        format="%.2f"
    ),
}

# ============================================================
# DESIGN SYSTEM
# ============================================================

html("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&family=Playfair+Display:wght@500;600;700&display=swap');

:root {
  --ink:#24232A;
  --muted:#858079;
  --wine:#74384B;
  --wine-deep:#512637;
  --rose:#B98787;
  --sand:#C7AA86;
  --paper:#FFFDF9;
  --canvas:#F2EFEA;
  --line:#E7E0D8;
  --soft:#F8F5F0;
  --shadow:0 5px 20px rgba(49,39,33,.045);
}

html, body, [class*="css"] {
  font-family:'DM Sans',sans-serif;
  color:var(--ink);
}

.stApp {
  background:radial-gradient(ellipse at 95% 0%,rgba(199,170,134,.10),transparent 30%),var(--canvas);
}

header[data-testid="stHeader"] {
  background:rgba(242,239,234,.88);
  backdrop-filter:blur(12px);
}

.block-container {
  max-width:1450px;
  padding:1.8rem 2.5rem 3rem;
}

div[data-testid="stMainBlockContainer"] div[data-testid="stVerticalBlock"] {
  gap:.85rem;
}

section[data-testid="stSidebar"],
section[data-testid="stSidebar"] > div {
  background:linear-gradient(180deg,#29252B,#1D1B20);
}

section[data-testid="stSidebar"] * {
  color:#FFF;
}

section[data-testid="stSidebar"] hr {
  margin:1rem 0;
  border-color:rgba(255,255,255,.12);
}

section[data-testid="stSidebar"] [data-testid="stWidgetLabel"] {
  display:none;
}

section[data-testid="stSidebar"] div[role="radiogroup"] {
  gap:6px;
}

section[data-testid="stSidebar"] div[role="radiogroup"] label {
  width:100%;
  min-height:43px;
  padding:9px 13px;
  border:1px solid transparent;
  border-radius:12px;
  transition:all .2s;
}

section[data-testid="stSidebar"] div[role="radiogroup"] label:hover {
  background:rgba(255,255,255,.07);
  transform:translateX(3px);
}

section[data-testid="stSidebar"] div[role="radiogroup"] label:has(input:checked) {
  background:linear-gradient(100deg,rgba(116,56,75,.6),rgba(116,56,75,.2));
  box-shadow:inset 3px 0 0 var(--sand);
}

section[data-testid="stSidebar"] div[role="radiogroup"] label p {
  font-size:12px;
  font-weight:600;
}

div[data-testid="stMarkdownContainer"] {
  margin-bottom:0 !important;
}

.hero {
  position:relative;
  overflow:hidden;
  padding:32px 38px;
  margin-bottom:20px;
  border-radius:20px;
  color:white;
  background:radial-gradient(circle at 84% 20%,rgba(199,170,134,.26),transparent 24%),linear-gradient(112deg,#28252B,#382A31 58%,#5A3443);
  box-shadow:0 16px 38px rgba(41,32,37,.14);
}

.hero:after {
  content:"V";
  position:absolute;
  right:6%;
  top:-55px;
  font:240px/1 'Playfair Display',serif;
  color:rgba(255,255,255,.045);
  pointer-events:none;
}

.hero-label {
  color:#D8BDA2;
  font-size:10px;
  letter-spacing:3.5px;
  font-weight:700;
}

.hero-title {
  font:700 40px/1.1 'Playfair Display',serif;
  margin:9px 0 7px;
  color:white;
}

.hero-subtitle {
  color:#E1DAD5;
  font-size:13px;
}

.hero-tag {
  display:inline-block;
  margin-top:15px;
  padding:7px 15px;
  border-radius:30px;
  border:1px solid rgba(216,189,162,.32);
  color:#E5CDB5;
  font-size:10px;
  letter-spacing:1.5px;
}

.section-title {
  font:600 19px/1.3 'Playfair Display',serif;
  color:#302A2D;
  margin:3px 0 2px;
}

.section-subtitle {
  color:#898178;
  font-size:11px;
  margin:0 0 7px;
}

div[data-testid="stMetric"] {
  min-width:0;
  padding:14px 15px 12px 18px;
  background:var(--paper);
  border:1px solid var(--line);
  border-left:4px solid var(--sand);
  border-radius:16px;
  box-shadow:var(--shadow);
}

div[data-testid="stMetricLabel"] {
  color:#817970;
  font-weight:700;
  letter-spacing:.8px;
  text-transform:uppercase;
}

div[data-testid="stMetricValue"] {
  color:#302A2D;
  font-size:22px;
  font-weight:800;
  overflow-wrap:anywhere;
}

div[class*="st-key-card_"] {
  box-sizing:border-box;
  min-width:0;
  padding:17px 18px 15px;
  background:var(--paper);
  border:1px solid var(--line);
  border-radius:18px;
  box-shadow:var(--shadow);
}

div[class*="st-key-card_"] div[data-testid="stMetric"] {
  background:var(--soft);
  box-shadow:none;
}

.vega-embed {
  width:100%;
  background:transparent !important;
}

.vega-embed details,
.vega-embed .vega-actions,
div[data-testid="stElementToolbar"] {
  display:none !important;
}

div[data-testid="stDataFrame"] {
  border:1px solid var(--line);
  border-radius:14px;
  overflow:hidden;
}

div[data-testid="stAlert"] {
  border:1px solid #E7DCD0;
  border-radius:13px;
  background:#FBF7F1;
}

.callout {
  background:var(--soft);
  border-left:4px solid var(--wine);
  border-radius:12px;
  padding:12px 15px;
  margin:3px 0 12px;
  font-size:12px;
  line-height:1.6;
}

.tech-badge {
  display:inline-flex;
  gap:10px;
  align-items:center;
  margin-bottom:12px;
  padding:7px 15px;
  border-radius:30px;
  background:#29252B;
  color:#E7D0BC;
  font-size:12px;
  font-weight:600;
}

.tech-badge small {
  color:var(--sand);
  font-size:9px;
  letter-spacing:2px;
}

.param-grid {
  display:flex;
  flex-wrap:wrap;
  gap:10px;
}

.param-chip {
  min-width:145px;
  padding:10px 14px;
  background:var(--soft);
  border:1px solid #EEE7DE;
  border-radius:13px;
}

.param-name {
  display:block;
  color:var(--muted);
  font-size:10px;
  font-weight:700;
  text-transform:uppercase;
}

.param-value {
  display:block;
  color:var(--wine);
  font-size:18px;
  font-weight:800;
}

.cm-grid {
  display:grid;
  grid-template-columns:125px minmax(0,1fr) minmax(0,1fr);
  gap:8px;
}

.cm-head, .cm-side {
  color:var(--muted);
  font-size:9px;
  font-weight:700;
  text-transform:uppercase;
}

.cm-head {
  text-align:center;
  padding:5px;
}

.cm-side {
  display:flex;
  align-items:center;
}

.cm-cell {
  padding:12px 5px;
  border-radius:13px;
  text-align:center;
}

.cm-good {
  background:#E8F1EB;
  border:1px solid #CDE1D4;
}

.cm-bad {
  background:#F8EAEC;
  border:1px solid #EBCDD3;
}

.cm-label {
  color:var(--muted);
  font-size:10px;
  font-weight:700;
}

.cm-num {
  font-size:21px;
  font-weight:800;
  overflow-wrap:anywhere;
}

.footer {
  text-align:center;
  color:#938A80;
  font-size:10px;
  letter-spacing:1.5px;
  line-height:2;
  padding:22px 0 5px;
}

@media (max-width:600px) {
  .block-container {
    padding:1rem .7rem 2rem;
  }

  .hero {
    padding:22px 18px;
  }

  .hero-title {
    font-size:28px;
  }

  .cm-grid {
    grid-template-columns:90px minmax(0,1fr) minmax(0,1fr);
    gap:5px;
  }
}
</style>
""")

# ============================================================
# SIDEBAR AND HEADER
# ============================================================

MENU = "font-size:11px;letter-spacing:2px;color:#D8B99A;font-weight:700;"

with st.sidebar:
    html("""
    <div style="padding:10px 5px 16px;">
    <div style="font-size:11px;letter-spacing:3px;font-weight:700;">VOGUEMIND</div>
    <div style="font:700 26px 'Playfair Display',Georgia,serif;">Analytics</div>
    <div style="font-size:11px;">Fashion Data Intelligence</div>
    </div>
    """)

    st.markdown("---")
    html(f'<p style="{MENU}">MAIN MENU</p>')

    page = st.radio(
        "Navigation",
        PAGES,
        key="navigation",
        label_visibility="collapsed"
    )

    st.markdown("---")
    html(f'<p style="{MENU}">DATA INFRASTRUCTURE</p>')

    html("""
    <div style="font-size:12px;line-height:2.4;">
    ● Kafka — Ingestion<br>
    ● HDFS — Storage<br>
    ● Apache Spark — Processing<br>
    ● Spark ML — Prediction<br>
    ● PostgreSQL — Database
    </div>
    """)

    st.markdown("---")
    html('<div style="font-size:11px;">VogueMind<br>Big Data Analytics Project · v2</div>')

html("""
<div class="hero">
<div class="hero-label">FASHION INTELLIGENCE PLATFORM</div>
<div class="hero-title">VogueMind</div>
<div class="hero-subtitle">Transforming fashion transactions into actionable insights.</div>
<div class="hero-tag">BIG DATA ANALYTICS &nbsp; | &nbsp; REAL-TIME INTELLIGENCE</div>
</div>
""")

# ============================================================
# PAGE 1 — ACCUEIL
# ============================================================

def page_home():

    section(
        "Executive Overview",
        "A consolidated view of historical fashion transactions."
    )

    kpi = query("SELECT * FROM ind_kpi_global")

    if ok(kpi):
        k = kpi.iloc[0]

        metrics([
            ("Transactions", fmt(k.get("nb_transactions"))),
            ("Unique Customers", fmt(k.get("nb_clients"))),
            ("Articles Sold", fmt(k.get("nb_articles"))),
            ("Average Basket", fmt(k.get("panier_moyen"), 4)),
            ("Items / Basket", fmt(k.get("articles_par_panier"), 2)),
        ])

        st.caption(
            f"Historical period: {k.get('premiere_date')} → "
            f"{k.get('derniere_date')}"
        )

    else:
        st.info(
            "Historical indicators are not available. Check whether the "
            "indicator tables have been populated."
        )

    left, right = st.columns([1.6, 1], gap="medium")

    with left, st.container(key="card_home_sales"):

        section("Sales Evolution", "Daily transaction volume")

        days = query(
            "SELECT t_dat, nb_ventes "
            "FROM ind_ventes_par_jour ORDER BY t_dat"
        )

        if ok(days):

            days["t_dat"] = pd.to_datetime(
                days["t_dat"], errors="coerce"
            )

            days["nb_ventes"] = pd.to_numeric(
                days["nb_ventes"], errors="coerce"
            )

            days = days.dropna(
                subset=["t_dat", "nb_ventes"]
            )

            chart = alt.Chart(days).mark_area(
                color=WINE,
                opacity=0.14,
                interpolate="monotone",
                line={"color": WINE, "strokeWidth": 2.5}
            ).encode(
                x=alt.X("t_dat:T", title=None),
                y=alt.Y(
                    "nb_ventes:Q",
                    title=None,
                    axis=alt.Axis(format="~s")
                ),
                tooltip=tips(
                    ("t_dat:T", "Date"),
                    ("nb_ventes:Q", "Transactions")
                )
            )

            show_chart(chart, 220)

        else:
            st.info("Daily sales data unavailable.")

    with right, st.container(key="card_home_revenue"):

        section("Revenue Distribution", "By product division")

        rayon = query(
            "SELECT index_group_name, part_ca_pct "
            "FROM ind_ventes_par_rayon ORDER BY part_ca_pct DESC"
        )

        if ok(rayon):
            donut(
                rayon,
                "part_ca_pct",
                55,
                240,
                tips(
                    ("index_group_name:N", "Division"),
                    ("part_ca_pct:Q", "Revenue share")
                )
            )
        else:
            st.info("Division data unavailable.")

    section(
        "Best-Selling Products",
        "Top 10 products by transaction volume"
    )

    top = query(
        "SELECT article_id, prod_name, product_type_name, "
        "colour_group_name, nb_ventes FROM ind_top_articles "
        "ORDER BY nb_ventes DESC LIMIT 10"
    )

    if ok(top):
        table(top, column_config=PRODUCT_COLUMNS)
    else:
        st.info("Product information unavailable.")

# ============================================================
# PAGE 2 — REAL-TIME INTELLIGENCE
# ============================================================

@st.fragment(run_every=REFRESH)
def live_dashboard():

    stats = query("""
        SELECT COUNT(*) AS n,
               COALESCE(SUM(prediction), 0) AS n_pos,
               AVG(proba_rachat) AS p_moy,
               AVG(EXTRACT(EPOCH FROM scored_at - ingestion_ts)) AS latence,
               MAX(scored_at) AS derniere,
               MAX(model_version) AS version
        FROM predictions
    """)

    if not ok(stats) or int(stats["n"].iloc[0]) == 0:
        st.info(
            "No predictions received yet. Start predict_stream.py and "
            "the Kafka producer."
        )
        return

    s = stats.iloc[0]

    latency = (
        f"{s['latence']:.2f} s"
        if pd.notna(s["latence"])
        else "—"
    )

    metrics([
        ("Scored Transactions", fmt(s["n"])),
        ("Predicted Repurchases", f"{100 * s['n_pos'] / s['n']:.1f}%"),
        ("Average Probability", fmt(s["p_moy"], 3)),
        ("Average Latency", latency),
    ])

    st.caption(
        f"Last prediction: {s['derniere']} UTC | Model: {s['version']}"
    )

    left, right = st.columns(2, gap="medium")

    with left, st.container(key="card_rt_throughput"):

        section(
            "Transaction Throughput",
            "Transactions scored per minute"
        )

        per_min = query("""
            SELECT date_trunc('minute', scored_at) AS minute,
                   COUNT(*) AS transactions
            FROM predictions
            GROUP BY 1
            ORDER BY 1 DESC
            LIMIT 60
        """)

        if ok(per_min):

            per_min["minute"] = pd.to_datetime(
                per_min["minute"], errors="coerce"
            )

            chart = alt.Chart(per_min).mark_bar(
                color=WINE,
                cornerRadiusTopLeft=5,
                cornerRadiusTopRight=5
            ).encode(
                x=alt.X("minute:T", title=None),
                y=alt.Y("transactions:Q", title=None),
                tooltip=tips(
                    ("minute:T", "Minute"),
                    ("transactions:Q", "Transactions")
                )
            )

            show_chart(chart, 210)

        else:
            st.info("No throughput data available.")

    with right, st.container(key="card_rt_probability"):

        section(
            "Repurchase Probability",
            "Distribution of prediction scores"
        )

        hist = query("""
            SELECT proba_rachat
            FROM predictions
            ORDER BY scored_at DESC
            LIMIT 5000
        """)

        if ok(hist):

            hist["proba_rachat"] = pd.to_numeric(
                hist["proba_rachat"], errors="coerce"
            )

            hist = hist.dropna(
                subset=["proba_rachat"]
            )

            chart = alt.Chart(hist).mark_bar(
                color=SLATE,
                binSpacing=3
            ).encode(
                x=alt.X(
                    "proba_rachat:Q",
                    bin=alt.Bin(step=0.1),
                    title="Probability"
                ),
                y=alt.Y(
                    "count():Q",
                    title=None
                ),
                tooltip=[
                    alt.Tooltip(
                        "count():Q",
                        title="Transactions"
                    )
                ]
            )

            show_chart(chart, 210)

        else:
            st.info("No probability data available.")

    with st.container(key="card_rt_latest"):

        section(
            "Latest Predictions",
            "Most recently scored transactions"
        )

        last = query("""
            SELECT scored_at, transaction_id, LEFT(customer_id, 12) AS client,
                   article_id, t_dat,
                   ROUND(proba_rachat::numeric, 3) AS proba, prediction
            FROM predictions
            ORDER BY scored_at DESC, transaction_id
            LIMIT 15
        """)

        if ok(last):

            last["client"] = last["client"].astype(str) + "..."

            last["prediction"] = last["prediction"].map({
                1: "YES",
                0: "NO"
            })

            table(last.rename(columns={
                "scored_at": "Scored At",
                "transaction_id": "Transaction ID",
                "client": "Customer",
                "article_id": "Article ID",
                "t_dat": "Purchase Date",
                "proba": "Repurchase Probability",
                "prediction": "Predicted Repurchase",
            }))

        else:
            st.info("No recent predictions available.")


def page_realtime():

    section(
        "Real-Time Intelligence",
        "Monitor incoming transactions and customer repurchase predictions."
    )

    live_dashboard()

# ============================================================
# PAGE 3 — SALES INTELLIGENCE
# ============================================================

def known(df, column):
    """Drop unclassified rows; None if the data or column is missing."""

    if not ok(df) or column not in df.columns:
        return None

    return df[
        ~df[column].fillna("inconnu").isin(UNKNOWN)
    ].copy()


def page_sales():

    section(
        "Sales Intelligence",
        "Explore customer behavior, products and fashion categories."
    )

    left, right = st.columns(2, gap="medium")

    with left, st.container(key="card_sales_categories"):

        section(
            "Product Categories",
            "Transaction volume by category"
        )

        cat = known(
            query("SELECT * FROM ind_ventes_par_categorie"),
            "product_group_name"
        )

        if ok(cat):

            hbar(
                cat,
                "product_group_name",
                WINE,
                240,
                tips(
                    ("product_group_name:N", "Category"),
                    ("nb_ventes:Q", "Sales"),
                    ("part_ca_pct:Q", "Revenue share")
                )
            )

            st.caption(
                "Unknown and unreferenced product categories are "
                "excluded from this chart."
            )

        else:
            st.info("Category information unavailable.")

    with right, st.container(key="card_sales_division"):

        section(
            "Sales by Division",
            "Revenue contribution"
        )

        rayon = known(
            query("SELECT * FROM ind_ventes_par_rayon"),
            "index_group_name"
        )

        if ok(rayon):

            donut(
                rayon,
                "chiffre_affaires",
                60,
                260,
                tips(
                    ("index_group_name:N", "Division"),
                    ("chiffre_affaires:Q", "Revenue"),
                    ("part_ca_pct:Q", "Revenue share")
                )
            )

        else:
            st.info("Division data unavailable.")

    with st.container(key="card_sales_age"):

        section(
            "Customer Demographics",
            "Sales distribution by age group"
        )

        age = known(
            query(
                "SELECT tranche_age, nb_ventes, nb_clients, "
                "chiffre_affaires FROM ind_ventes_par_age"
            ),
            "tranche_age"
        )

        if ok(age):

            age["nb_ventes"] = pd.to_numeric(
                age["nb_ventes"], errors="coerce"
            )

            age = age.dropna(
                subset=["nb_ventes"]
            )

            chart = alt.Chart(age).mark_bar(
                color=SAND,
                cornerRadiusTopLeft=7,
                cornerRadiusTopRight=7
            ).encode(
                x=alt.X("tranche_age:N", title=None),
                y=alt.Y(
                    "nb_ventes:Q",
                    title=None,
                    axis=alt.Axis(format="~s")
                ),
                tooltip=tips(
                    ("tranche_age:N", "Age group"),
                    ("nb_ventes:Q", "Sales"),
                    ("nb_clients:Q", "Customers"),
                    ("chiffre_affaires:Q", "Revenue")
                )
            )

            show_chart(chart, 210)

        else:
            st.info("Customer demographic data unavailable.")

    with st.container(key="card_sales_channel"):

        section(
            "Sales Channel Analysis",
            "Distribution across sales channels"
        )

        channel = query(
            "SELECT * FROM ind_ventes_par_canal"
        )

        if ok(channel):

            channel["sales_channel_id"] = (
                "Channel " + channel["sales_channel_id"].astype(str)
            )

            hbar(
                channel,
                "sales_channel_id",
                SLATE,
                140,
                tips(
                    ("sales_channel_id:N", "Channel"),
                    ("nb_ventes:Q", "Sales"),
                    ("chiffre_affaires:Q", "Revenue"),
                    ("part_ventes_pct:Q", "Sales share")
                )
            )

        else:
            st.info("Sales channel data unavailable.")

    with st.container(key="card_sales_products"):

        section(
            "Product Performance",
            "Best-performing fashion articles"
        )

        top = query("""
            SELECT article_id, prod_name, product_type_name,
                   colour_group_name, nb_ventes, chiffre_affaires
            FROM ind_top_articles
            ORDER BY nb_ventes DESC
            LIMIT 20
        """)

        if ok(top):
            table(top, column_config=PRODUCT_COLUMNS)

        else:
            st.info(
                "Product performance information unavailable. "
                "Check the ind_top_articles table."
            )

# ============================================================
# PAGE 4 — MACHINE LEARNING PERFORMANCE
# ============================================================

def metric_table(rows):

    df = pd.DataFrame([
        {
            "Model": name,
            "Precision": v["precision"],
            "Recall": v["recall"],
            "F1 Score": v["f1"],
            "AUC": v.get("auc")
        }
        for name, v in rows
    ])

    table(
        df,
        column_config={
            c: st.column_config.NumberColumn(format="%.3f")
            for c in ["Precision", "Recall", "F1 Score", "AUC"]
        }
    )


def show_report(rep):

    d, t, m = rep["data"], rep["tuning"], rep["test"]["model"]

    with st.container(key="card_ml_objective"):

        section("Prediction Objective")

        html(f"""
        <div class="callout">
        <b>Business question:</b> Will a customer purchase
        again within the next <b>{d['horizon_days']} days</b>?<br>
        The model uses customer behavior from the preceding
        <b>{d['lookback_days']} days</b>.
        </div>
        """)

        metrics([
            ("Training Rows", fmt(d["train_rows"])),
            ("Test Rows", fmt(d["test_rows"])),
            (
                "Training Repurchase Rate",
                f"{100 * d['train_pos_rate']:.1f}%"
            ),
        ])

        st.caption(
            f"History: {d['history_start']} → {d['history_end']} "
            f"| Test cutoff: {d['test_cutoff']}"
        )

    with st.container(key="card_ml_validation"):

        section(
            "Model Comparison",
            "Validation performance across three techniques."
        )

        metric_table(
            [
                (
                    "Baseline: purchase within 7 days",
                    rep["validation"]["reference"]
                )
            ]
            + list(rep["validation"]["techniques"].items())
        )

    with st.container(key="card_ml_tuning"):

        section(
            "Hyperparameter Optimization",
            "Best configuration found during tuning."
        )

        chips = "".join(
            f'<div class="param-chip">'
            f'<span class="param-name">{n}</span>'
            f'<span class="param-value">{v}</span>'
            f'</div>'
            for n, v in t["best_params"].items()
        )

        html(f"""
        <div class="tech-badge">
        <small>SELECTED TECHNIQUE</small>
        {t['technique']}
        </div>
        <div class="param-grid">{chips}</div>
        """)

    with st.container(key="card_ml_final"):

        section(
            "Final Model Evaluation",
            "Performance on the independent test dataset."
        )

        metrics([
            (label, fmt(m.get(key), 3))
            for label, key in [
                ("Precision", "precision"),
                ("Recall", "recall"),
                ("F1 Score", "f1"),
                ("AUC", "auc")
            ]
        ])

        metric_table([
            ("Baseline", rep["test"]["reference"]),
            (f"{t['technique']} (tuned)", m)
        ])

    with st.container(key="card_ml_confusion"):

        section(
            "Confusion Matrix",
            "Actual versus predicted outcomes"
        )

        def cell(label, style):
            return (
                f'<div class="cm-cell cm-{style}">'
                f'<div class="cm-label">{label.upper()}</div>'
                f'<div class="cm-num">{fmt(m[label])}</div>'
                f'</div>'
            )

        html(f"""
        <div class="cm-grid">
        <div></div>
        <div class="cm-head">Predicted: Repurchase</div>
        <div class="cm-head">Predicted: No Repurchase</div>
        <div class="cm-side">Actual: Repurchase</div>
        {cell('tp', 'good')}{cell('fn', 'bad')}
        <div class="cm-side">Actual: No Repurchase</div>
        {cell('fp', 'bad')}{cell('tn', 'good')}
        </div>
        """)

        st.caption(
            "TP: correctly predicted repurchase. FP: predicted repurchase "
            "but none occurred. FN: missed repurchase. TN: correctly "
            "predicted no repurchase."
        )


def page_ml():

    section(
        "Machine Learning Performance",
        "Evaluation of the customer repurchase prediction model."
    )

    files = sorted(
        glob.glob(
            os.path.join(RESULTS_DIR, "ml_metrics_*.json")
        ),
        key=os.path.getmtime
    )

    if not files:
        st.info(
            "No model evaluation report found. Run batch/train_model.py first."
        )
        return

    try:
        with open(files[-1], encoding="utf-8") as f:
            show_report(json.load(f))

    except (KeyError, ValueError, TypeError, OSError) as exc:
        st.error(
            f"Unable to read the model evaluation report: {exc}"
        )

# ============================================================
# ROUTING AND FOOTER
# ============================================================

{
    "Accueil": page_home,
    "Real-Time Intelligence": page_realtime,
    "Sales Intelligence": page_sales,
    "Machine Learning Performance": page_ml,
}[page]()

st.markdown("---")

html("""
<div class="footer">
VOGUEMIND &nbsp; | &nbsp; FASHION ANALYTICS PLATFORM<br>
Powered by Apache Kafka · Apache Spark · HDFS · Spark ML · PostgreSQL
</div>
""")
