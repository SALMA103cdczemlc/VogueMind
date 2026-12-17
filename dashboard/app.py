"""
VOGUEMIND | Fashion Analytics Platform
Big Data Pipeline: Kafka -> Spark -> HDFS -> Spark ML -> PostgreSQL
"""

import glob
import json
import os
import textwrap

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st


# ============================================================
# 1. CONFIGURATION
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

NAVY = "#17243A"
BURGUNDY = "#A52A50"
GOLD = "#C49A6C"
BG = "#F5F6F8"
MUTED = "#778397"

PAGES = [
    "Accueil",
    "Real-Time Intelligence",
    "Sales Intelligence",
    "Machine Learning Performance",
]

st.set_page_config(
    page_title="VogueMind | Analytics",
    page_icon="✦",
    layout="wide",
    initial_sidebar_state="expanded",
)


# ============================================================
# 2. HELPERS
# ============================================================

def html(block: str):
    """
    Render raw HTML/CSS without Markdown turning it into a code block.
    Markdown treats lines indented by 4+ spaces (or blocks with blank
    lines) as code, so we strip indentation and blank lines first.
    """
    cleaned = "\n".join(
        line.strip()
        for line in textwrap.dedent(block).splitlines()
        if line.strip()
    )
    st.markdown(cleaned, unsafe_allow_html=True)


# ============================================================
# 3. CUSTOM CSS
# ============================================================

html("""
<style>

@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&family=Playfair+Display:wght@600;700&display=swap');

html, body, [class*="css"] {
    font-family: 'DM Sans', sans-serif;
}

.stApp {
    background: #F5F6F8;
}

header[data-testid="stHeader"] {
    background: transparent;
}

.block-container {
    padding: 2rem 3rem 3rem 3rem;
    max-width: 1600px;
}

/* SIDEBAR */

section[data-testid="stSidebar"] {
    background: #17243A;
}

section[data-testid="stSidebar"] > div {
    background: #17243A;
}

section[data-testid="stSidebar"] * {
    color: #FFFFFF;
}

section[data-testid="stSidebar"] hr {
    border-color: #293B54;
}

/* Navigation labels */

section[data-testid="stSidebar"] [data-testid="stRadio"] {
    width: 100%;
}

/* remove the hidden widget label that created the empty space */
section[data-testid="stSidebar"] [data-testid="stRadio"] [data-testid="stWidgetLabel"] {
    display: none;
}

section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] {
    gap: 4px;
}

section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label {
    display: flex;
    align-items: center;
    padding: 10px 12px;
    border-radius: 8px;
    font-size: 13px;
    font-weight: 600;
    width: 100%;
    cursor: pointer;
    transition: background 0.25s ease, transform 0.25s ease;
}

section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:hover {
    background: #293B54;
    transform: translateX(3px);
}

section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:has(input:checked) {
    background: #293B54;
}

/* tighter spacing between sidebar elements */
section[data-testid="stSidebar"] div[data-testid="stVerticalBlock"] {
    gap: 0.5rem;
}

section[data-testid="stSidebar"] [data-testid="stRadio"] label p {
    color: white !important;
    font-size: 13px !important;
}

/* HERO */

.hero {
    background: #17243A;
    padding: 35px 40px;
    border-radius: 16px;
    margin-bottom: 25px;
    color: white;
    position: relative;
    overflow: hidden;
}

.hero-label {
    color: #D8B99A;
    font-size: 11px;
    letter-spacing: 3px;
    font-weight: 700;
    text-transform: uppercase;
}

.hero-title {
    font-family: 'Playfair Display', serif;
    font-size: 43px;
    font-weight: 700;
    margin: 8px 0;
    color: white;
}

.hero-subtitle {
    color: #D5DCE7;
    font-size: 14px;
}

.hero-tag {
    display: inline-block;
    margin-top: 17px;
    background: #293B54;
    border: 1px solid #53647A;
    color: #E7D0BC;
    border-radius: 30px;
    padding: 7px 14px;
    font-size: 11px;
}

/* SECTION TITLES */

.section-title {
    font-family: 'Playfair Display', serif;
    font-size: 25px;
    color: #17243A;
    font-weight: 700;
    margin: 15px 0 5px 0;
}

.section-subtitle {
    color: #778397;
    font-size: 12px;
    margin-bottom: 18px;
}

/* KPI CARDS */

div[data-testid="stMetric"] {
    background: white;
    border: 1px solid #E7EAF0;
    border-radius: 12px;
    padding: 20px 18px;
    box-shadow: 0 3px 12px rgba(23,36,58,0.035);
}

div[data-testid="stMetricLabel"] {
    color: #778397;
    font-size: 12px;
    font-weight: 600;
}

div[data-testid="stMetricValue"] {
    color: #17243A;
    font-size: 26px;
    font-weight: 800;
}

/* CHART CARDS (containers created with key="card_...") */

div[class*="st-key-card"] {
    background: white;
    border: 1px solid #E7EAF0;
    border-radius: 12px;
    padding: 12px;
}

/* DATAFRAMES */

div[data-testid="stDataFrame"] {
    border: 1px solid #E7EAF0;
    border-radius: 10px;
}

/* BUTTONS */

.stButton button {
    background: #A52A50;
    color: white;
    border: none;
    border-radius: 8px;
    font-weight: 600;
}

.stButton button:hover {
    background: #81203D;
    color: white;
}

/* FOOTER */

.footer {
    text-align: center;
    color: #8B95A5;
    font-size: 11px;
    padding: 30px 0 5px 0;
}


/* ============================================================
   VOGUEMIND — EDITORIAL LUXURY DESIGN SYSTEM
   ============================================================ */
:root {
    --vm-ink: #202632;
    --vm-ink-soft: #343B47;
    --vm-wine: #7D3C50;
    --vm-wine-deep: #653044;
    --vm-champagne: #B69A78;
    --vm-ivory: #F7F5F1;
    --vm-paper: #FFFEFC;
    --vm-line: #EAE5DE;
    --vm-muted: #817D78;
}
html, body, [class*="css"] {
    font-family: 'DM Sans', sans-serif;
    color: var(--vm-ink);
}
.stApp {
    background:
      radial-gradient(ellipse at 92% 0%, rgba(182,154,120,.075), transparent 29%),
      var(--vm-ivory);
}
header[data-testid="stHeader"] {
    background: rgba(247,245,241,.82);
    backdrop-filter: blur(12px);
}
.block-container {
    max-width: 1480px;
    padding: 2.15rem 3.15rem 3.5rem;
}
[data-testid="stMainBlockContainer"] {
    gap: 1.25rem;
}
/* Sidebar */
section[data-testid="stSidebar"],
section[data-testid="stSidebar"] > div {
    background: linear-gradient(165deg, #202632 0%, #171D27 100%);
}
section[data-testid="stSidebar"] {
    border-right: 1px solid rgba(255,255,255,.07);
}
section[data-testid="stSidebar"] > div {
    padding: 1.25rem 1rem 1.5rem;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] {
    gap: 7px;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label {
    min-height: 43px;
    padding: 10px 13px;
    border: 1px solid transparent;
    border-radius: 9px;
    color: #E8E4DF;
    transition: background .2s ease, border-color .2s ease, transform .2s ease;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:hover {
    background: rgba(255,255,255,.065);
    border-color: rgba(255,255,255,.08);
    transform: translateX(2px);
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:has(input:checked) {
    background: rgba(125,60,80,.38);
    border-color: rgba(214,177,159,.22);
    box-shadow: inset 3px 0 0 #C5A17F;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] label p {
    color: #F4F0EA !important;
    font-size: 12.5px !important;
    letter-spacing: .1px;
}
section[data-testid="stSidebar"] hr {
    margin: 1.15rem 0;
    border-color: rgba(255,255,255,.11);
}
/* Hero */
.hero {
    min-height: 222px;
    padding: 38px 44px 34px;
    border: 1px solid rgba(255,255,255,.08);
    border-radius: 17px;
    margin: 0 0 31px;
    background:
      radial-gradient(ellipse at 88% 18%, rgba(182,154,120,.22), transparent 34%),
      linear-gradient(115deg, #202632 0%, #2B303B 58%, #49313D 100%);
    box-shadow: 0 15px 38px rgba(32,38,50,.12);
}
.hero:after {
    content: "V";
    position: absolute;
    right: 7%;
    top: -56px;
    font-family: 'Playfair Display', serif;
    font-size: 285px;
    line-height: 1;
    color: rgba(255,255,255,.035);
    pointer-events: none;
}
.hero-label {
    color: #D5B99A;
    font-size: 10px;
    letter-spacing: 3.3px;
    font-weight: 700;
}
.hero-title {
    font-size: clamp(38px, 4vw, 52px);
    letter-spacing: -.8px;
    line-height: 1.12;
    margin: 11px 0 9px;
}
.hero-subtitle {
    color: #D9D7D4;
    font-size: 13px;
    letter-spacing: .15px;
}
.hero-tag {
    margin-top: 20px;
    padding: 7px 12px;
    border-radius: 5px;
    background: rgba(255,255,255,.055);
    border: 1px solid rgba(214,185,154,.32);
    color: #E1CBB4;
    font-size: 9px;
    letter-spacing: 1.5px;
}
/* Section hierarchy */
.section-title {
    color: var(--vm-ink);
    font-family: 'Playfair Display', serif;
    font-size: 23px;
    font-weight: 600;
    letter-spacing: -.25px;
    line-height: 1.25;
    margin: 9px 0 5px;
}
.section-subtitle {
    color: var(--vm-muted);
    font-size: 11.5px;
    line-height: 1.55;
    margin: 0 0 17px;
}
/* KPI tiles */
div[data-testid="stMetric"] {
    min-height: 112px;
    padding: 18px 19px 16px;
    background: var(--vm-paper);
    border: 1px solid var(--vm-line);
    border-radius: 11px;
    box-shadow: 0 4px 15px rgba(39,34,29,.025);
    transition: transform .2s ease, box-shadow .2s ease, border-color .2s ease;
}
div[data-testid="stMetric"]:hover {
    transform: translateY(-2px);
    border-color: #D9CBBE;
    box-shadow: 0 9px 22px rgba(39,34,29,.055);
}
div[data-testid="stMetricLabel"] {
    color: #817B75;
    font-size: 10.5px;
    font-weight: 600;
    letter-spacing: .45px;
    text-transform: uppercase;
}
div[data-testid="stMetricValue"] {
    color: var(--vm-ink);
    font-size: clamp(21px, 2vw, 27px);
    font-weight: 700;
    letter-spacing: -.7px;
    padding-top: 7px;
}
div[data-testid="stMetricDelta"] {
    font-size: 10px;
}
/* Chart panels */
div[class*="st-key-card"] {
    height: 100%;
    padding: 17px 19px 12px;
    background: var(--vm-paper);
    border: 1px solid var(--vm-line);
    border-radius: 12px;
    box-shadow: 0 5px 18px rgba(39,34,29,.025);
}
div[class*="st-key-card"] .section-title {
    font-size: 20px;
}
div[data-testid="stAltairChart"] {
    border-radius: 8px;
    overflow: hidden;
}
div[data-testid="stAltairChart"] svg {
    background: transparent;
}
/* Tables */
div[data-testid="stDataFrame"] {
    background: var(--vm-paper);
    border: 1px solid var(--vm-line);
    border-radius: 10px;
    overflow: hidden;
}
div[data-testid="stDataFrame"] [role="grid"] {
    font-size: 11px;
}
div[data-testid="stDataFrame"] [role="columnheader"] {
    background: #F3EFE9;
    color: #615B55;
    font-weight: 700;
}
div[data-testid="stCaptionContainer"] p,
.stCaption {
    color: #89837C;
    font-size: 10.5px;
}
/* Alerts and separators */
div[data-testid="stAlert"] {
    border-radius: 9px;
    border: 1px solid #E8DED3;
    background: #FBF8F3;
}
hr {
    border-color: #E9E3DB;
    margin: 1.35rem 0;
}
.stMarkdown p {
    line-height: 1.65;
    color: #5D5A56;
}
/* Buttons */
.stButton button {
    background: var(--vm-wine);
    color: #fff;
    border: 1px solid var(--vm-wine);
    border-radius: 7px;
    padding: .48rem 1rem;
    font-weight: 600;
    transition: all .18s ease;
}
.stButton button:hover {
    background: var(--vm-wine-deep);
    border-color: var(--vm-wine-deep);
    color: #fff;
    transform: translateY(-1px);
}
/* Footer */
.footer {
    color: #969087;
    font-size: 9px;
    letter-spacing: 1.25px;
    line-height: 2;
    padding: 26px 0 5px;
}
/* Responsive */
@media (max-width: 900px) {
    .block-container { padding: 1.25rem 1.1rem 2rem; }
    .hero { padding: 29px 25px; min-height: 195px; }
    .hero:after { right: 1%; font-size: 210px; }
    .hero-title { font-size: 38px; }
}
@media (prefers-reduced-motion: reduce) {
    *, *:before, *:after { transition: none !important; }
}

</style>
""")



# ============================================================
# VOGUEMIND — SIGNATURE EDITORIAL REDESIGN
# Presentation-only overrides. Data, SQL, navigation and ML logic
# remain unchanged.
# ============================================================
html("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700;800&family=Playfair+Display:wght@500;600;700&display=swap');

:root {
  --ink:#24232A; --muted:#858079; --wine:#74384B; --wine2:#512637;
  --rose:#B98787; --sand:#C7AA86; --paper:#FFFDF9; --canvas:#F2EFEA;
  --line:#E7E0D8; --green:#557B68;
}
.stApp { background:var(--canvas); color:var(--ink); }
html, body, [class*="css"] { font-family:'DM Sans',sans-serif; }
header[data-testid="stHeader"] { background:rgba(242,239,234,.88); backdrop-filter:blur(14px); }
.block-container { max-width:1540px; padding:2.25rem 3.2rem 3rem; }
[data-testid="stMainBlockContainer"] { gap:1.35rem; }

/* Navigation rail */
section[data-testid="stSidebar"], section[data-testid="stSidebar"] > div {
  background:linear-gradient(180deg,#29252B 0%,#1D1B20 100%);
}
section[data-testid="stSidebar"] { border-right:1px solid rgba(255,255,255,.08); }
section[data-testid="stSidebar"] > div { padding:1.35rem 1.05rem 1.6rem; }
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] { gap:8px; }
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label {
  padding:12px 13px; min-height:46px; border:1px solid transparent;
  border-radius:8px; transition:all .2s ease;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:hover {
  background:rgba(255,255,255,.07); border-color:rgba(255,255,255,.09);
  transform:translateX(3px);
}
section[data-testid="stSidebar"] [data-testid="stRadio"] div[role="radiogroup"] label:has(input:checked) {
  background:linear-gradient(100deg,rgba(116,56,75,.58),rgba(116,56,75,.18));
  border-color:rgba(201,164,145,.24); box-shadow:inset 3px 0 #C7AA86;
}
section[data-testid="stSidebar"] [data-testid="stRadio"] label p {
  color:#F5F0EA!important; font-size:12px!important; font-weight:600;
  letter-spacing:.2px;
}
section[data-testid="stSidebar"] hr { border-color:rgba(255,255,255,.12); margin:1.2rem 0; }

/* Editorial masthead */
.hero {
  min-height:250px; padding:43px 48px 39px; margin:0 0 34px;
  border-radius:3px; border:1px solid rgba(255,255,255,.12);
  background:
    radial-gradient(circle at 83% 22%,rgba(199,170,134,.25),transparent 22%),
    radial-gradient(circle at 100% 100%,rgba(185,135,135,.19),transparent 35%),
    linear-gradient(112deg,#28252B 0%,#382A31 58%,#5A3443 100%);
  box-shadow:0 18px 45px rgba(41,32,37,.13);
}
.hero:after {
  content:"V"; position:absolute; right:8%; top:-66px;
  font-family:'Playfair Display',serif; font-size:320px; line-height:1;
  color:rgba(255,255,255,.045); pointer-events:none;
}
.hero-label { color:#D8BDA2; font-size:9px; letter-spacing:4px; font-weight:700; }
.hero-title {
  font-family:'Playfair Display',serif; font-size:clamp(43px,5vw,61px);
  letter-spacing:-1.2px; line-height:1.05; margin:14px 0 12px;
}
.hero-subtitle { color:#E1DAD5; font-size:13px; letter-spacing:.15px; }
.hero-tag {
  margin-top:23px; padding:8px 13px; border-radius:2px;
  background:rgba(255,255,255,.055); border:1px solid rgba(216,189,162,.32);
  color:#E5CDB5; font-size:9px; letter-spacing:1.7px;
}

/* Type hierarchy */
.section-title {
  font-family:'Playfair Display',serif; color:#302A2D;
  font-size:25px; font-weight:600; letter-spacing:-.35px;
  line-height:1.25; margin:10px 0 5px;
}
.section-subtitle { color:#898178; font-size:11px; letter-spacing:.15px; margin:0 0 18px; }
.stMarkdown p { color:#625D58; line-height:1.7; }
.stCaption, [data-testid="stCaptionContainer"] p { color:#938B82; font-size:10px; }

/* KPI cards */
div[data-testid="stMetric"] {
  min-height:126px; padding:20px 19px 16px; position:relative;
  background:var(--paper); border:1px solid var(--line); border-radius:3px;
  box-shadow:0 5px 18px rgba(49,39,33,.035);
  transition:transform .2s ease,box-shadow .2s ease,border-color .2s ease;
}
div[data-testid="stMetric"]:before {
  content:""; position:absolute; left:0; top:0; bottom:0; width:3px;
  background:linear-gradient(180deg,var(--sand),var(--rose)); opacity:.9;
}
div[data-testid="stMetric"]:hover {
  transform:translateY(-3px); border-color:#D6C7B8;
  box-shadow:0 12px 26px rgba(49,39,33,.075);
}
div[data-testid="stMetricLabel"] {
  color:#817970; font-size:9px; font-weight:700; letter-spacing:1.1px;
  text-transform:uppercase;
}
div[data-testid="stMetricValue"] {
  color:#302A2D; font-size:clamp(22px,2.1vw,29px); font-weight:700;
  letter-spacing:-.9px; padding-top:9px;
}
div[data-testid="stMetricDelta"] { font-size:10px; }

/* Chart surfaces */
div[class*="st-key-card"] {
  height:100%; padding:20px 21px 14px; background:var(--paper);
  border:1px solid var(--line); border-radius:3px;
  box-shadow:0 6px 22px rgba(49,39,33,.035);
}
div[class*="st-key-card"] .section-title { font-size:21px; }
div[data-testid="stAltairChart"] { border-radius:2px; overflow:hidden; }
div[data-testid="stAltairChart"] svg { background:transparent; }

/* Tables & controls */
div[data-testid="stDataFrame"] {
  background:var(--paper); border:1px solid var(--line);
  border-radius:3px; overflow:hidden;
}
div[data-testid="stDataFrame"] [role="grid"] { font-size:11px; }
div[data-testid="stDataFrame"] [role="columnheader"] {
  background:#F0EBE4; color:#5E554F; font-weight:700;
}
div[data-testid="stAlert"] {
  border:1px solid #E7DCD0; border-radius:3px; background:#FBF7F1;
}
.stButton button {
  background:var(--wine); color:#fff; border:1px solid var(--wine);
  border-radius:2px; padding:.55rem 1.1rem; font-weight:700;
  letter-spacing:.25px; transition:all .2s ease;
}
.stButton button:hover {
  background:var(--wine2); border-color:var(--wine2); color:#fff;
  transform:translateY(-1px);
}
div[data-baseweb="select"] > div, div[data-baseweb="input"] > div,
div[data-baseweb="textarea"] > div {
  border-radius:3px!important; border-color:#DED5CB!important;
}
hr { border-color:#E5DED5; margin:1.5rem 0; }
.footer {
  color:#938A80; font-size:9px; letter-spacing:1.8px;
  line-height:2.1; padding:30px 0 8px;
}
@media (max-width:1000px) {
  .block-container { padding:1.3rem 1.2rem 2rem; }
  .hero { padding:30px 25px; min-height:205px; }
  .hero:after { right:0; font-size:220px; }
}
@media (prefers-reduced-motion:reduce) {
  *,*:before,*:after { transition:none!important; }
}
</style>
""")

# ============================================================
# 4. DATABASE FUNCTIONS
# ============================================================

def query(sql):
    """Execute SQL and return a DataFrame."""

    try:
        with psycopg2.connect(**PG, connect_timeout=5) as conn:
            conn.set_client_encoding("UTF8")
            return pd.read_sql_query(sql, conn)

    except Exception as exc:
        st.session_state["last_error"] = str(exc).splitlines()[0]
        return None


def fmt(value, digits=0):
    """Format numerical values safely."""

    if value is None or pd.isna(value):
        return "—"

    return f"{value:,.{digits}f}".replace(",", " ")


def section(title, subtitle=None):
    html(f'<div class="section-title">{title}</div>')

    if subtitle:
        html(f'<div class="section-subtitle">{subtitle}</div>')


def empty_message(message):
    st.info(message)


def show_chart(chart, height=300):
    """Apply one consistent, editorial chart theme across the dashboard."""
    styled = (
        chart
        .configure_axis(
            labelFont="DM Sans",
            titleFont="DM Sans",
            labelColor="#77736F",
            titleColor="#514D4A",
            titleFontSize=11,
            labelFontSize=10,
            gridColor="#EEE9E3",
            domain=False,
            tickColor="#EEE9E3",
            labelPadding=8,
            titlePadding=12,
        )
        .configure_legend(
            labelFont="DM Sans",
            titleFont="DM Sans",
            labelColor="#514D4A",
            titleColor="#514D4A",
            labelFontSize=10,
            titleFontSize=11,
            orient="bottom",
            padding=12,
        )
        .configure_view(stroke=None)
        .properties(height=height, background="#FFFEFC", padding=12)
    )
    st.altair_chart(styled, use_container_width=True)


def dataframe_available(df):
    """Check DataFrame availability without evaluating its truth value."""
    return df is not None and not df.empty


# ============================================================
# 5. SIDEBAR NAVIGATION
# ============================================================

with st.sidebar:

    html("""
    <div style="padding:15px 5px 25px 5px;">
    <div style="font-size:12px;letter-spacing:3px;color:#D8B99A;font-weight:700;">VOGUEMIND</div>
    <div style="font-family:Georgia;font-size:25px;font-weight:bold;color:white;">Analytics</div>
    <div style="font-size:11px;color:#B7C1D0;">Fashion Data Intelligence</div>
    </div>
    """)

    st.markdown("---")

    html("""
    <p style="font-size:11px;letter-spacing:2px;color:#D8B99A;font-weight:700;">MAIN MENU</p>
    """)

    page = st.radio(
        "\u200b",
        PAGES,
        index=0,
        key="navigation",
        label_visibility="collapsed",
    )

    st.markdown("---")

    html("""
    <p style="font-size:11px;letter-spacing:2px;color:#D8B99A;font-weight:700;">DATA INFRASTRUCTURE</p>
    <div style="font-size:12px;line-height:2.5;color:white;">
    <span style="color:#D8B99A;">●</span> Kafka — Ingestion<br>
    <span style="color:#D8B99A;">●</span> HDFS — Storage<br>
    <span style="color:#D8B99A;">●</span> Apache Spark — Processing<br>
    <span style="color:#D8B99A;">●</span> Spark ML — Prediction<br>
    <span style="color:#D8B99A;">●</span> PostgreSQL — Database
    </div>
    """)

    st.markdown("---")

    html("""
    <div style="font-size:11px;color:#B7C1D0;">VogueMind<br>Big Data Analytics Project</div>
    """)


# ============================================================
# 6. MAIN HEADER
# ============================================================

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

if page == "Accueil":

    section(
        "Executive Overview",
        "A consolidated view of historical fashion transactions."
    )

    kpi = query("""
        SELECT *
        FROM ind_kpi_global
    """)

    if not dataframe_available(kpi):

        empty_message(
            "Historical indicators are not available. "
            "Check whether the indicator tables have been populated."
        )

    else:

        k = kpi.iloc[0]

        c1, c2, c3, c4, c5 = st.columns(5)

        c1.metric("Transactions", fmt(k.get("nb_transactions")))
        c2.metric("Unique Customers", fmt(k.get("nb_clients")))
        c3.metric("Articles Sold", fmt(k.get("nb_articles")))
        c4.metric("Average Basket", fmt(k.get("panier_moyen"), 4))
        c5.metric("Items / Basket", fmt(k.get("articles_par_panier"), 2))

        st.caption(
            f"Historical period: "
            f"{k.get('premiere_date')} → {k.get('derniere_date')}"
        )

    st.markdown("---")

    left, right = st.columns([1.6, 1])

    days = query("""
        SELECT t_dat, nb_ventes
        FROM ind_ventes_par_jour
        ORDER BY t_dat
    """)

    with left:

        with st.container(key="card_home_sales"):

            section("Sales Evolution", "Daily transaction volume")

            if dataframe_available(days):

                chart = alt.Chart(days).mark_area(
                    color=BURGUNDY,
                    opacity=0.16,
                    line={"color": BURGUNDY, "strokeWidth": 2}
                ).encode(
                    x=alt.X("t_dat:T", title="Date"),
                    y=alt.Y("nb_ventes:Q", title="Transactions"),
                    tooltip=["t_dat:T", "nb_ventes:Q"]
                )

                show_chart(chart, 300)

            else:

                empty_message("Daily sales data unavailable.")

    rayon_home = query("""
        SELECT index_group_name, part_ca_pct
        FROM ind_ventes_par_rayon
        ORDER BY part_ca_pct DESC
    """)

    with right:

        with st.container(key="card_home_revenue"):

            section("Revenue Distribution", "By product division")

            if dataframe_available(rayon_home):

                chart = alt.Chart(rayon_home).mark_arc(
                    innerRadius=65,
                    outerRadius=115
                ).encode(
                    theta=alt.Theta("part_ca_pct:Q"),
                    color=alt.Color(
                        "index_group_name:N",
                        title="Division",
                        scale=alt.Scale(scheme="tableau10")
                    ),
                    tooltip=["index_group_name", "part_ca_pct"]
                )

                show_chart(chart, 300)

            else:

                empty_message("Division data unavailable.")

    st.markdown("---")

    section("Best-Selling Products", "Top 10 products by transaction volume")

    top_home = query("""
        SELECT
            article_id,
            prod_name,
            product_type_name,
            colour_group_name,
            nb_ventes
        FROM ind_top_articles
        ORDER BY nb_ventes DESC
        LIMIT 10
    """)

    if dataframe_available(top_home):

        st.dataframe(
            top_home,
            hide_index=True,
            use_container_width=True,
            column_config={
                "article_id": "Article ID",
                "prod_name": "Product",
                "product_type_name": "Product Type",
                "colour_group_name": "Color",
                "nb_ventes": st.column_config.NumberColumn(
                    "Sales",
                    format="%d"
                )
            }
        )

    else:

        empty_message("Product information unavailable.")


# ============================================================
# PAGE 2 — REAL-TIME INTELLIGENCE
# ============================================================

elif page == "Real-Time Intelligence":

    section(
        "Real-Time Intelligence",
        "Monitor incoming transactions and customer repurchase predictions."
    )

    @st.fragment(run_every=REFRESH)
    def live_dashboard():

        stats = query("""
            SELECT
                COUNT(*) AS n,
                COALESCE(SUM(prediction), 0) AS n_pos,
                AVG(proba_rachat) AS p_moy,
                AVG(
                    EXTRACT(EPOCH FROM scored_at - ingestion_ts)
                ) AS latence,
                MAX(scored_at) AS derniere,
                MAX(model_version) AS version
            FROM predictions
        """)

        if not dataframe_available(stats) or int(stats["n"].iloc[0]) == 0:

            empty_message(
                "No predictions received yet. "
                "Start predict_stream.py and the Kafka producer."
            )

            return

        s = stats.iloc[0]

        c1, c2, c3, c4 = st.columns(4)

        c1.metric("Scored Transactions", fmt(s["n"]))

        c2.metric(
            "Predicted Repurchases",
            f"{100 * s['n_pos'] / s['n']:.1f}%"
        )

        c3.metric("Average Probability", fmt(s["p_moy"], 3))

        c4.metric(
            "Average Latency",
            f"{s['latence']:.2f} s" if pd.notna(s["latence"]) else "—"
        )

        st.caption(
            f"Last prediction: {s['derniere']} UTC "
            f"| Model: {s['version']}"
        )

        st.markdown("---")

        left, right = st.columns(2)

        per_min = query("""
            SELECT
                date_trunc('minute', scored_at) AS minute,
                COUNT(*) AS transactions
            FROM predictions
            GROUP BY 1
            ORDER BY 1 DESC
            LIMIT 60
        """)

        with left:

            with st.container(key="card_rt_throughput"):

                section(
                    "Transaction Throughput",
                    "Transactions scored per minute"
                )

                if dataframe_available(per_min):

                    per_min = per_min.sort_values("minute")

                    chart = alt.Chart(per_min).mark_bar(
                        color=BURGUNDY,
                        cornerRadiusTopLeft=3,
                        cornerRadiusTopRight=3
                    ).encode(
                        x=alt.X("minute:T", title="Time"),
                        y=alt.Y("transactions:Q", title="Transactions"),
                        tooltip=["minute:T", "transactions:Q"]
                    )

                    show_chart(chart, 280)

                else:

                    empty_message("No throughput data available.")

        hist = query("""
            SELECT proba_rachat
            FROM predictions
            ORDER BY scored_at DESC
            LIMIT 5000
        """)

        with right:

            with st.container(key="card_rt_probability"):

                section(
                    "Repurchase Probability",
                    "Distribution of prediction scores"
                )

                if dataframe_available(hist):

                    chart = alt.Chart(hist).mark_bar(
                        color="#697D9B",
                        cornerRadiusTopLeft=3,
                        cornerRadiusTopRight=3
                    ).encode(
                        x=alt.X(
                            "proba_rachat:Q",
                            bin=alt.Bin(step=0.1),
                            title="Probability"
                        ),
                        y=alt.Y("count():Q", title="Transactions"),
                        tooltip=["count():Q"]
                    )

                    show_chart(chart, 280)

                else:

                    empty_message("No probability data available.")

        st.markdown("---")

        section("Latest Predictions", "Most recently scored transactions")

        last = query("""
            SELECT
                scored_at,
                transaction_id,
                LEFT(customer_id, 12) AS client,
                article_id,
                t_dat,
                ROUND(proba_rachat::numeric, 3) AS proba,
                prediction
            FROM predictions
            ORDER BY scored_at DESC, transaction_id
            LIMIT 15
        """)

        if dataframe_available(last):

            last = last.copy()

            last["client"] = last["client"].astype(str) + "..."

            last["prediction"] = last["prediction"].map({1: "YES", 0: "NO"})

            last = last.rename(columns={
                "scored_at": "Scored At",
                "transaction_id": "Transaction ID",
                "client": "Customer",
                "article_id": "Article ID",
                "t_dat": "Purchase Date",
                "proba": "Repurchase Probability",
                "prediction": "Predicted Repurchase"
            })

            st.dataframe(
                last,
                hide_index=True,
                use_container_width=True
            )

        else:

            empty_message("No recent predictions available.")

    live_dashboard()


# ============================================================
# PAGE 3 — SALES INTELLIGENCE
# ============================================================

elif page == "Sales Intelligence":

    section(
        "Sales Intelligence",
        "Explore customer behavior, products and fashion categories."
    )

    cat = query("""
        SELECT *
        FROM ind_ventes_par_categorie
        ORDER BY nb_ventes DESC
    """)

    rayon = query("""
        SELECT *
        FROM ind_ventes_par_rayon
        ORDER BY nb_ventes DESC
    """)

    left, right = st.columns(2)

    # PRODUCT CATEGORIES

    with left:

        with st.container(key="card_sales_categories"):

            section("Product Categories", "Transaction volume by category")

            if dataframe_available(cat):

                if "product_group_name" in cat.columns:

                    known_cat = cat[
                        ~cat["product_group_name"]
                        .fillna("(inconnu)")
                        .isin(["(inconnu)", "Unknown", "unknown"])
                    ].copy()

                    if dataframe_available(known_cat):

                        chart = alt.Chart(known_cat).mark_bar(
                            color=BURGUNDY,
                            cornerRadiusEnd=4
                        ).encode(
                            y=alt.Y(
                                "product_group_name:N",
                                sort="-x",
                                title=None
                            ),
                            x=alt.X("nb_ventes:Q", title="Sales"),
                            tooltip=[
                                "product_group_name",
                                "nb_ventes",
                                "part_ca_pct"
                            ]
                        )

                        show_chart(chart, 350)

                        st.caption(
                            "Unknown and unreferenced product categories "
                            "are excluded from this chart."
                        )

                    else:

                        empty_message("No classified product categories.")

                else:

                    empty_message(
                        "The category table does not contain "
                        "product_group_name."
                    )

            else:

                empty_message("Category information unavailable.")

    # SALES BY DIVISION

    with right:

        with st.container(key="card_sales_division"):

            section("Sales by Division", "Revenue contribution")

            if dataframe_available(rayon):

                if "index_group_name" in rayon.columns:

                    known_rayon = rayon[
                        ~rayon["index_group_name"]
                        .fillna("(inconnu)")
                        .isin(["(inconnu)", "Unknown", "unknown"])
                    ].copy()

                    if dataframe_available(known_rayon):

                        chart = alt.Chart(known_rayon).mark_arc(
                            innerRadius=75
                        ).encode(
                            theta=alt.Theta("chiffre_affaires:Q"),
                            color=alt.Color(
                                "index_group_name:N",
                                title="Division"
                            ),
                            tooltip=[
                                "index_group_name",
                                "chiffre_affaires",
                                "part_ca_pct"
                            ]
                        )

                        show_chart(chart, 350)

                    else:

                        empty_message("No classified divisions.")

                else:

                    empty_message(
                        "The division table does not contain "
                        "index_group_name."
                    )

            else:

                empty_message("Division data unavailable.")

    st.markdown("---")

    # CUSTOMER DEMOGRAPHICS

    age = query("""
        SELECT
            tranche_age,
            nb_ventes,
            nb_clients,
            chiffre_affaires
        FROM ind_ventes_par_age
        ORDER BY nb_ventes DESC
    """)

    if dataframe_available(age):

        with st.container(key="card_sales_age"):

            section(
                "Customer Demographics",
                "Sales distribution by age group"
            )

            known_age = age[
                age["tranche_age"].fillna("inconnu") != "inconnu"
            ].copy()

            if dataframe_available(known_age):

                chart = alt.Chart(known_age).mark_bar(
                    color=GOLD,
                    cornerRadiusTopLeft=4,
                    cornerRadiusTopRight=4
                ).encode(
                    x=alt.X("tranche_age:N", title="Age Group"),
                    y=alt.Y("nb_ventes:Q", title="Transactions"),
                    tooltip=[
                        "tranche_age",
                        "nb_ventes",
                        "nb_clients",
                        "chiffre_affaires"
                    ]
                )

                show_chart(chart, 280)

            else:

                empty_message("No classified age groups.")

    else:

        empty_message("Customer demographic data unavailable.")

    st.markdown("---")

    # SALES CHANNEL

    channel = query("""
        SELECT *
        FROM ind_ventes_par_canal
        ORDER BY nb_ventes DESC
    """)

    if dataframe_available(channel):

        with st.container(key="card_sales_channel"):

            section(
                "Sales Channel Analysis",
                "Distribution across sales channels"
            )

            channel = channel.copy()

            channel["sales_channel_id"] = (
                "Channel " + channel["sales_channel_id"].astype(str)
            )

            chart = alt.Chart(channel).mark_bar(
                color="#697D9B",
                cornerRadiusEnd=5
            ).encode(
                y=alt.Y("sales_channel_id:N", title=None),
                x=alt.X("nb_ventes:Q", title="Transactions"),
                tooltip=[
                    "sales_channel_id",
                    "nb_ventes",
                    "chiffre_affaires",
                    "part_ventes_pct"
                ]
            )

            show_chart(chart, 180)

    else:

        empty_message("Sales channel data unavailable.")

    st.markdown("---")

    # PRODUCT PERFORMANCE

    section("Product Performance", "Best-performing fashion articles")

    # Never use "if top": a DataFrame has no boolean value.

    top = query("""
        SELECT
            article_id,
            prod_name,
            product_type_name,
            colour_group_name,
            nb_ventes,
            chiffre_affaires
        FROM ind_top_articles
        ORDER BY nb_ventes DESC
        LIMIT 20
    """)

    if dataframe_available(top):

        st.dataframe(
            top,
            hide_index=True,
            use_container_width=True,
            column_config={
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
                )
            }
        )

    else:

        empty_message(
            "Product performance information unavailable. "
            "Check the ind_top_articles table."
        )


# ============================================================
# PAGE 4 — MACHINE LEARNING PERFORMANCE
# ============================================================

elif page == "Machine Learning Performance":

    section(
        "Machine Learning Performance",
        "Evaluation of the customer repurchase prediction model."
    )

    files = sorted(
        glob.glob(os.path.join(RESULTS_DIR, "ml_metrics_*.json")),
        key=os.path.getmtime
    )

    if not files:

        empty_message(
            "No model evaluation report found. "
            "Run batch/train_model.py first."
        )

    else:

        try:

            with open(files[-1], encoding="utf-8") as f:
                rep = json.load(f)

            d = rep["data"]

            st.markdown("---")

            # PREDICTION OBJECTIVE

            section("Prediction Objective")

            st.markdown(
                f"**Business question:** Will a customer purchase again "
                f"within the next **{d['horizon_days']} days**?\n\n"
                f"The model uses customer behavior from the preceding "
                f"**{d['lookback_days']} days**."
            )

            c1, c2, c3 = st.columns(3)

            c1.metric("Training Rows", fmt(d["train_rows"]))
            c2.metric("Test Rows", fmt(d["test_rows"]))
            c3.metric(
                "Training Repurchase Rate",
                f"{100 * d['train_pos_rate']:.1f}%"
            )

            st.caption(
                f"History: {d['history_start']} → {d['history_end']} "
                f"| Test cutoff: {d['test_cutoff']}"
            )

            st.markdown("---")

            def metric_table(rows):

                return pd.DataFrame([
                    {
                        "Model": name,
                        "Precision": values["precision"],
                        "Recall": values["recall"],
                        "F1 Score": values["f1"],
                        "AUC": values.get("auc")
                    }
                    for name, values in rows
                ])

            # VALIDATION COMPARISON

            section(
                "Model Comparison",
                "Validation performance across three techniques."
            )

            validation_rows = [
                (
                    "Baseline: purchase within 7 days",
                    rep["validation"]["reference"]
                )
            ] + list(rep["validation"]["techniques"].items())

            st.dataframe(
                metric_table(validation_rows),
                hide_index=True,
                use_container_width=True,
                column_config={
                    "Precision": st.column_config.NumberColumn(format="%.3f"),
                    "Recall": st.column_config.NumberColumn(format="%.3f"),
                    "F1 Score": st.column_config.NumberColumn(format="%.3f"),
                    "AUC": st.column_config.NumberColumn(format="%.3f")
                }
            )

            # HYPERPARAMETER OPTIMIZATION

            st.markdown("---")

            t = rep["tuning"]

            section("Hyperparameter Optimization")

            st.markdown(f"**Selected technique:** {t['technique']}")
            st.markdown("**Best parameters:**")
            st.json(t["best_params"])

            # FINAL TEST EVALUATION

            st.markdown("---")

            section(
                "Final Model Evaluation",
                "Performance on the independent test dataset."
            )

            m = rep["test"]["model"]

            test_rows = [
                ("Baseline", rep["test"]["reference"]),
                (f"{t['technique']} (tuned)", m)
            ]

            st.dataframe(
                metric_table(test_rows),
                hide_index=True,
                use_container_width=True,
                column_config={
                    "Precision": st.column_config.NumberColumn(format="%.3f"),
                    "Recall": st.column_config.NumberColumn(format="%.3f"),
                    "F1 Score": st.column_config.NumberColumn(format="%.3f"),
                    "AUC": st.column_config.NumberColumn(format="%.3f")
                }
            )

            # CONFUSION MATRIX

            st.markdown("---")

            section(
                "Confusion Matrix",
                "Actual versus predicted outcomes"
            )

            cm = pd.DataFrame(
                {
                    "Predicted: Repurchase": [m["tp"], m["fp"]],
                    "Predicted: No Repurchase": [m["fn"], m["tn"]]
                },
                index=["Actual: Repurchase", "Actual: No Repurchase"]
            )

            st.dataframe(cm, use_container_width=True)

            st.caption(
                "TP: correctly predicted repurchase. "
                "FP: predicted repurchase but none occurred. "
                "FN: missed repurchase. "
                "TN: correctly predicted no repurchase."
            )

        except (
            KeyError,
            ValueError,
            TypeError,
            OSError,
            json.JSONDecodeError
        ) as exc:

            st.error(
                f"Unable to read the model evaluation report: {exc}"
            )


# ============================================================
# 7. FOOTER
# ============================================================

st.markdown("---")

html("""
<div class="footer">
VOGUEMIND &nbsp; | &nbsp; FASHION ANALYTICS PLATFORM<br>
Powered by Apache Kafka · Apache Spark · HDFS · Spark ML · PostgreSQL
</div>
""")