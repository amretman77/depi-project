"""DataForge — E-commerce Data Engineering & Intelligence Platform."""

from __future__ import annotations

from pathlib import Path
import sys

import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from streamlit_app.components.layout import apply_theme  # noqa: E402
from streamlit_app.components.sidebar import render_sidebar_chrome  # noqa: E402

ASSETS_DIR = PROJECT_ROOT / "assets"
FAVICON_PATH = ASSETS_DIR / "logo_icon.png"
SIDEBAR_LOGO_PATH = ASSETS_DIR / "logo_monochrome_white.png"

st.set_page_config(
    page_title="DataForge",
    page_icon=str(FAVICON_PATH) if FAVICON_PATH.exists() else "◆",
    layout="wide",
    initial_sidebar_state="expanded",
)

if SIDEBAR_LOGO_PATH.exists():
    st.logo(
        str(SIDEBAR_LOGO_PATH),
        icon_image=str(FAVICON_PATH) if FAVICON_PATH.exists() else None,
        size="large",
    )

apply_theme()
render_sidebar_chrome()

PAGES = {
    "Commercial Intelligence": [
        st.Page(
            "pages/01_Command_Center.py",
            title="Business Overview",
            icon=":material/space_dashboard:",
            default=True,
        ),
        st.Page(
            "pages/03_Business_Intelligence.py",
            title="Sales & Customer Analytics",
            icon=":material/monitoring:",
        ),
        st.Page(
            "pages/07_Inventory_Intelligence.py",
            title="Inventory Intelligence",
            icon=":material/inventory_2:",
        ),
    ],
    "Predictive & Real-Time": [
        st.Page(
            "pages/04_Machine_Learning_Lab.py",
            title="ML Insights & Forecasting",
            icon=":material/model_training:",
        ),
        st.Page(
            "pages/12_ML_Model_Performance.py",
            title="ML Model Performance",
            icon=":material/query_stats:",
        ),
        st.Page(
            "pages/08_Real_Time_Activity.py",
            title="Real-Time Activity",
            icon=":material/sensors:",
        ),
    ],
    "Data Platform": [
        st.Page(
            "pages/02_Data_Explorer.py",
            title="Data Explorer",
            icon=":material/table_view:",
        ),
        st.Page(
            "pages/05_Pipeline_Architecture.py",
            title="Data Lineage",
            icon=":material/account_tree:",
        ),
        st.Page(
            "pages/06_Pipeline_Monitoring.py",
            title="Data Freshness Monitor",
            icon=":material/vital_signs:",
        ),
        st.Page(
            "pages/09_Data_Quality_Monitor.py",
            title="Data Quality Monitor",
            icon=":material/verified:",
        ),
    ],
}

nav = st.navigation(PAGES, position="sidebar")
nav.run()
