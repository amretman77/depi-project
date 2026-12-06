"""Consistent executive page header component."""

from __future__ import annotations

import base64
import html
from pathlib import Path

import streamlit as st

from streamlit_app.components.layout import status_pill_html


@st.cache_data(show_spinner=False)
def _load_logo_data_uri(path_str: str, mtime_ns: int) -> str:
    """Encode a local PNG asset as a base64 data URI for inline header rendering."""
    encoded = base64.b64encode(Path(path_str).read_bytes()).decode("ascii")
    return f"data:image/png;base64,{encoded}"


def render_page_header(
    eyebrow: str,
    title: str,
    subtitle: str,
    badge_label: str | None = None,
    badge_variant: str = "info",
    logo_path: Path | str | None = None,
) -> None:
    """Render a high-contrast page header with optional logo and right-side status pill."""
    logo_html = ""
    if logo_path is not None:
        resolved = Path(logo_path).resolve()
        if resolved.exists():
            data_uri = _load_logo_data_uri(str(resolved), resolved.stat().st_mtime_ns)
            logo_html = (
                f'<img src="{data_uri}" alt="DataForge logo" '
                'style="height:32px; width:auto; display:block; margin-bottom:0.65rem;" />'
            )

    badge_html = (
        f"<div>{status_pill_html(badge_label, badge_variant)}</div>"
        if badge_label
        else ""
    )
    st.markdown(
        f"""
        <div class="genesis-header">
            <div>
                {logo_html}
                <div class="genesis-eyebrow">{html.escape(eyebrow)}</div>
                <h1 class="genesis-title">{html.escape(title)}</h1>
                <div class="genesis-subtitle">{html.escape(subtitle)}</div>
            </div>
            {badge_html}
        </div>
        """,
        unsafe_allow_html=True,
    )
