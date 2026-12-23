"""Serve a synthetic User Acquisition view for a baseline/current visual comparison.

Use only on localhost with synthetic fixture data. Select ?variant=baseline to
render the page module from Git HEAD, or ?variant=current for the workspace.
"""

import asyncio
import json
import subprocess
import types
from pathlib import Path
from unittest.mock import patch

import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "scripts" / "verification" / "fixtures" / "api_contract_baseline.json"
st.set_page_config(page_title="Synthetic UI comparison", layout="wide", initial_sidebar_state="collapsed")
st.session_state.setdefault("access_token", "synthetic")

if st.query_params.get("variant") == "baseline":
    baseline_source = subprocess.run(
        ["git", "show", "HEAD:streamlit_app/page/user_acquisition.py"],
        cwd=ROOT, check=True, capture_output=True, text=True, encoding="utf-8",
    ).stdout
    page = types.ModuleType("synthetic_user_acquisition_baseline")
    exec(compile(baseline_source, "git-head-user-acquisition.py", "exec"), page.__dict__)
else:
    from streamlit_app.page import user_acquisition as page


async def synthetic_fetch(**_kwargs):
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["campaign"]["body"]


with patch.object(page, "fetch_legacy_campaign_payload", synthetic_fetch):
    asyncio.run(page.show_user_acquisition_page("synthetic"))
