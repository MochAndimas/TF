"""Register module.

This module is part of `streamlit_app.page` and contains runtime logic used by the
Traders Family application.
"""

import streamlit as st

from streamlit_app.functions.account_modals import add_account_modal, edit_account_modal
from streamlit_app.functions.accounts import ROLE_OPTIONS, format_role_label, get_accounts
from streamlit_app.functions.api import fetch_api_result


TABLE_STYLE = """
<style>
.tf-admin-title {
    font-size: 1.45rem;
    font-weight: 700;
    margin: 0;
    color: var(--text-color);
}
.tf-admin-subtitle {
    color: var(--text-color);
    opacity: 0.82;
    margin-top: 0.15rem;
    margin-bottom: 0.4rem;
}
.table-divider {
    border-bottom: 1px solid #3f4b5f;
    margin-top: 10px;
    margin-bottom: 10px;
    width: 100%;
}
.header-text {
    font-weight: 600;
    opacity: 0.9;
}
</style>
"""


def _render_page_header(host: str, token) -> None:
    """Render the admin page header and primary create-account action.

    Args:
        host (str): Backend base URL forwarded to the modal helper.
        token: Authenticated session token object used by account actions.

    Returns:
        None: Writes header content and may open the create-account modal.
    """
    left_col, _, _, right_col = st.columns([4, 2, 2, 4], gap="xxlarge", vertical_alignment="center")
    with left_col:
        st.markdown('<p class="tf-admin-title">Account Management</p>', unsafe_allow_html=True)
        st.markdown(
            '<p class="tf-admin-subtitle">Create, review, and maintain dashboard user accounts.</p>',
            unsafe_allow_html=True,
        )
    with right_col:
        if st.button("Create Account", type="primary", width="stretch"):
            add_account_modal(host, token)


def _render_table_header() -> None:
    """Render the static header row for the account management table.

    Returns:
        None: Writes Streamlit column labels and divider markup.
    """
    col_email, col_fullname, col_role, col_action = st.columns([4, 3, 3, 3], vertical_alignment="center")
    col_email.markdown('<div class="header-text">Email</div>', unsafe_allow_html=True)
    col_fullname.markdown('<div class="header-text">Fullname</div>', unsafe_allow_html=True)
    col_role.markdown('<div class="header-text">Role</div>', unsafe_allow_html=True)
    col_action.markdown('<div class="header-text" style="text-align:left;">Action</div>', unsafe_allow_html=True)
    st.markdown('<div class="table-divider"></div>', unsafe_allow_html=True)


def _render_stats(users) -> None:
    """Render summary metrics for the current account dataset.

    Args:
        users: Tabular user dataset returned by ``get_accounts``.

    Returns:
        None: Displays Streamlit metric cards for total users and role counts.
    """
    total_users = len(users)
    analyst_users = len(users[users["role"].isin(["analyst", "admin"])])
    superadmin_users = len(users[users["role"] == "superadmin"])
    finance_users = len(users[users["role"] == "finance"])
    digital_marketing_users = len(users[users["role"] == "digital_marketing"])
    social_media_users = len(users[users["role"] == "social_media"])
    tech_it_users = len(users[users["role"] == "tech_it"])
    sales_users = len(users[users["role"] == "sales"])
    ois_users = len(users[users["role"] == "ois"])

    col1, col2, col3, col4, col5, col6, col7, col8, col9 = st.columns(9, gap="small")
    with col1:
        st.metric("Total Accounts", total_users)
    with col2:
        st.metric("Super Admin", superadmin_users)
    with col3:
        st.metric("Analyst", analyst_users)
    with col4:
        st.metric("Finance", finance_users)
    with col5:
        st.metric("Digital Marketing", digital_marketing_users)
    with col6:
        st.metric("Social Media", social_media_users)
    with col7:
        st.metric("Tech/IT", tech_it_users)
    with col8:
        st.metric("Sales", sales_users)
    with col9:
        st.metric("OIS", ois_users)


def _filter_users(users):
    """Render account filters and return the filtered dataset.

    The function applies a free-text search across email and fullname plus an
    optional exact role filter, returning a new filtered view without mutating
    the original dataset.

    Args:
        users: Source user dataframe shown in the management table.

    Returns:
        DataFrame: Filtered user dataframe based on current UI controls.
    """
    search_col, role_col = st.columns([3, 2], vertical_alignment="center")
    with search_col:
        search_term = st.text_input("Search", placeholder="Search by email or fullname")
    with role_col:
        role_filter = st.selectbox(
            "Role Filter",
            options=["All", *ROLE_OPTIONS.keys()],
            index=0,
        )

    filtered = users.copy()
    if search_term:
        keyword = search_term.strip().lower()
        filtered = filtered[
            filtered["email"].str.lower().str.contains(keyword, na=False)
            | filtered["fullname"].str.lower().str.contains(keyword, na=False)
        ]

    if role_filter != "All":
        selected_role = ROLE_OPTIONS[role_filter]
        if selected_role == "analyst":
            filtered = filtered[filtered["role"].isin(["analyst", "admin"])]
        else:
            filtered = filtered[filtered["role"] == selected_role]

    return filtered


def _render_account_rows(host: str, token, users) -> None:
    """Render account rows with per-user management actions.

    Args:
        host (str): Backend base URL forwarded to the edit modal helper.
        token: Authenticated session token object used by account actions.
        users: Filtered user dataframe to display.

    Returns:
        None: Writes one row per account and may open the manage modal.
    """
    if users.empty:
        st.info("No account records found.")
        return

    for user in users.itertuples():
        col_email, col_fullname, col_role, col_action = st.columns([4, 3, 3, 3], vertical_alignment="center")
        col_email.markdown(f'<div class="header-text">{user.email}</div>', unsafe_allow_html=True)
        col_fullname.markdown(f'<div class="header-text">{user.fullname}</div>', unsafe_allow_html=True)
        col_role.markdown(f'<div class="header-text">{format_role_label(user.role)}</div>', unsafe_allow_html=True)

        with col_action:
            if st.button("Manage", key=f"manage_{user.user_id}", type="primary"):
                edit_account_modal(host, user, token)

        st.markdown('<div class="table-divider"></div>', unsafe_allow_html=True)


async def _render_deleted_accounts(host: str, users) -> None:
    """Render recoverable accounts and require a second click to restore one."""
    expander_key = "deleted_accounts_expanded"
    with st.expander(
        f"Deleted Accounts ({len(users)})",
        expanded=st.session_state.get(expander_key, False),
    ):
        if users.empty:
            st.caption("Recycle bin is empty.")
            return

        st.caption("Restoring an account keeps its previous role. The user must log in again.")
        for user in users.itertuples():
            restored_key = f"confirm_restore_user_{user.user_id}"
            email_col, role_col, deleted_col, action_col = st.columns([3, 2, 2, 2], vertical_alignment="center")
            email_col.write(user.email)
            role_col.write(format_role_label(user.role))
            deleted_col.caption(f"Deleted: {user.deleted_at}")
            with action_col:
                if not st.session_state.get(restored_key):
                    if st.button("Restore", key=f"restore_user_{user.user_id}"):
                        st.session_state[restored_key] = True
                        st.session_state[expander_key] = True
                        st.rerun()
                else:
                    confirm_col, cancel_col = st.columns(2)
                    with confirm_col:
                        confirm = st.button("Confirm", key=f"confirm_restore_{user.user_id}", type="primary")
                    with cancel_col:
                        if st.button("Cancel", key=f"cancel_restore_{user.user_id}"):
                            st.session_state.pop(restored_key, None)
                            st.session_state[expander_key] = True
                            st.rerun()
                    if confirm:
                        result = await fetch_api_result(
                            st=st,
                            host=host,
                            uri=f"accounts/{user.user_id}/restore",
                            method="POST",
                        )
                        if result.ok:
                            st.session_state.pop(restored_key, None)
                            st.session_state[expander_key] = True
                            st.success("Account restored.")
                            st.rerun()
                        st.error(result.message or "Unable to restore account.")


async def create_account(host):
    """Render account management page for create/update/delete operations.

    Args:
        host (str): Base URL of backend API service.

    Returns:
        None: UI side effects only.
    """
    access_token = st.session_state.get("access_token")
    if not access_token:
        st.error("Unable to load session token. Please log in again.")
        return

    users = await get_accounts(host)
    deleted_users = await get_accounts(host, deleted=True)
    if users.empty:
        st.info("No account records found yet, or the account list could not be loaded.")
    st.markdown(TABLE_STYLE, unsafe_allow_html=True)
    _render_page_header(host=host, token=access_token)

    _render_stats(users)
    await _render_deleted_accounts(host=host, users=deleted_users)
    filtered_users = _filter_users(users)
    _render_table_header()
    _render_account_rows(host=host, token=access_token, users=filtered_users)


show_account_management_page = create_account
