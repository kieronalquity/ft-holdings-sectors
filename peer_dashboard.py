"""Alquity Peer Analysis Dashboard — Streamlit app."""

import re
import yaml
import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from bloomberg_loader import (
    init_bbg_db, get_available_snapshots,
    get_peer_funds, load_holdings, load_master_data,
    get_latest_bloomberg_snapshot_id, load_ft_snapshot_data, FT_NAME_ALIASES,
    get_ft_snapshots,
)
from source_select import select_all, _ft_names_by_isin
from peer_groups import load_groups, resolve, group_comparison
from peer_analytics import (
    enrich_holdings, holdings_overlap, conviction_positions,
    unique_positions, consensus_holdings, country_allocation,
    sector_allocation, concentration_metrics, active_share,
    market_cap_analysis, peer_holdings_missing,
)

DB_PATH = "data/holdings_sectors.db"

# ---------------------------------------------------------------------------
# pyarrow-free dataframe renderer (pyarrow has no wheel for Py3.14 ARM64 Win)
# ---------------------------------------------------------------------------

_TABLE_CSS = """
<style>
.styled-table {
    border-collapse: collapse; width: 100%; font-size: 13px; font-family: sans-serif;
    margin: 0.5rem 0 1rem 0;
}
.styled-table thead tr { background-color: #f0f2f6; text-align: left; }
.styled-table thead th { position: sticky; top: 0; background-color: #f0f2f6; z-index: 1; }
.styled-table th, .styled-table td {
    padding: 6px 10px; border-bottom: 1px solid #e0e0e0; white-space: nowrap; text-align: left;
}
.styled-table tbody tr:hover { background-color: #f8f9fb; }
.styled-table tbody tr:nth-child(even) { background-color: #fafafa; }
</style>
"""


def show_df(df: pd.DataFrame, max_rows: int | None = None, scroll_after: int = 40) -> None:
    """Render a DataFrame as a styled HTML table (no pyarrow needed).

    All rows are rendered by default. Tables longer than ``scroll_after`` rows are
    wrapped in a vertically scrollable box so they don't push the rest of the page
    off screen. Pass ``max_rows`` to truncate explicitly.
    """
    if df.empty:
        st.info("No data to display.")
        return
    display = df if max_rows is None else df.head(max_rows)
    table = display.to_html(
        classes="styled-table", index=False, na_rep="", float_format=lambda x: f"{x:.2f}",
    )
    if len(display) > scroll_after:
        table = (
            "<div style='max-height:600px;overflow-y:auto;border:1px solid #e0e0e0;'>"
            + table + "</div>"
        )
    html = _TABLE_CSS + table
    if max_rows is not None and len(df) > max_rows:
        html += f"<p style='color:#888;font-size:12px;'>Showing {max_rows} of {len(df)} rows</p>"
    else:
        html += f"<p style='color:#888;font-size:12px;'>{len(df)} rows</p>"
    st.markdown(html, unsafe_allow_html=True)
PEER_SET_LABELS = {
    "India": "Indian Subcontinent",
    "Asia": "Asia",
    "FW": "Future World / Emerging Markets",
}


def main():
    st.set_page_config(page_title="Alquity Peer Analysis", layout="wide", initial_sidebar_state="expanded")
    init_bbg_db(DB_PATH)

    # ── Sidebar ──────────────────────────────────────────────────
    with st.sidebar:
        st.title("Alquity Peer Analysis")

        snapshots = get_available_snapshots(DB_PATH)
        if not snapshots:
            st.warning("No data loaded.")
            return

        # Peer set selector (first)
        peer_set = st.selectbox("Peer Set", list(PEER_SET_LABELS.keys()), format_func=lambda k: PEER_SET_LABELS[k])

        # Peer groups (config: peer_groups): named subsets of the peer set that pre-fill Filter Peers
        groups = load_groups(_load_config(), peer_set)
        sel_groups = []
        if groups:
            picked = st.pills("Peer Group", list(groups), selection_mode="multi", key=f"peer_group_{peer_set}",
                              help="Pick one or more groups to narrow the peer set. None selected = all peers.") or []
            sel_groups = [g for g in groups if g in picked]

        # Reserve a visual slot for Filter Peers (rendered above Snapshot)
        peers_container = st.container()

        # Snapshot selector (visually below Filter Peers)
        snap_options = {s["snapshot_id"]: f"{s['snapshot_date']} ({s['file_name']})" for s in snapshots}
        selected_snap = st.selectbox("Snapshot", list(snap_options.keys()), format_func=lambda x: snap_options[x])
        selected_snap_type = next(s["snapshot_type"] for s in snapshots if s["snapshot_id"] == selected_snap)

        # For FT-only snapshots, use the latest Bloomberg snapshot for tabs 1-9
        bbg_snap = selected_snap
        if selected_snap_type == "ft_only":
            bbg_snap = get_latest_bloomberg_snapshot_id(DB_PATH)
            if not bbg_snap:
                st.error("No Bloomberg data available. Upload a Bloomberg Excel first.")
                return

        # Load peer list and render the filter in the reserved slot above
        peers_info = get_peer_funds(DB_PATH, bbg_snap, peer_set)
        peer_rows = peers_info[peers_info["is_alquity"] == 0]
        all_peer_names = peer_rows["fund_name"].tolist()
        fund_group, group_missing = resolve(
            groups, {**dict(zip(peer_rows["fund_isin"], peer_rows["fund_name"])), **{n: n for n in all_peer_names}})
        default_peers = [n for n in all_peer_names if fund_group.get(n) in sel_groups] if sel_groups else all_peer_names
        with peers_container:
            # keyed on the group selection so picking a group resets the filter to that group's funds
            selected_peers = st.multiselect("Filter Peers", all_peer_names, default=default_peers,
                                            key=f"filter_peers_{peer_set}_{bbg_snap}_{'|'.join(sel_groups)}")

        st.divider()
        if selected_snap_type == "ft_only":
            st.caption(f"Top 10: FT data ({next(s['snapshot_date'] for s in snapshots if s['snapshot_id'] == selected_snap)})")
            st.caption(f"Other tabs: Bloomberg data")
        else:
            st.caption(f"Snapshot: {next(s['snapshot_date'] for s in snapshots if s['snapshot_id'] == selected_snap)}")

    # ── Load & enrich ────────────────────────────────────────────
    holdings = load_holdings(DB_PATH, bbg_snap, peer_set, exclude_cash=True, min_weight=0.0)
    master = load_master_data(DB_PATH, bbg_snap)
    df_all = enrich_holdings(holdings, master)

    # Apply peer filter
    alq_name = peers_info[peers_info["is_alquity"] == 1]["fund_name"].iloc[0]
    df = df_all[(df_all["fund_name"] == alq_name) | (df_all["fund_name"].isin(selected_peers))]

    if df.empty:
        st.warning("No holdings data for this selection.")
        return

    # Say which peers the numbers below are measured against, so a narrowed view is never mistaken for the full set
    if groups:
        n_all = df_all[df_all["is_alquity"] == 0]["fund_name"].nunique()
        n_sel = df[df["is_alquity"] == 0]["fund_name"].nunique()
        if set(selected_peers) != set(default_peers):
            label = "Custom selection"
        else:
            label = " + ".join(sel_groups) if sel_groups else "All peers"
        st.markdown(f"Compared against: **{label}** · {n_sel} of {n_all} peers with holdings")
        absent = [f"{lbl} ({g})" for g in sel_groups for lbl in group_missing.get(g, [])]
        if absent:
            st.caption("No Bloomberg holdings in this snapshot for: " + ", ".join(absent)
                       + ". These funds can only appear on the Top 10 tab.")
        if sel_groups and n_sel == 0:
            st.warning("No peer holdings for this group in this snapshot.")
            return

    # ── Tabs ─────────────────────────────────────────────────────
    # Date the FT Top 10 was last refreshed: the selected snapshot's own FT data
    # if it carries any, otherwise the most recent FT scrape.
    ft_snaps = get_ft_snapshots(DB_PATH)
    top10_date = ""
    if ft_snaps:
        match = [f for f in ft_snaps if f["snapshot_id"] == selected_snap]
        top10_date = (match[0] if match else ft_snaps[0])["snapshot_date"]

    tabs = st.tabs([
        "Overview", "Conviction", "Country", "Sector", "Market Cap",
        "Unique Holdings", "Peer Holdings", "Holdings Overlap",
        "Concentration & Active Share", "Consensus", "Top 10",
    ])

    with tabs[0]:
        render_overview(df, peers_info, selected_peers, alq_name, top10_date, df_all, groups, fund_group)
    with tabs[1]:
        render_conviction(df)
    with tabs[2]:
        render_country(df, alq_name)
    with tabs[3]:
        render_sector(df, alq_name)
    with tabs[4]:
        render_market_cap(df, alq_name)
    with tabs[5]:
        render_unique(df)
    with tabs[6]:
        render_peer_holdings(df, alq_name)
    with tabs[7]:
        render_overlap(df, alq_name)
    with tabs[8]:
        render_concentration_active(df, alq_name)
    with tabs[9]:
        render_consensus(df)
    with tabs[10]:
        # Always show FT Top 10 view if FT snapshots exist
        if ft_snaps:
            render_old_view_ft(peer_set, bbg_snap, groups, sel_groups)
        else:
            render_old_view(df, alq_name)


# =====================================================================
# Tab renderers
# =====================================================================

def render_overview(df, peers_info, selected_peers, alq_name, top10_date="", df_all=None, groups=None, fund_group=None):
    """Tab 1: Overview with key metrics and peer summary."""
    fund_group = fund_group or {}
    ashr = active_share(df)
    conc = concentration_metrics(df)
    uniq = unique_positions(df)

    alq_conc = conc[conc["is_alquity"] == 1].iloc[0] if not conc[conc["is_alquity"] == 1].empty else {}
    sa_data = sector_allocation(df)

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Alquity Holdings", int(alq_conc.get("num_positions", 0)))
    c2.metric("Active Share", f"{ashr['vs_consensus']}%")
    c3.metric("Top 10 Concentration", f"{alq_conc.get('top_10_weight', 0):.1f}%")
    c4.metric("Unique Positions", len(uniq["alquity_unique"]))

    st.subheader("Peer Fund Summary")
    # Build a holdings_date lookup from peers_info
    date_lookup = dict(zip(peers_info["fund_name"], peers_info["holdings_date"]))

    summary_rows = []
    for _, row in conc.iterrows():
        tag = " (Alquity)" if row["is_alquity"] else ""
        fund = row["fund_name"]
        summary_rows.append({
            "Fund": fund + tag,
            **({"Group": fund_group.get(fund, "")} if groups else {}),
            "BBG Portfolio Date": date_lookup.get(fund, ""),
            "Top 10 Refresh Date": top10_date,
            "Positions": int(row["num_positions"]),
            "Top 10 %": round(row["top_10_weight"], 1),
            "Top 20 %": round(row["top_20_weight"], 1),
            "Largest Holding": row["max_position_name"],
            "Max %": round(row["max_position_weight"], 2),
        })
    show_df(pd.DataFrame(summary_rows))

    if groups and df_all is not None:
        st.subheader("Alquity vs Each Peer Group")
        st.caption("Every group side by side, whatever the sidebar selection. Overlap and active share are "
                   "Alquity measured against that group's funds only; top country and sector are the group average.")
        show_df(group_comparison(df_all, groups, fund_group))

    # Coverage
    cov = sa_data["coverage"]
    alq_cov = [v for k, v in cov.items() if "Alquity" in k]
    if alq_cov:
        st.info(f"Master data sector coverage for Alquity: **{alq_cov[0]}%** of portfolio weight")


def render_overlap(df, alq_name):
    """Tab 2: Holdings overlap analysis."""
    ov = holdings_overlap(df)
    if ov.empty:
        st.info("No overlap data.")
        return

    st.subheader("Overlap with Each Peer")

    # Bar chart
    fig = px.bar(
        ov, x="overlap_count", y="fund_name", orientation="h",
        color="jaccard_index", color_continuous_scale="Blues",
        labels={"overlap_count": "Shared Holdings", "fund_name": "", "jaccard_index": "Jaccard Index"},
        text="overlap_count",
    )
    fig.update_layout(yaxis=dict(autorange="reversed"), height=max(300, len(ov) * 35))
    st.plotly_chart(fig, width="stretch")

    # Heatmap: peers x Alquity top-20 tickers
    st.subheader("Heatmap: Peer Weights in Alquity's Top 20 Holdings")
    alq = df[df["is_alquity"] == 1].nlargest(20, "weight")
    top_tickers = alq["ticker"].tolist()
    top_labels = alq.apply(lambda r: r["short_name"] if pd.notna(r["short_name"]) else r["ticker"], axis=1).tolist()

    peers_df = df[(df["is_alquity"] == 0) & (df["ticker"].isin(top_tickers))]
    pivot = peers_df.pivot_table(index="fund_name", columns="ticker", values="weight", fill_value=0)
    pivot = pivot.reindex(columns=top_tickers, fill_value=0)

    fig2 = go.Figure(data=go.Heatmap(
        z=pivot.values, x=top_labels, y=pivot.index.tolist(),
        colorscale="Blues", text=pivot.values.round(1), texttemplate="%{text}",
        hovertemplate="Fund: %{y}<br>Stock: %{x}<br>Weight: %{z:.2f}%<extra></extra>",
    ))
    fig2.update_layout(height=max(300, len(pivot) * 30), xaxis_tickangle=-45)
    st.plotly_chart(fig2, width="stretch")

    # Drill-down
    st.subheader("Peer Drill-Down")
    peer_choice = st.selectbox("Select peer fund", ov["fund_name"].tolist(), key="overlap_drill")
    if peer_choice:
        # Build metadata lookup from all holdings (covers both Alquity and peer tickers)
        meta_cols = ["ticker", "short_name", "country", "gics_sector"]
        meta = df.drop_duplicates("ticker")[meta_cols].set_index("ticker")

        # Aggregate duplicate tickers per fund
        alq_w = df[df["is_alquity"] == 1].groupby("ticker")["weight"].sum().rename("Alquity %")
        peer_w = df[df["fund_name"] == peer_choice].groupby("ticker")["weight"].sum().rename("Peer %")

        merged = pd.DataFrame({"Alquity %": alq_w, "Peer %": peer_w}).fillna(0)
        merged = merged.join(meta)
        merged["Diff"] = merged["Alquity %"] - merged["Peer %"]
        merged = merged.reset_index().rename(columns={"index": "ticker"})
        merged = merged[["ticker", "short_name", "Alquity %", "country", "gics_sector", "Peer %", "Diff"]]
        merged = merged.sort_values("Diff", ascending=False, key=abs)
        show_df(merged.round(2))


def render_conviction(df):
    """Tab 3: Conviction / active positions."""
    conv = conviction_positions(df)
    if conv.empty:
        st.info("No conviction data.")
        return

    # Only Alquity holdings
    alq_conv = conv[conv["alquity_weight"] > 0].copy()

    st.subheader("Alquity Active Positions vs Peer Average")

    # Diverging bar chart - top 15 each direction
    top_ow = alq_conv.head(15)
    top_uw = alq_conv.tail(15)
    chart_data = pd.concat([top_ow, top_uw]).drop_duplicates("ticker")
    chart_data["label"] = chart_data.apply(
        lambda r: r["short_name"] if pd.notna(r["short_name"]) else r["ticker"], axis=1)
    chart_data = chart_data.sort_values("active_weight")

    fig = px.bar(
        chart_data, x="active_weight", y="label", orientation="h",
        color="active_weight", color_continuous_scale=["#d32f2f", "#f5f5f5", "#388e3c"],
        color_continuous_midpoint=0,
        labels={"active_weight": "Active Weight (%)", "label": ""},
        hover_data={"alquity_weight": ":.2f", "peer_avg_weight": ":.2f"},
    )
    fig.update_layout(height=max(400, len(chart_data) * 25), showlegend=False)
    st.plotly_chart(fig, width="stretch")

    # Scatter plot
    st.subheader("Alquity Weight vs Peer Average")
    scatter_data = alq_conv[alq_conv["peer_avg_weight"] > 0].copy()
    scatter_data["label"] = scatter_data.apply(
        lambda r: r["short_name"] if pd.notna(r["short_name"]) else r["ticker"], axis=1)
    fig2 = px.scatter(
        scatter_data, x="peer_avg_weight", y="alquity_weight",
        size=scatter_data["active_weight"].abs(), hover_name="label",
        color="active_weight", color_continuous_scale=["#d32f2f", "#f5f5f5", "#388e3c"],
        color_continuous_midpoint=0,
        labels={"peer_avg_weight": "Peer Avg Weight (%)", "alquity_weight": "Alquity Weight (%)"},
    )
    max_val = max(scatter_data["peer_avg_weight"].max(), scatter_data["alquity_weight"].max()) * 1.1
    fig2.add_shape(type="line", x0=0, y0=0, x1=max_val, y1=max_val, line=dict(dash="dash", color="gray"))
    st.plotly_chart(fig2, width="stretch")

    # Full table
    with st.expander("Full Active Positions Table"):
        display = alq_conv[["ticker", "short_name", "alquity_weight", "peer_avg_weight",
                            "active_weight", "peer_holder_count", "country", "gics_sector"]].copy()
        display.columns = ["Ticker", "Name", "Alquity %", "Peer Avg %", "Active Wt",
                           "Peer Holders", "Country", "Sector"]
        show_df(display.round(2))


def render_unique(df):
    """Tab 4: Unique and rare positions."""
    uniq = unique_positions(df)

    st.subheader("Alquity-Only Positions (No Peer Holds)")
    if uniq["alquity_unique"].empty:
        st.info("All Alquity holdings are shared with at least one peer.")
    else:
        u = uniq["alquity_unique"][["ticker", "short_name", "weight", "country", "gics_sector"]].copy()
        u.columns = ["Ticker", "Name", "Weight %", "Country", "Sector"]
        show_df(u.round(2))

    st.subheader("Rare Positions (Held by 0-2 Peers)")
    if uniq["alquity_rare"].empty:
        st.info("No rare positions.")
    else:
        r = uniq["alquity_rare"][["ticker", "short_name", "weight", "peer_count", "country", "gics_sector"]].copy()
        r.columns = ["Ticker", "Name", "Weight %", "Peer Count", "Country", "Sector"]
        show_df(r.round(2))



def render_peer_holdings(df, alq_name):
    """Tab: browse a single peer's full holdings, plus everything peers own that Alquity doesn't."""
    peers = df[df["is_alquity"] == 0]
    peer_names = sorted(peers["fund_name"].unique().tolist())

    st.subheader("Peer Holdings")
    if not peer_names:
        st.info("No peer funds in the current selection.")
    else:
        peer_choice = st.selectbox("Select peer", peer_names, key="peer_holdings_fund")
        p = peers[peers["fund_name"] == peer_choice][["ticker", "short_name", "weight", "country", "gics_sector"]].copy()
        p = p.sort_values("weight", ascending=False)
        p.columns = ["Ticker", "Name", "Weight %", "Country", "Sector"]
        st.caption(f"{peer_choice}: {len(p)} positions, {p['Weight %'].sum():.1f}% of portfolio")
        show_df(p.round(2))

    st.subheader("Peer Holdings Missing from Alquity")
    st.caption("Every stock held by at least one peer that Alquity does not own")
    m = peer_holdings_missing(df)
    if m.empty:
        st.success("Alquity holds every stock in the peer group.")
    else:
        m = m[["ticker", "short_name", "holder_count", "avg_weight", "country", "gics_sector"]].copy()
        m.columns = ["Ticker", "Name", "# Peers Holding", "Avg Weight %", "Country", "Sector"]
        show_df(m.round(2))


def render_consensus(df):
    """Tab 5: Consensus holdings across the peer group."""
    cons = consensus_holdings(df)
    if cons.empty:
        st.info("No consensus data.")
        return

    st.subheader("Most Widely Held Stocks")

    # Bar chart: top 20 by holder count
    top20 = cons.head(20).copy()
    top20["label"] = top20.apply(
        lambda r: r["short_name"] if pd.notna(r["short_name"]) else r["ticker"], axis=1)
    top20["color"] = top20["held_by_alquity"].map({True: "Held by Alquity", False: "Not held"})

    fig = px.bar(
        top20, x="label", y="num_holders", color="color",
        color_discrete_map={"Held by Alquity": "#1976d2", "Not held": "#e0e0e0"},
        labels={"num_holders": "# Funds Holding", "label": ""},
        hover_data={"avg_weight": ":.2f", "alquity_weight": ":.2f"},
    )
    fig.update_layout(xaxis_tickangle=-45, height=400)
    st.plotly_chart(fig, width="stretch")

    # Full table
    display = cons.head(30)[["ticker", "short_name", "num_holders", "pct_of_funds",
                              "avg_weight", "alquity_weight", "max_weight", "max_weight_fund",
                              "country", "gics_sector"]].copy()
    display.columns = ["Ticker", "Name", "# Holders", "% Funds", "Avg Wt %",
                        "Alquity Wt %", "Max Wt %", "Max Fund", "Country", "Sector"]
    show_df(display.round(2))


def render_country(df, alq_name):
    """Tab 6: Country allocation comparison."""
    ca = country_allocation(df)
    comp = ca["comparison"]

    if comp.empty:
        st.info("No country data.")
        return

    st.subheader("Country Allocation: Alquity vs Peer Average")

    # Grouped bar chart
    chart = comp.head(15).melt(id_vars="country", value_vars=["alquity_weight", "peer_avg_weight"],
                                var_name="source", value_name="weight")
    chart["source"] = chart["source"].map({"alquity_weight": "Alquity", "peer_avg_weight": "Peer Average"})
    fig = px.bar(chart, x="country", y="weight", color="source", barmode="group",
                 color_discrete_map={"Alquity": "#1976d2", "Peer Average": "#bdbdbd"},
                 labels={"weight": "Weight (%)", "country": ""})
    fig.update_layout(height=400)
    st.plotly_chart(fig, width="stretch")

    # Active weight table
    st.subheader("Active Country Bets")
    display = comp.copy()
    display.columns = ["Country", "Alquity %", "Peer Avg %", "Active Wt"]
    display = display.sort_values("Active Wt", ascending=False, key=abs)
    show_df(display.round(2))

    # Drill-down
    with st.expander("Country Drill-Down"):
        country_choice = st.selectbox("Select country", comp["country"].tolist(), key="country_drill")
        if country_choice:
            country_df = df[df["country"] == country_choice][["fund_name", "ticker", "short_name", "weight", "gics_sector"]].copy()
            country_df = country_df.sort_values(["fund_name", "weight"], ascending=[True, False])
            country_df.columns = ["Fund", "Ticker", "Name", "Weight %", "Sector"]
            show_df(country_df.round(2))


def render_sector(df, alq_name):
    """Tab 7: Sector allocation comparison."""
    sa = sector_allocation(df)
    comp = sa["comparison"]
    cov = sa["coverage"]

    if comp.empty:
        st.info("No sector data.")
        return

    # Coverage warning
    alq_cov = [v for k, v in cov.items() if "Alquity" in k]
    if alq_cov and alq_cov[0] < 90:
        st.warning(f"Sector data covers {alq_cov[0]}% of Alquity's portfolio weight. "
                   "Results may be incomplete — improve master_data coverage for accuracy.")

    st.subheader("Sector Allocation: Alquity vs Peer Average")

    chart = comp.melt(id_vars="gics_sector", value_vars=["alquity_weight", "peer_avg_weight"],
                      var_name="source", value_name="weight")
    chart["source"] = chart["source"].map({"alquity_weight": "Alquity", "peer_avg_weight": "Peer Average"})
    fig = px.bar(chart, x="gics_sector", y="weight", color="source", barmode="group",
                 color_discrete_map={"Alquity": "#1976d2", "Peer Average": "#bdbdbd"},
                 labels={"weight": "Weight (%)", "gics_sector": ""})
    fig.update_layout(xaxis_tickangle=-45, height=400)
    st.plotly_chart(fig, width="stretch")

    st.subheader("Active Sector Bets")
    display = comp.copy()
    display.columns = ["Sector", "Alquity %", "Peer Avg %", "Active Wt"]
    display = display.sort_values("Active Wt", ascending=False, key=abs)
    show_df(display.round(2))


def render_concentration_active(df, alq_name):
    """Tab 8: Concentration metrics and active share."""
    conc = concentration_metrics(df)
    ashr = active_share(df)

    # Active share headline
    c1, c2 = st.columns(2)
    c1.metric("Active Share vs Consensus", f"{ashr['vs_consensus']}%")
    avg_peer_as = ashr["vs_each_peer"]["active_share"].mean() if not ashr["vs_each_peer"].empty else 0
    c2.metric("Avg Active Share vs Peers", f"{avg_peer_as:.1f}%")

    # Concentration table
    st.subheader("Concentration Comparison")
    display = conc[["fund_name", "is_alquity", "num_positions", "top_5_weight",
                     "top_10_weight", "top_20_weight", "hhi", "effective_positions",
                     "max_position_name", "max_position_weight"]].copy()
    display.columns = ["Fund", "Alquity", "Positions", "Top 5 %", "Top 10 %", "Top 20 %",
                        "HHI", "Eff. Positions", "Max Holding", "Max %"]
    display["Alquity"] = display["Alquity"].map({1: "Yes", 0: ""})
    show_df(display.round(1))

    # Active share vs each peer - bar chart
    st.subheader("Active Share vs Each Peer")
    if not ashr["vs_each_peer"].empty:
        fig = px.bar(
            ashr["vs_each_peer"], x="active_share", y="fund_name", orientation="h",
            labels={"active_share": "Active Share (%)", "fund_name": ""},
            color="active_share", color_continuous_scale="Reds",
        )
        fig.update_layout(yaxis=dict(autorange="reversed"), height=max(300, len(ashr["vs_each_peer"]) * 30))
        st.plotly_chart(fig, width="stretch")

    # Top contributors to active share
    st.subheader("Top Active Share Contributors (vs Consensus)")
    if not ashr["top_contributors"].empty:
        tc = ashr["top_contributors"][["ticker", "short_name", "alquity_weight",
                                        "consensus_weight", "contribution"]].copy()
        tc.columns = ["Ticker", "Name", "Alquity Wt (norm) %", "Consensus Wt (norm) %", "Contribution"]
        show_df(tc.round(2))


def render_market_cap(df, alq_name):
    """Tab 9: Market cap bucket analysis."""
    mca = market_cap_analysis(df)
    comp = mca["comparison"]
    pavg = mca["peer_avg"]
    detail = mca["alquity_detail"]

    # Coverage note
    alq_df = df[df["is_alquity"] == 1]
    has_mc = alq_df["market_cap_usd"].notna().sum()
    total = len(alq_df)
    if has_mc < total:
        st.info(f"Market cap data available for {has_mc}/{total} Alquity holdings.")

    # Headline metrics from Alquity row
    alq_comp = comp[comp["is_alquity"] == 1]
    if not alq_comp.empty:
        c1, c2, c3 = st.columns(3)
        c1.metric("Large Cap (>=$10bn)", f"{alq_comp['Large Cap'].iloc[0]:.1f}%")
        c2.metric("Mid Cap ($2.5-10bn)", f"{alq_comp['Mid Cap'].iloc[0]:.1f}%")
        c3.metric("Small Cap (<$2.5bn)", f"{alq_comp['Small Cap'].iloc[0]:.1f}%")

    # Grouped bar: Alquity vs Peer Average
    st.subheader("Market Cap Allocation: Alquity vs Peer Average")
    chart = pavg[pavg["cap_bucket"] != "Unknown"].melt(
        id_vars="cap_bucket", value_vars=["alquity_weight", "peer_avg_weight"],
        var_name="source", value_name="weight",
    )
    chart["source"] = chart["source"].map({"alquity_weight": "Alquity", "peer_avg_weight": "Peer Average"})
    fig = px.bar(
        chart, x="cap_bucket", y="weight", color="source", barmode="group",
        color_discrete_map={"Alquity": "#1976d2", "Peer Average": "#bdbdbd"},
        labels={"weight": "Weight (%)", "cap_bucket": ""},
        category_orders={"cap_bucket": ["Large Cap", "Mid Cap", "Small Cap"]},
    )
    fig.update_layout(height=400)
    st.plotly_chart(fig, width="stretch")

    # Active weight table
    st.subheader("Active Market Cap Bets")
    active_display = pavg.copy()
    active_display.columns = ["Bucket", "Alquity %", "Peer Avg %", "Active Wt"]
    show_df(active_display.round(2))

    # All funds comparison table
    st.subheader("All Funds: Market Cap Breakdown")
    fund_display = comp.copy()
    fund_display["Fund"] = fund_display.apply(
        lambda r: r["fund_name"] + " (Alquity)" if r["is_alquity"] else r["fund_name"], axis=1)
    fund_display = fund_display[["Fund", "Large Cap", "Mid Cap", "Small Cap", "Unknown"]]
    show_df(fund_display.round(1))

    # Alquity holdings detail by bucket
    with st.expander("Alquity Holdings by Market Cap Bucket"):
        for bucket in ["Large Cap", "Mid Cap", "Small Cap", "Unknown"]:
            bucket_df = detail[detail["cap_bucket"] == bucket]
            if bucket_df.empty:
                continue
            st.markdown(f"**{bucket}** ({len(bucket_df)} positions, "
                        f"{bucket_df['weight'].sum():.1f}% total weight)")
            d = bucket_df[["ticker", "short_name", "weight", "market_cap_usd",
                           "country", "gics_sector"]].copy()
            d.columns = ["Ticker", "Name", "Weight %", "Mkt Cap ($M)", "Country", "Sector"]
            show_df(d.round(2))


def _old_view_table_html(rows: list[tuple], header_label: str, style: str = "holdings") -> str:
    """Build an HTML table string for old-view cards.
    rows: list of (name, pct_str) or (name, pct_str, change_indicator).
    style: 'holdings' (gray), 'sector' (purple), 'country' (blue-tinted).
    """
    styles = {
        "holdings": ("", "background-color:LightGray;", "border:1px solid gray;"),
        "sector": ("background-color:#f5eef8;", "background-color:#d7bde2;", "border:1px solid #f5eef8;"),
        "country": ("background-color:#eaf4fc;", "background-color:#a8d0e6;", "border:1px solid #eaf4fc;"),
    }
    bg, hdr_bg, border = styles.get(style, styles["holdings"])
    has_change = any(len(r) > 2 for r in rows)
    colspan = "3" if has_change else "2"

    lines = [f'<table style="{border}{bg}font-family:arial,sans-serif;font-size:9pt;'
             f'border-collapse:collapse;width:100%;" cellpadding="1" cellspacing="2">']
    lines.append(f'<tr style="{hdr_bg}border-bottom:1px solid #ddd;text-align:left;">'
                 f'<td colspan="{colspan}" style="padding:4px 6px;{hdr_bg}"><b>{header_label}</b></td></tr>')
    for row in rows:
        name, pct = row[0], row[1]
        if not name and not pct:
            # Empty padding row — maintain height
            empty_td = f'<td style="padding:4px 6px;">&nbsp;</td>' * (3 if has_change else 2)
            lines.append(f'<tr style="border-bottom:1px solid #ddd;">{empty_td}</tr>')
            continue
        change_html = ""
        if has_change and len(row) > 2 and row[2]:
            change_html = f'<td style="padding:1px 4px;white-space:nowrap;font-size:8pt;">{row[2]}</td>'
        elif has_change:
            change_html = '<td style="padding:1px 4px;"></td>'
        lines.append(f'<tr style="border-bottom:1px solid #ddd;text-align:left;">'
                     f'<td style="padding:4px 6px;">{name}</td>'
                     f'<td style="padding:4px 6px;white-space:nowrap;text-align:right;">{pct}</td>'
                     f'{change_html}</tr>')
    lines.append('</table>')
    return "\n".join(lines)


def render_old_view(df, alq_name):
    """Tab 9: Old-style card view showing Top 10, Sectors, Country for each fund."""

    # Order: Alquity first, then peers alphabetically
    funds = [alq_name] + sorted(
        [f for f in df["fund_name"].unique() if f != alq_name]
    )

    for fund_name in funds:
        fund_df = df[df["fund_name"] == fund_name].copy()
        if fund_df.empty:
            continue

        is_alq = fund_name == alq_name

        # Aggregate duplicate tickers
        agg = fund_df.groupby("ticker").agg(
            weight=("weight", "sum"),
            short_name=("short_name", "first"),
            gics_sector=("gics_sector", "first"),
            country=("country", "first"),
        ).reset_index()
        agg = agg.sort_values("weight", ascending=False)

        # Top 10 holdings
        top10 = agg.head(10)
        h_rows = []
        for _, row in top10.iterrows():
            name = row["short_name"] if pd.notna(row["short_name"]) and row["short_name"] else row["ticker"]
            h_rows.append((name, f"{row['weight']:.2f}%"))

        # Sector breakdown
        sector_df = agg[agg["gics_sector"].notna() & (agg["gics_sector"] != "")]
        sectors = sector_df.groupby("gics_sector")["weight"].sum().sort_values(ascending=False).reset_index()
        s_rows = [(r["gics_sector"], f"{r['weight']:.2f}%") for _, r in sectors.iterrows()]

        # Country breakdown
        country_df = agg[agg["country"].notna() & (agg["country"] != "")]
        countries = country_df.groupby("country")["weight"].sum().sort_values(ascending=False).reset_index()
        c_rows = [(r["country"], f"{r['weight']:.2f}%") for _, r in countries.iterrows()]

        # Header - dark for Alquity, slightly lighter for peers
        hdr_bg = "#535050" if is_alq else "#6b6b6b"
        tag = " (Alquity)" if is_alq else ""
        st.markdown(
            f'<div style="background-color:{hdr_bg};padding:10px;color:white;'
            f'font-family:arial,sans-serif;font-size:10pt;font-weight:bold;'
            f'margin-top:16px;border-radius:4px 4px 0 0;">'
            f'{fund_name}{tag}</div>',
            unsafe_allow_html=True,
        )

        # 3 columns: Top 10 | Sectors | Country
        col_h, col_s, col_c = st.columns(3)
        with col_h:
            st.markdown("**Top 10 Holdings**")
            st.markdown(_old_view_table_html(h_rows, "Top 10", style="holdings"), unsafe_allow_html=True)
        with col_s:
            st.markdown("**Sectors**")
            st.markdown(_old_view_table_html(s_rows, "GICS Sector", style="sector"), unsafe_allow_html=True)
        with col_c:
            st.markdown("**Country / Region**")
            st.markdown(_old_view_table_html(c_rows, "Country", style="country"), unsafe_allow_html=True)



def _normalize_ft_fund_name(name: str) -> str:
    """Normalize FT fund names for consistent matching across snapshots."""
    # Fix Nomura unicode/encoding variants
    name = name.replace(" ? ", " - ")
    name = name.replace("\u2013", "-").replace("\u2014", "-")
    return FT_NAME_ALIASES.get(name, name)


# Funds to exclude from Old View (duplicates in historical data)
_OLD_VIEW_EXCLUDE = {
    "Nomura Funds Ireland plc - India Equity Fund Class A USD",
}


def _change_indicator(current: float, previous: float) -> str:
    """Return a subtle HTML change indicator comparing current vs previous percentage."""
    diff = current - previous
    if abs(diff) < 0.005:
        return ""
    if diff > 0:
        return f'<span style="color:#4caf50;font-size:8pt;">+{diff:.1f}&#x25B2;</span>'
    return f'<span style="color:#e53935;font-size:8pt;">{diff:.1f}&#x25BC;</span>'


def _new_entry_indicator() -> str:
    return '<span style="color:#4caf50;font-size:8pt;">new</span>'


_CO_SUFFIX_RE = re.compile(
    r'\b(?:limited|ltd|incorporated|inc|corporation|corp|company|co|plc|'
    r'holdings|hldgs|group|grp|llc|llp|ag|se|nv|sa)\b\.?',
    re.IGNORECASE,
)
_LEADING_THE_RE = re.compile(r'^the\s+', re.IGNORECASE)
_PUNCT_RE = re.compile(r'[\s,\.\-/]+')


def _normalize_company_name(name) -> str:
    """Normalize a holding name for cross-snapshot comparison.
    Strips corporate suffixes (Ltd/Limited/Inc/PLC/etc), leading 'The',
    punctuation, and case — so 'HDFC Bank Ltd' == 'HDFC Bank Limited'.
    Maps '&' to 'and' so 'Mahindra & Mahindra' == 'Mahindra and Mahindra'."""
    if not isinstance(name, str) or not name:
        return ""
    s = name.replace('&', ' and ')
    s = _CO_SUFFIX_RE.sub('', s)
    s = _LEADING_THE_RE.sub('', s.strip())
    s = _PUNCT_RE.sub(' ', s).strip().lower()
    return s


def _build_rows_with_changes(current_df, prev_df, category: str):
    """Build table rows with change indicators vs the previous snapshot.
    Returns list of (name, pct_str, change_html) tuples.
    Uses normalized names for matching so 'HDFC Bank Ltd' matches 'HDFC Bank Limited'.
    """
    cur = current_df[current_df["category"] == category].sort_values("percentage", ascending=False)
    if cur.empty:
        return []

    prev_lookup = {}
    if prev_df is not None and not prev_df.empty:
        prev_cat = prev_df[prev_df["category"] == category]
        for nm, pct in zip(prev_cat["name"], prev_cat["percentage"]):
            key = _normalize_company_name(nm)
            if key:
                prev_lookup[key] = pct

    rows = []
    for _, r in cur.iterrows():
        pct_str = f"{r['percentage']:.2f}%"
        change = ""
        if prev_lookup:
            key = _normalize_company_name(r["name"])
            if key in prev_lookup:
                change = _change_indicator(r["percentage"], prev_lookup[key])
            else:
                change = _new_entry_indicator()
        rows.append((r["name"], pct_str, change))
    return rows


@st.cache_data(ttl=600)
def _load_config() -> dict:
    try:
        with open("config.yaml", "r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    except Exception:  # noqa: BLE001 - dashboard must still render without config
        return {}


def _source_peer_sets(cfg: dict) -> list:
    return list((cfg.get("top10_sources") or {}).get("peer_sets") or [])


def _rows_from_candidate(cand, prev_cand, pad_to: int = 0):
    """(name, pct_str, change_html) rows for a chosen candidate, with change vs the previous
    column only when it came from the same source."""
    rows = []
    prev_lookup = {}
    same_source = prev_cand is not None and prev_cand.source == cand.source
    if same_source:
        keyfn = _normalize_company_name if cand.block == "Top 10" else (lambda s: str(s).strip().lower())
        prev_lookup = {keyfn(n): p for n, p in prev_cand.rows}
    for name, pct in cand.rows:
        change = ""
        if prev_lookup:
            k = _normalize_company_name(name) if cand.block == "Top 10" else str(name).strip().lower()
            change = _change_indicator(float(pct), prev_lookup[k]) if k in prev_lookup else _new_entry_indicator()
        rows.append((name, f"{float(pct):.2f}%", change))
    while len(rows) < pad_to:
        rows.append(("", "", ""))
    return rows


def _caption(text: str, warn: bool = False) -> str:
    color = "#b26a00" if warn else "#666"
    return f'<div style="font-family:arial,sans-serif;font-size:8pt;color:{color};margin:2px 0 4px 0;">{text}</div>'


def _top10_groups(funds: dict, groups: dict, sel_groups: list) -> tuple:
    """Apply the sidebar Peer Group selection to the Top 10 tab, whose funds carry FT names.

    funds: {fund_name: is_alquity}. Returns (funds to show, {fund: group}); Alquity funds always stay.
    Writes a caption naming the group and any of its funds the tab has no data for."""
    if not groups:
        return list(funds), {}
    keys = {isin: name for isin, name in
            ((i, _normalize_ft_fund_name(n)) for i, n in _ft_names_by_isin(DB_PATH).items()) if name in funds}
    keys.update({f: f for f in funds})
    fund_group, missing = resolve(groups, keys)
    if not sel_groups:
        return list(funds), fund_group
    shown = [f for f in funds if funds[f] or fund_group.get(f) in sel_groups]
    note = (f"Peer group: **{' + '.join(sel_groups)}** · {sum(1 for f in shown if not funds[f])} peer funds. "
            "This tab follows the Peer Group selection, not Filter Peers.")
    absent = [lbl for g in sel_groups for lbl in missing.get(g, [])]
    if absent:
        note += " No data yet for: " + ", ".join(absent) + "."
    st.caption(note)
    return shown, fund_group


def _group_tag(fund: str, fund_group: dict) -> str:
    return f" · {fund_group[fund]}" if fund in fund_group else ""


def render_top10_sources(peer_set: str, cfg: dict, groups=None, sel_groups=None):
    """Top 10 tab driven by source selection (factsheet / Bloomberg / FT), see source_select.py.
    Same side-by-side date layout as the FT view, with the chosen source and as-of date under
    each table and the full candidate list in an expander."""
    ft_snaps = get_ft_snapshots(DB_PATH)[:3]
    if not ft_snaps:
        st.warning("No FT data available.")
        return
    cfg_funds = [f["fund"] for f in cfg.get("factsheets", []) or [] if f.get("peer_set") == peer_set]
    rules = cfg.get("source_rules", []) or []
    snaps = list(reversed(ft_snaps))  # oldest -> newest
    sels = []
    for i, s in enumerate(snaps):
        prev_id = snaps[i - 1]["snapshot_id"] if i > 0 else None
        sels.append(select_all(DB_PATH, s["snapshot_id"], peer_set, cfg_funds, prev_id))
    ft_regions = {}
    for s in snaps:
        d = load_ft_snapshot_data(DB_PATH, s["snapshot_id"], peer_set=peer_set)
        if not d.empty:
            d["fund_name"] = d["fund_name"].apply(_normalize_ft_fund_name)
            ft_regions[s["snapshot_id"]] = d[d["category"] == "Regions"]

    date_labels = [s["snapshot_date"] for s in snaps]
    st.caption(f"Run dates: {', '.join(date_labels)} (oldest → newest). Each table names its source and portfolio date. "
               f"Rule: valid → complete → latest as-of → factsheet, Bloomberg, FT. Alquity funds use internal holdings.")

    funds = {}
    for sel in sels:
        for (fund, _), s in sel.items():
            if fund in _OLD_VIEW_EXCLUDE:
                continue
            funds.setdefault(fund, any(c.is_alquity for c in s.candidates))
    ordered = sorted(funds, key=lambda f: (not funds[f], f))
    ordered, fund_group = _top10_groups({f: funds[f] for f in ordered}, groups, sel_groups)

    for fund in ordered:
        is_alq = funds[fund]
        hdr_bg = "#535050" if is_alq else "#6b6b6b"
        st.markdown(
            f'<div style="background-color:{hdr_bg};padding:10px;color:white;font-family:arial,sans-serif;'
            f'font-size:10pt;font-weight:bold;margin-top:16px;border-radius:4px 4px 0 0;">'
            f'{fund}{" (Alquity)" if is_alq else ""}{_group_tag(fund, fund_group)}</div>', unsafe_allow_html=True)
        cols = st.columns(len(snaps))
        for d_idx, s in enumerate(snaps):
            sel = sels[d_idx]
            prev_sel = sels[d_idx - 1] if d_idx > 0 else {}
            with cols[d_idx]:
                parts = [f'<div style="font-family:arial,sans-serif;font-size:10pt;font-weight:bold;margin-bottom:6px;">'
                         f'{s["snapshot_date"]}</div>']
                for block, style, pad in (("Top 10", "holdings", 10), ("Sectors", "sector", 0), ("Countries", "country", 0)):
                    cur = sel.get((fund, block))
                    prev = prev_sel.get((fund, block)) if prev_sel else None
                    if block != "Top 10":
                        parts.append('<div style="margin-top:8px;"></div>')
                    if cur is None or cur.chosen is None:
                        reason = cur.reason if cur else "no data"
                        parts.append(_old_view_table_html([("", "", "")] * (pad or 1), block, style=style))
                        parts.append(_caption(f"Not shown: {reason}", warn=True))
                        continue
                    prev_c = prev.chosen if prev else None
                    rows = _rows_from_candidate(cur.chosen, prev_c, pad_to=pad)
                    parts.append(_old_view_table_html(rows, block, style=style))
                    warn = any(f.startswith(("stale_warn", "incomplete_only", "sister_vehicle", "conflict")) for f in cur.flags)
                    note = cur.chosen.label
                    if prev_c is not None and prev_c.source != cur.chosen.source:
                        note += f" · source changed from {prev_c.source}, arrows paused"
                    parts.append(_caption(note, warn=warn))
                reg = ft_regions.get(s["snapshot_id"])
                if reg is not None and not reg[reg["fund_name"] == fund].empty:
                    r_rows = [(n, f"{p:.2f}%", "") for n, p in
                              reg[reg["fund_name"] == fund].sort_values("percentage", ascending=False)[["name", "percentage"]].values]
                    parts.append('<div style="margin-top:8px;"></div>')
                    parts.append(_old_view_table_html(r_rows, "Regions (FT)", style="country"))
                    parts.append(_caption("FT · Morningstar regions · as at " + str(reg[reg["fund_name"] == fund]["date_of_data"].iloc[0])))
                st.markdown("\n".join(parts), unsafe_allow_html=True)
        latest = sels[-1]
        with st.expander(f"Sources considered for {fund} ({snaps[-1]['snapshot_date']})"):
            lines = []
            for block in ("Top 10", "Countries", "Sectors"):
                sel = latest.get((fund, block))
                if not sel:
                    continue
                lines.append(f"**{block}** → {sel.chosen.label if sel.chosen else 'nothing shown'} ({sel.reason})")
                for c in sorted(sel.candidates, key=lambda c: (c.as_of or "", c.source), reverse=True):
                    status = ("✓ " if c.valid else "✗ invalid: " + c.valid_reason + " ") + ("complete" if c.complete else "incomplete: " + c.complete_reason)
                    lines.append(f"- {c.label}: {status}, {len(c.rows)} rows")
                flagged = [f for f in sel.flags]
                if flagged:
                    lines.append("- flags: " + ", ".join(flagged))
            st.markdown("\n".join(lines))


def render_old_view_ft(peer_set: str, bbg_snap: int, groups=None, sel_groups=None):
    """Top 10 tab with side-by-side date columns (last 3 months of FT data)."""
    cfg = _load_config()
    if peer_set in _source_peer_sets(cfg):
        render_top10_sources(peer_set, cfg, groups, sel_groups)
        return
    ft_snaps = get_ft_snapshots(DB_PATH)
    if not ft_snaps:
        st.warning("No FT data available.")
        return

    # Take at most 3 most recent FT snapshots
    ft_snaps = ft_snaps[:3]

    # Load data for each snapshot, normalizing fund names
    snap_data = []
    for snap in ft_snaps:
        data = load_ft_snapshot_data(DB_PATH, snap["snapshot_id"], peer_set=peer_set)
        if not data.empty:
            data["fund_name"] = data["fund_name"].apply(_normalize_ft_fund_name)
            data = data[~data["fund_name"].isin(_OLD_VIEW_EXCLUDE)]
            snap_data.append({"snap": snap, "data": data})

    if not snap_data:
        st.warning("No FT data for this peer set.")
        return

    # Reverse: oldest on left, newest on right
    snap_data = list(reversed(snap_data))

    n_dates = len(snap_data)
    date_labels = [s["snap"]["snapshot_date"] for s in snap_data]
    st.caption(f"Source: FT.com data — {', '.join(date_labels)} (oldest → newest)")

    # Collect all fund names across all snapshots, preserving Alquity-first order
    all_funds = {}  # fund_name -> is_alquity
    for sd in snap_data:
        for _, row in sd["data"].drop_duplicates("fund_name").iterrows():
            fn = row["fund_name"]
            if fn not in all_funds:
                all_funds[fn] = row["is_alquity"]

    alq_funds = sorted([f for f, a in all_funds.items() if a == 1])
    peer_funds = sorted([f for f, a in all_funds.items() if a == 0])
    funds, fund_group = _top10_groups({f: all_funds[f] == 1 for f in alq_funds + peer_funds}, groups, sel_groups)

    for fund_name in funds:
        is_alq = all_funds[fund_name] == 1

        hdr_bg = "#535050" if is_alq else "#6b6b6b"
        tag = " (Alquity)" if is_alq else ""
        st.markdown(
            f'<div style="background-color:{hdr_bg};padding:10px;color:white;'
            f'font-family:arial,sans-serif;font-size:10pt;font-weight:bold;'
            f'margin-top:16px;border-radius:4px 4px 0 0;">'
            f'{fund_name}{tag}{_group_tag(fund_name, fund_group)}</div>',
            unsafe_allow_html=True,
        )

        cols = st.columns(n_dates)

        # Check if any date has Regions data for this fund
        has_regions = any(
            not sd["data"][(sd["data"]["fund_name"] == fund_name) & (sd["data"]["category"] == "Regions")].empty
            for sd in snap_data
        )

        for d_idx, sd in enumerate(snap_data):
            fund_df = sd["data"][sd["data"]["fund_name"] == fund_name]
            date_label = sd["snap"]["snapshot_date"]

            # Previous snapshot for change comparison (one column to the left)
            prev_df = None
            if d_idx > 0:
                prev_sd = snap_data[d_idx - 1]
                prev_df = prev_sd["data"][prev_sd["data"]["fund_name"] == fund_name]

            with cols[d_idx]:
                # Build one combined HTML block for alignment across columns
                html_parts = [f'<div style="font-family:arial,sans-serif;font-size:10pt;'
                              f'font-weight:bold;margin-bottom:6px;">{date_label}</div>']

                h_rows = _build_rows_with_changes(fund_df, prev_df, "Holdings")
                # Pad holdings to 10 rows so sector tables align
                while len(h_rows) < 10:
                    h_rows.append(("", "", ""))
                html_parts.append(_old_view_table_html(h_rows, "Top 10 Holdings", style="holdings"))

                s_rows = _build_rows_with_changes(fund_df, prev_df, "Sectors")
                if s_rows:
                    html_parts.append('<div style="margin-top:8px;"></div>')
                    html_parts.append(_old_view_table_html(s_rows, "Sectors", style="sector"))

                if has_regions:
                    r_rows = _build_rows_with_changes(fund_df, prev_df, "Regions")
                    html_parts.append('<div style="margin-top:8px;"></div>')
                    if r_rows:
                        html_parts.append(_old_view_table_html(r_rows, "Regions (FT)", style="country"))
                    else:
                        html_parts.append('<div style="height:20px;"></div>')

                st.markdown("\n".join(html_parts), unsafe_allow_html=True)


if __name__ == "__main__":
    main()
