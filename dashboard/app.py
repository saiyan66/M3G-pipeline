"""Serve the MarketPulse daily fact mart in Streamlit."""

import plotly.graph_objects as go
import polars as pl
import streamlit as st
from plotly.subplots import make_subplots

from pipelines.config import FACT_DAILY_PATH


def build_history_chart(history: pl.DataFrame, currency: str) -> go.Figure:
    """Plot the selected rows on a shared trading-date axis."""
    dates = history["date"].to_list()
    line_mode = "markers" if history.height == 1 else "lines"
    chart = make_subplots(
        rows=4,
        cols=1,
        shared_xaxes=True,
        row_heights=[0.46, 0.18, 0.18, 0.18],
        vertical_spacing=0.07,
        subplot_titles=(
            "Adjusted close and moving averages",
            "Daily return",
            "14-session RSI",
            "20-session volatility",
        ),
    )

    for column, label, color, dash in (
        ("close", "Adjusted close", "#2563EB", "solid"),
        ("sma_50", "SMA 50", "#D97706", "dash"),
        ("sma_200", "SMA 200", "#0F766E", "dot"),
    ):
        chart.add_trace(
            go.Scatter(
                x=dates, y=history[column].to_list(), name=label, mode=line_mode,
                line={"color": color, "dash": dash, "width": 2}, hovertemplate="%{y:,.2f}",
            ),
            row=1, col=1,
        )

    chart.add_trace(
        go.Bar(
            x=dates, y=history["daily_return"].to_list(), name="Daily return",
            marker_color="#527BA8", hovertemplate="%{y:.2%}", showlegend=False,
        ),
        row=2, col=1,
    )
    chart.add_trace(
        go.Scatter(
            x=dates, y=history["rsi_14"].to_list(), name="RSI 14", mode=line_mode,
            line={"color": "#7C3AED"}, hovertemplate="%{y:.2f}", showlegend=False,
        ),
        row=3, col=1,
    )
    chart.add_trace(
        go.Scatter(
            x=dates, y=history["volatility_20"].to_list(), name="Volatility 20", mode=line_mode,
            line={"color": "#0F766E"}, hovertemplate="%{y:.2%}", showlegend=False,
        ),
        row=4, col=1,
    )

    chart.update_yaxes(title_text=currency, row=1, col=1)
    chart.update_yaxes(tickformat=".1%", row=2, col=1)
    chart.update_yaxes(range=[0, 100], row=3, col=1)
    chart.update_yaxes(tickformat=".1%", row=4, col=1)
    chart.update_annotations(x=0, xanchor="left", font_size=14)
    chart.update_layout(
        height=740,
        hovermode="x unified",
        legend={"orientation": "h", "y": 1.07},
        margin={"l": 8, "r": 16, "t": 68, "b": 20},
    )
    return chart


def show_dashboard() -> None:
    st.set_page_config(page_title="MarketPulse", layout="wide")
    st.title("MarketPulse")

    if not FACT_DAILY_PATH.is_file():
        st.error("The daily fact file is missing. Run `python -m pipelines.assets.marts` first.")
        return

    daily = pl.read_parquet(FACT_DAILY_PATH)
    if daily.is_empty():
        st.info("The daily fact file has no trading observations.")
        return

    companies = dict(daily.select("ticker", "company_name").unique().sort("ticker").iter_rows())
    ticker_control, date_control = st.columns([1, 2])
    ticker = ticker_control.selectbox(
        "Ticker", list(companies), format_func=lambda symbol: f"{symbol} · {companies[symbol]}"
    )
    history = daily.filter(pl.col("ticker") == ticker).sort("date")
    first_date, last_date = history["date"][0], history["date"][-1]
    date_range = date_control.date_input(
        "Trading date range",
        value=(first_date, last_date),
        min_value=first_date,
        max_value=last_date,
        format="YYYY-MM-DD",
        key=f"dates_{ticker}",
    )
    if len(date_range) != 2:
        st.info("Choose a start and end date.")
        return

    start_date, end_date = date_range
    selected = history.filter(pl.col("date").is_between(start_date, end_date))
    if selected.is_empty():
        st.info("There are no trading observations in this date range.")
        return

    latest = selected.row(-1, named=True)
    currency = latest["currency"]
    st.subheader(f"{latest['company_name']} ({ticker})")
    st.caption(f"{latest['sector']} · {latest['exchange']} · {currency}")
    st.markdown(f"**Latest trading day in range** · {latest['date']:%d %b %Y}")

    close, daily_return, rsi = latest["close"], latest["daily_return"], latest["rsi_14"]
    price_card, return_card, rsi_card = st.columns(3)
    price_card.metric("Adjusted close", f"{close:,.2f} {currency}" if close is not None else "—")
    return_card.metric("Daily return", f"{daily_return:+.2%}" if daily_return is not None else "—")
    rsi_card.metric("RSI 14", f"{rsi:.2f}" if rsi is not None else "—")
    st.plotly_chart(build_history_chart(selected, currency), config={"displaylogo": False})

    with st.expander("Daily observations"):
        st.dataframe(
            selected.select(
                "date", "open", "high", "low", "close", "volume",
                "daily_return", "sma_50", "sma_200", "rsi_14", "volatility_20",
            ).sort("date", descending=True),
            hide_index=True,
            column_config={
                "daily_return": st.column_config.NumberColumn("Daily return", format="percent"),
                "volatility_20": st.column_config.NumberColumn("Volatility 20", format="percent"),
            },
        )


if __name__ == "__main__":
    show_dashboard()
