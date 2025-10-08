# ...existing code...
import streamlit as st
import requests
import time
import pandas as pd

API_BASE = "http://localhost:8000"  # your FastAPI backend

st.set_page_config(page_title="Matching Engine", layout="wide")
st.title("📈 Matching Engine UI")

# ---- Place Order ----
st.sidebar.header("Place Order")
symbol = st.sidebar.text_input("Symbol", value="TEST")
order_type = st.sidebar.selectbox("Order Type", ["limit", "market", "ioc", "fok"])
side = st.sidebar.selectbox("Side", ["buy", "sell"])
price = st.sidebar.number_input("Price", min_value=0.0, format="%.2f")
qty = st.sidebar.number_input("Quantity", min_value=0.0, format="%.2f")

last_order_response = None  # to display later

if st.sidebar.button("Submit Order"):
    payload = {
        "symbol": symbol,
        "order_type": order_type,
        "side": side,
        "quantity": str(qty)
    }
    # include price only for limit orders
    if order_type == "limit":
        payload["price"] = str(price)
    try:
        res = requests.post(f"{API_BASE}/order", json=payload, timeout=5)
        if res.status_code == 200:
            st.sidebar.success("✅ Order placed")
        # else:
        #     st.sidebar.error(f"❌ Failed to place order: {res.status_code}")
        # last_order_response = res.json()
    except Exception as e:
        st.sidebar.error(f"❌ Error contacting backend: {e}")
        last_order_response = {"error": str(e)}

# ---- Live Orderbook ----
st.subheader("📊 Order Book")

def fetch_orderbook(symbol):
    try:
        res = requests.get(f"{API_BASE}/orderbook/{symbol}", timeout=5)
        if res.status_code == 200:
            return res.json()
    except Exception as e:
        st.error(f"Backend not reachable: {e}")
    return {"bids": [], "asks": [], "last_traded_price": None}

orderbook = fetch_orderbook(symbol)

# show last traded price prominently
last_price = orderbook.get("last_traded_price")
if last_price:
    st.metric(label="Last Traded Price", value=last_price)
else:
    st.markdown("**Last Traded Price:** —")

col1, col2 = st.columns(2)

with col1:
    st.markdown("### 🟢 Bids")
    if orderbook.get("bids"):
        bids_df = pd.DataFrame(orderbook["bids"], columns=["price", "quantity"])
        st.dataframe(bids_df)
    else:
        st.info("No bids yet")

with col2:
    st.markdown("### 🔴 Asks")
    if orderbook.get("asks"):
        asks_df = pd.DataFrame(orderbook["asks"], columns=["price", "quantity"])
        st.dataframe(asks_df)
    else:
        st.info("No asks yet")

# ---- Trades ----
st.subheader("💹 Recent Trades")
st.info("Trades are delivered via WebSocket in the backend (see ws_trades / ws_marketdata in app.py).")

# ---- Debug: Show Last API Responses ----
st.subheader("🔍 Debug Info")

if last_order_response:
    st.markdown("**Last Order API Response:**")
    st.json(last_order_response)

st.markdown("**Last Orderbook API Response:**")
st.json(orderbook)

# Auto-refresh every 3 sec
time.sleep(3)
st.rerun()
# ...existing code...