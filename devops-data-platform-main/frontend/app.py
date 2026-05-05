import streamlit as st
import requests
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from datetime import datetime
import uuid
import os

API_URL = os.getenv('API_URL', 'http://api:8000')


st.set_page_config(
    page_title="Product Price Comparison Platform",
    page_icon="🛒",
    layout="wide"
)

if 'session_id' not in st.session_state:
    st.session_state.session_id = str(uuid.uuid4())

if 'search_results' not in st.session_state:
    st.session_state.search_results = []

with st.sidebar:
    st.title("🛒 Price Comparison")
    st.write(f"**Session ID:** `{st.session_state.session_id[:8]}...`")
    st.divider()

    page = st.radio(
        "Navigation",
        ["🔍 Search Products", "⭐ Watchlist", "🛍️ Shopping List", "📊 Dashboard"]
    )

st.title("Product Price Comparison Platform")
st.markdown("### Find the best prices across multiple stores")


if page == "🔍 Search Products":
    col1, col2 = st.columns([3, 1])

    with col1:
        search_query = st.text_input(
            "Search for a product",
            placeholder="e.g., iPhone, MacBook, Nike shoes...",
            key="search_input"
        )

    with col2:
        search_button = st.button("🔍 Search", type="primary", use_container_width=True)

    if search_button and search_query:
        with st.spinner("Searching..."):
            try:
                response = requests.post(
                    f"{API_URL}/search",
                    json={"query": search_query, "session_id": st.session_state.session_id}
                )

                if response.status_code == 200:
                    data = response.json()
                    st.session_state.search_results = data['results']
                    st.success(f"Found {data['count']} results!")
                else:
                    st.error("Search failed. Please try again.")
            except Exception as e:
                st.error(f"Error: {str(e)}")

    if st.session_state.search_results:
        st.divider()
        st.subheader("Search Results")
        df = pd.DataFrame(st.session_state.search_results)
        product_groups = df.groupby('product_name')

        for product_name, group in product_groups:
            with st.expander(f"📦 {product_name}", expanded=True):
                col1, col2 = st.columns([3, 1])

                with col1:
                    for idx, row in group.iterrows():
                        col_a, col_b, col_c = st.columns([2, 1, 1])

                        with col_a:
                            st.write(f"**{row['store']}**")
                        with col_b:
                            st.write(f"TG{row['price']:.2f}")
                        with col_c:
                            if st.button("Add to List", key=f"add_{row['id']}"):
                                try:
                                    requests.post(
                                        f"{API_URL}/shopping-list",
                                        json={
                                            "session_id": st.session_state.session_id,
                                            "product_id": row['id'],
                                            "product_name": row['product_name'],
                                            "store": row['store'],
                                            "price": row['price']
                                        }
                                    )
                                    st.success("Added to shopping list!")
                                except:
                                    st.error("Failed to add")

                with col2:
                    # Price comparison chart
                    fig = px.bar(
                        group,
                        x='store',
                        y='price',
                        title='Price Comparison',
                        labels={'price': 'Price (TG)', 'store': 'Store'}
                    )
                    fig.update_layout(height=250)
                    st.plotly_chart(fig, use_container_width=True)

                    # Best price
                    best_price_row = group.loc[group['price'].idxmin()]
                    st.success(f"💰 Best Price: **TG{best_price_row['price']:.2f}** at {best_price_row['store']}")

                    # Watch button
                    if st.button(f"👁️ Watch {product_name}", key=f"watch_{best_price_row['id']}"):
                        try:
                            requests.post(
                                f"{API_URL}/watchlist",
                                json={
                                    "session_id": st.session_state.session_id,
                                    "product_id": int(best_price_row['id'])
                                }
                            )
                            st.success("Added to watchlist!")
                        except:
                            st.error("Failed to add to watchlist")

        st.divider()
        st.subheader("💡 You Might Also Like")

        try:
            response = requests.get(f"{API_URL}/recommendations/{st.session_state.session_id}")
            if response.status_code == 200:
                recommendations = response.json()['recommendations']

                if recommendations:
                    cols = st.columns(5)
                    for idx, rec in enumerate(recommendations[:5]):
                        with cols[idx]:
                            st.write(f"**{rec['product_name'][:20]}...**" if len(
                                rec['product_name']) > 20 else f"**{rec['product_name']}**")
                            st.write(f"TG{rec['price']:.2f}")
                            st.caption(rec['store'])
                else:
                    st.info("Search more products to get recommendations!")
        except:
            pass

# Page: Watchlist
elif page == "⭐ Watchlist":
    st.subheader("⭐ Your Watchlist")
    st.write("Products you're tracking for price changes")

    try:
        response = requests.get(f"{API_URL}/watchlist/{st.session_state.session_id}")
        if response.status_code == 200:
            watchlist = response.json()['watchlist']

            if watchlist:
                for item in watchlist:
                    with st.container():
                        col1, col2, col3, col4 = st.columns([3, 1, 1, 1])

                        with col1:
                            st.write(f"**{item['product_name']}**")
                            st.caption(f"Store: {item['store']}")

                        with col2:
                            st.write(f"Marked: TG{item['marked_price']:.2f}")

                        with col3:
                            if item['price_changed']:
                                if item['current_price'] < item['marked_price']:
                                    st.success(f"Current: TG{item['current_price']:.2f} 📉")
                                else:
                                    st.error(f"Current: TG{item['current_price']:.2f} 📈")
                            else:
                                st.write(f"Current: TG{item['current_price']:.2f}")

                        with col4:
                            if st.button("Remove", key=f"remove_watch_{item['id']}"):
                                requests.delete(
                                    f"{API_URL}/watchlist/{st.session_state.session_id}/{item['id']}"
                                )
                                st.rerun()

                        st.divider()
            else:
                st.info("Your watchlist is empty. Search for products and add them to your watchlist!")
    except Exception as e:
        st.error(f"Error loading watchlist: {str(e)}")

    # Check notifications
    try:
        response = requests.get(f"{API_URL}/notifications/{st.session_state.session_id}")
        if response.status_code == 200:
            notifications = response.json()['notifications']

            if notifications:
                st.subheader("🔔 Price Change Notifications")
                for notif in notifications:
                    if notif['new_price'] < notif['marked_price']:
                        st.success(
                            f"✅ Price drop on **{notif['product_name']}** at {notif['store']}: "
                            f"TG{notif['marked_price']:.2f} → TG{notif['new_price']:.2f}"
                        )
                    else:
                        st.warning(
                            f"⚠️ Price increase on **{notif['product_name']}** at {notif['store']}: "
                            f"TG{notif['marked_price']:.2f} → TG{notif['new_price']:.2f}"
                        )
    except:
        pass

# Page: Shopping List
elif page == "🛍️ Shopping List":
    st.subheader("🛍️ Your Shopping List")

    try:
        response = requests.get(f"{API_URL}/shopping-list/{st.session_state.session_id}")
        if response.status_code == 200:
            data = response.json()
            shopping_list = data['shopping_list']
            total_price = data['total_price']

            if shopping_list:
                # Summary
                col1, col2, col3 = st.columns(3)
                with col1:
                    st.metric("Total Items", len(shopping_list))
                with col2:
                    purchased_count = sum(1 for item in shopping_list if item['purchased'])
                    st.metric("Purchased", purchased_count)
                with col3:
                    st.metric("Total Price", f"TG{total_price:.2f}")

                st.divider()

                # Items
                for item in shopping_list:
                    col1, col2, col3, col4, col5 = st.columns([3, 1, 1, 1, 1])

                    with col1:
                        if item['purchased']:
                            st.write(f"~~{item['product_name']}~~")
                            st.caption(f"Store: {item['store']}")
                        else:
                            st.write(f"**{item['product_name']}**")
                            st.caption(f"Store: {item['store']}")

                    with col2:
                        st.write(f"TG{item['price']:.2f}")

                    with col3:
                        if item['purchased']:
                            st.success("✅ Purchased")
                        else:
                            st.info("⏳ Pending")

                    with col4:
                        if st.button("Toggle", key=f"toggle_{item['id']}"):
                            requests.put(
                                f"{API_URL}/shopping-list/purchase",
                                json={
                                    "session_id": st.session_state.session_id,
                                    "item_id": item['id'],
                                    "purchased": not item['purchased']
                                }
                            )
                            st.rerun()

                    with col5:
                        if st.button("Remove", key=f"remove_{item['id']}"):
                            requests.delete(
                                f"{API_URL}/shopping-list/{st.session_state.session_id}/{item['id']}"
                            )
                            st.rerun()

                    st.divider()

                # Visualization
                df = pd.DataFrame(shopping_list)
                fig = px.pie(
                    df,
                    names='purchased',
                    title='Shopping Status',
                    labels={'purchased': 'Status'}
                )
                st.plotly_chart(fig, use_container_width=True)

            else:
                st.info("Your shopping list is empty. Start adding products!")
    except Exception as e:
        st.error(f"Error loading shopping list: {str(e)}")

# Page: Dashboard
elif page == "📊 Dashboard":
    st.subheader("📊 Platform Dashboard")

    col1, col2 = st.columns(2)

    with col1:
        st.markdown("### 🎯 Quick Stats")
        try:
            # Get watchlist count
            response = requests.get(f"{API_URL}/watchlist/{st.session_state.session_id}")
            watchlist_count = len(response.json()['watchlist']) if response.status_code == 200 else 0

            # Get shopping list count
            response = requests.get(f"{API_URL}/shopping-list/{st.session_state.session_id}")
            shopping_count = len(response.json()['shopping_list']) if response.status_code == 200 else 0

            col_a, col_b = st.columns(2)
            with col_a:
                st.metric("Watchlist Items", watchlist_count)
            with col_b:
                st.metric("Shopping List Items", shopping_count)
        except:
            st.error("Unable to load stats")

    with col2:
        st.markdown("### 🔍 Recent Searches")
        st.write("Search for products to see your history")

    st.divider()

    try:
        response = requests.get(f"{API_URL}/health")
        if response.status_code == 200:
            st.success("✅ All services are healthy")
        else:
            st.warning("⚠️ Some services may be down")
    except:
        st.error("❌ Unable to connect to API")

# Footer
st.divider()
st.caption(f"Session ID: {st.session_state.session_id} | Data Platform v1.0.0")