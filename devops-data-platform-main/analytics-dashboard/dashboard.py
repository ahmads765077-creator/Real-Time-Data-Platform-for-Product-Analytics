import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import psycopg2
import os
from datetime import datetime, timedelta

# Page config
st.set_page_config(
    page_title="Analytics Dashboard",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Database configuration
POSTGRES_CONFIG = {
    'host': os.getenv('POSTGRES_HOST', 'postgres'),
    'port': os.getenv('POSTGRES_PORT', '5432'),
    'user': os.getenv('POSTGRES_USER', 'dataplatform'),
    'password': os.getenv('POSTGRES_PASSWORD', 'dataplatform123'),
    'database': os.getenv('POSTGRES_DB', 'products_db')
}


@st.cache_resource
def get_db_connection():
    """Get database connection"""
    return psycopg2.connect(**POSTGRES_CONFIG)


@st.cache_data(ttl=300)
def load_product_analytics():
    """Load product analytics data"""
    query = """
    SELECT 
        p.product_name,
        p.category,
        p.store,
        p.price,
        p.source_dataset,
        COUNT(DISTINCT w.id) as watchlist_count,
        COUNT(DISTINCT sl.id) as shopping_list_count,
        COUNT(DISTINCT ph.id) as price_changes
    FROM products p
    LEFT JOIN watchlist w ON p.id = w.product_id
    LEFT JOIN shopping_list sl ON p.id = sl.product_id
    LEFT JOIN price_history ph ON p.id = ph.product_id 
        AND ph.changed_at > NOW() - INTERVAL '7 days'
    GROUP BY p.id, p.product_name, p.category, p.store, p.price, p.source_dataset
    """
    conn = get_db_connection()
    df = pd.read_sql_query(query, conn)
    return df


@st.cache_data(ttl=300)
def load_category_stats():
    """Load category statistics"""
    query = """
    SELECT 
        category,
        COUNT(DISTINCT product_name) as unique_products,
        COUNT(*) as total_listings,
        AVG(price) as avg_price,
        MIN(price) as min_price,
        MAX(price) as max_price,
        STDDEV(price) as price_stddev
    FROM products
    GROUP BY category
    """
    conn = get_db_connection()
    df = pd.read_sql_query(query, conn)
    return df


@st.cache_data(ttl=300)
def load_store_stats():
    """Load store statistics"""
    query = """
    SELECT 
        store,
        source_dataset,
        COUNT(DISTINCT product_name) as product_count,
        AVG(price) as avg_price,
        MIN(price) as min_price,
        MAX(price) as max_price
    FROM products
    GROUP BY store, source_dataset
    ORDER BY product_count DESC
    """
    conn = get_db_connection()
    df = pd.read_sql_query(query, conn)
    return df


@st.cache_data(ttl=300)
def load_price_history():
    """Load price change history"""
    query = """
    SELECT 
        p.product_name,
        p.store,
        p.category,
        ph.old_price,
        ph.new_price,
        ph.new_price - ph.old_price as price_change,
        ph.changed_at
    FROM price_history ph
    JOIN products p ON ph.product_id = p.id
    WHERE ph.changed_at > NOW() - INTERVAL '30 days'
    ORDER BY ph.changed_at DESC
    """
    conn = get_db_connection()
    df = pd.read_sql_query(query, conn)
    if len(df) > 0:
        df['price_change_pct'] = (df['price_change'] / df['old_price'] * 100).round(2)
    return df


@st.cache_data(ttl=300)
def load_search_analytics():
    """Load search analytics"""
    query = """
    SELECT 
        product_name,
        COUNT(DISTINCT session_id) as unique_searchers,
        SUM(search_count) as total_searches,
        MAX(updated_at) as last_searched
    FROM user_searches
    WHERE created_at > NOW() - INTERVAL '30 days'
    GROUP BY product_name
    ORDER BY total_searches DESC
    LIMIT 50
    """
    conn = get_db_connection()
    df = pd.read_sql_query(query, conn)
    return df


def create_price_distribution_chart(df):
    """Create price distribution by category"""
    fig = px.box(df,
                 x='category',
                 y='price',
                 color='category',
                 title='Price Distribution by Category',
                 labels={'price': 'Price ($)', 'category': 'Category'})
    fig.update_layout(showlegend=False, height=400)
    return fig


def create_store_comparison_chart(df):
    """Create store comparison chart"""
    fig = go.Figure()

    fig.add_trace(go.Bar(
        name='Product Count',
        x=df['store'],
        y=df['product_count'],
        marker_color='lightblue',
        text=df['product_count'],
        textposition='auto'
    ))

    fig.update_layout(
        title='Products by Store',
        xaxis_title='Store',
        yaxis_title='Number of Products',
        height=400
    )
    return fig


def create_price_trends_chart(df):
    """Create price trends over time"""
    if len(df) == 0:
        return None

    df_sorted = df.sort_values('changed_at')

    fig = px.line(df_sorted,
                  x='changed_at',
                  y='new_price',
                  color='product_name',
                  title='Price Changes Over Time (Last 30 Days)',
                  labels={'changed_at': 'Date', 'new_price': 'Price ($)'})
    fig.update_layout(height=400, showlegend=True)
    return fig


def create_watchlist_popularity_chart(df):
    """Create watchlist popularity chart"""
    top_watched = df.nlargest(15, 'watchlist_count')[['product_name', 'watchlist_count']]

    fig = px.bar(top_watched,
                 x='watchlist_count',
                 y='product_name',
                 orientation='h',
                 title='Most Watched Products',
                 labels={'watchlist_count': 'Watchlist Count', 'product_name': 'Product'},
                 color='watchlist_count',
                 color_continuous_scale='Viridis')
    fig.update_layout(height=500, showlegend=False)
    return fig


def create_search_heatmap(df):
    """Create search activity heatmap"""
    fig = px.bar(df.head(20),
                 x='total_searches',
                 y='product_name',
                 orientation='h',
                 title='Top Searched Products',
                 labels={'total_searches': 'Total Searches', 'product_name': 'Product'},
                 color='unique_searchers',
                 color_continuous_scale='Blues')
    fig.update_layout(height=500)
    return fig


def create_category_pie_chart(df):
    """Create category distribution pie chart"""
    fig = px.pie(df,
                 values='total_listings',
                 names='category',
                 title='Product Distribution by Category',
                 hole=0.4)
    fig.update_traces(textposition='inside', textinfo='percent+label')
    fig.update_layout(height=400)
    return fig


def create_price_change_distribution(df):
    """Create price change distribution"""
    if len(df) == 0:
        return None

    fig = px.histogram(df,
                       x='price_change_pct',
                       nbins=50,
                       title='Distribution of Price Changes (%)',
                       labels={'price_change_pct': 'Price Change (%)', 'count': 'Frequency'},
                       color_discrete_sequence=['indianred'])
    fig.add_vline(x=0, line_dash="dash", line_color="green", annotation_text="No Change")
    fig.update_layout(height=400)
    return fig


def create_source_comparison(df):
    """Compare data sources"""
    source_stats = df.groupby('source_dataset').agg({
        'product_name': 'count',
        'price': ['mean', 'min', 'max']
    }).reset_index()
    source_stats.columns = ['source', 'count', 'avg_price', 'min_price', 'max_price']

    fig = make_subplots(
        rows=1, cols=2,
        subplot_titles=('Products by Source', 'Average Price by Source'),
        specs=[[{'type': 'bar'}, {'type': 'bar'}]]
    )

    fig.add_trace(
        go.Bar(x=source_stats['source'], y=source_stats['count'],
               name='Product Count', marker_color='lightblue'),
        row=1, col=1
    )

    fig.add_trace(
        go.Bar(x=source_stats['source'], y=source_stats['avg_price'],
               name='Avg Price', marker_color='lightcoral'),
        row=1, col=2
    )

    fig.update_layout(height=400, showlegend=False)
    return fig


# Main Dashboard
def main():
    st.title("📊 Analytics Dashboard")
    st.markdown("### Comprehensive Platform Analytics")

    # Sidebar
    with st.sidebar:
        st.header("Dashboard Controls")

        refresh = st.button("🔄 Refresh Data", use_container_width=True)
        if refresh:
            st.cache_data.clear()
            st.rerun()

        st.divider()

        page = st.radio(
            "Select View",
            ["Overview", "Product Analytics", "Price Trends", "User Behavior", "Data Quality"]
        )

        st.divider()
        st.caption(f"Last Updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

    # Load data
    try:
        product_df = load_product_analytics()
        category_df = load_category_stats()
        store_df = load_store_stats()
        price_history_df = load_price_history()
        search_df = load_search_analytics()
    except Exception as e:
        st.error(f"Error loading data: {e}")
        st.stop()

    # Overview Page
    if page == "Overview":
        st.header("📈 Platform Overview")

        # Key metrics
        col1, col2, col3, col4, col5 = st.columns(5)

        with col1:
            st.metric("Total Products", len(product_df))
        with col2:
            st.metric("Unique Products", product_df['product_name'].nunique())
        with col3:
            st.metric("Categories", product_df['category'].nunique())
        with col4:
            st.metric("Stores", product_df['store'].nunique())
        with col5:
            st.metric("Avg Price", f"${product_df['price'].mean():.2f}")

        st.divider()

        # Charts
        col1, col2 = st.columns(2)

        with col1:
            st.plotly_chart(create_category_pie_chart(category_df), use_container_width=True)

        with col2:
            st.plotly_chart(create_store_comparison_chart(store_df), use_container_width=True)

        col1, col2 = st.columns(2)

        with col1:
            st.plotly_chart(create_price_distribution_chart(product_df), use_container_width=True)

        with col2:
            st.plotly_chart(create_source_comparison(product_df), use_container_width=True)

    # Product Analytics Page
    elif page == "Product Analytics":
        st.header("🛍️ Product Analytics")

        # Top metrics
        col1, col2, col3 = st.columns(3)

        with col1:
            most_watched = product_df.nlargest(1, 'watchlist_count')
            if len(most_watched) > 0:
                st.metric("Most Watched",
                          most_watched.iloc[0]['product_name'],
                          f"{most_watched.iloc[0]['watchlist_count']} watchers")

        with col2:
            most_listed = product_df.nlargest(1, 'shopping_list_count')
            if len(most_listed) > 0:
                st.metric("Most Added to Cart",
                          most_listed.iloc[0]['product_name'],
                          f"{most_listed.iloc[0]['shopping_list_count']} adds")

        with col3:
            most_volatile = product_df.nlargest(1, 'price_changes')
            if len(most_volatile) > 0:
                st.metric("Most Price Changes",
                          most_volatile.iloc[0]['product_name'],
                          f"{most_volatile.iloc[0]['price_changes']} changes")

        st.divider()

        # Watchlist popularity
        st.plotly_chart(create_watchlist_popularity_chart(product_df), use_container_width=True)

        # Category statistics
        st.subheader("Category Statistics")
        category_display = category_df.copy()
        category_display['avg_price'] = category_display['avg_price'].round(2)
        category_display['price_stddev'] = category_display['price_stddev'].round(2)
        st.dataframe(category_display, use_container_width=True, hide_index=True)

    # Price Trends Page
    elif page == "Price Trends":
        st.header("💹 Price Trends")

        if len(price_history_df) > 0:
            # Metrics
            col1, col2, col3, col4 = st.columns(4)

            with col1:
                st.metric("Total Changes", len(price_history_df))
            with col2:
                increases = len(price_history_df[price_history_df['price_change'] > 0])
                st.metric("Price Increases", increases)
            with col3:
                decreases = len(price_history_df[price_history_df['price_change'] < 0])
                st.metric("Price Decreases", decreases)
            with col4:
                avg_change = price_history_df['price_change_pct'].mean()
                st.metric("Avg Change", f"{avg_change:.2f}%")

            st.divider()

            # Charts
            trends_chart = create_price_trends_chart(price_history_df)
            if trends_chart:
                st.plotly_chart(trends_chart, use_container_width=True)

            dist_chart = create_price_change_distribution(price_history_df)
            if dist_chart:
                st.plotly_chart(dist_chart, use_container_width=True)

            # Recent changes table
            st.subheader("Recent Price Changes")
            recent = price_history_df.head(20).copy()
            recent['old_price'] = recent['old_price'].round(2)
            recent['new_price'] = recent['new_price'].round(2)
            recent['price_change'] = recent['price_change'].round(2)
            st.dataframe(recent[['product_name', 'store', 'old_price', 'new_price',
                                 'price_change', 'price_change_pct', 'changed_at']],
                         use_container_width=True, hide_index=True)
        else:
            st.info("No price changes recorded yet")

    # User Behavior Page
    elif page == "User Behavior":
        st.header("👥 User Behavior")

        if len(search_df) > 0:
            # Metrics
            col1, col2, col3 = st.columns(3)

            with col1:
                st.metric("Total Searches", search_df['total_searches'].sum())
            with col2:
                st.metric("Unique Searchers", search_df['unique_searchers'].sum())
            with col3:
                st.metric("Products Searched", len(search_df))

            st.divider()

            # Search heatmap
            st.plotly_chart(create_search_heatmap(search_df), use_container_width=True)

            # Top searches table
            st.subheader("Top Searched Products")
            st.dataframe(search_df.head(20), use_container_width=True, hide_index=True)
        else:
            st.info("No search data available yet")

    # Data Quality Page
    elif page == "Data Quality":
        st.header("✅ Data Quality")

        # Overall quality metrics
        total = len(product_df)
        null_prices = product_df['price'].isna().sum()
        null_names = product_df['product_name'].isna().sum()
        duplicates = total - product_df['product_name'].nunique()

        col1, col2, col3, col4 = st.columns(4)

        with col1:
            quality_score = ((total - null_prices - null_names) / total * 100)
            st.metric("Quality Score", f"{quality_score:.1f}%")
        with col2:
            st.metric("Null Prices", f"{null_prices} ({null_prices / total * 100:.1f}%)")
        with col3:
            st.metric("Null Names", f"{null_names} ({null_names / total * 100:.1f}%)")
        with col4:
            st.metric("Duplicates", f"{duplicates} ({duplicates / total * 100:.1f}%)")

        st.divider()

        # Data source quality
        st.subheader("Quality by Data Source")
        source_quality = product_df.groupby('source_dataset').agg({
            'product_name': 'count',
            'price': lambda x: x.isna().sum()
        }).reset_index()
        source_quality.columns = ['Source', 'Total Products', 'Null Prices']
        source_quality['Quality %'] = ((source_quality['Total Products'] - source_quality['Null Prices'])
                                       / source_quality['Total Products'] * 100).round(2)

        st.dataframe(source_quality, use_container_width=True, hide_index=True)

        # Store coverage
        st.subheader("Store Coverage")
        store_coverage = store_df[['store', 'source_dataset', 'product_count', 'avg_price']]
        store_coverage['avg_price'] = store_coverage['avg_price'].round(2)
        st.dataframe(store_coverage, use_container_width=True, hide_index=True)


if __name__ == "__main__":
    main()