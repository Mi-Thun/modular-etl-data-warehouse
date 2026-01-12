"""
Data Warehouse Analytics Dashboard
Built with Streamlit
"""

import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from sqlalchemy import create_engine
import os
from datetime import datetime, timedelta

# ===============================================================================
# Configuration
# ===============================================================================

st.set_page_config(
    page_title="Data Warehouse Analytics",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Database connection
@st.cache_resource
def get_db_connection():
    """Create database connection"""
    db_host = os.getenv('POSTGRES_HOST', 'postgres')
    db_port = os.getenv('POSTGRES_PORT', '5432')
    db_user = os.getenv('POSTGRES_USER', 'dwh')
    db_pass = os.getenv('POSTGRES_PASSWORD', 'dwh123')
    db_name = os.getenv('POSTGRES_DB', 'dwh')
    
    connection_string = f'postgresql://{db_user}:{db_pass}@{db_host}:{db_port}/{db_name}'
    return create_engine(connection_string)

# ===============================================================================
# Data Loading Functions
# ===============================================================================

@st.cache_data(ttl=300)  # Cache for 5 minutes
def load_data(query):
    """Execute SQL query and return DataFrame"""
    try:
        engine = get_db_connection()
        with engine.connect() as conn:
            df = pd.read_sql(query, conn)
        return df
    except Exception as e:
        st.error(f"Error loading data: {str(e)}")
        return pd.DataFrame()

@st.cache_data(ttl=300)
def get_available_schemas():
    """Get list of available schemas"""
    query = """
        SELECT schema_name 
        FROM information_schema.schemata 
        WHERE schema_name NOT IN ('information_schema', 'pg_catalog', 'pg_toast')
        ORDER BY schema_name
    """
    return load_data(query)

@st.cache_data(ttl=300)
def get_tables_in_schema(schema):
    """Get list of tables in a schema"""
    query = f"""
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = '{schema}'
        ORDER BY table_name
    """
    return load_data(query)

# ===============================================================================
# Main App
# ===============================================================================

def main():
    # Header
    st.title("📊 Data Warehouse Analytics Dashboard")
    st.markdown("---")
    
    # Sidebar
    with st.sidebar:
        st.header("🔧 Configuration")
        
        # Schema selector
        schemas_df = get_available_schemas()
        if not schemas_df.empty:
            selected_schema = st.selectbox(
                "Select Schema",
                options=schemas_df['schema_name'].tolist(),
                index=schemas_df['schema_name'].tolist().index('marts') 
                    if 'marts' in schemas_df['schema_name'].tolist() else 0
            )
            
            # Table selector
            tables_df = get_tables_in_schema(selected_schema)
            if not tables_df.empty:
                selected_table = st.selectbox(
                    "Select Table",
                    options=tables_df['table_name'].tolist()
                )
            else:
                st.warning(f"No tables found in schema '{selected_schema}'")
                selected_table = None
        else:
            st.error("No schemas available")
            selected_schema = None
            selected_table = None
        
        st.markdown("---")
        st.markdown("### 📊 Quick Stats")
        
        # Database stats
        if selected_schema and selected_table:
            # Row count
            row_count_query = f"SELECT COUNT(*) as count FROM {selected_schema}.{selected_table}"
            row_count_df = load_data(row_count_query)
            if not row_count_df.empty:
                st.metric("Total Rows", f"{row_count_df['count'].iloc[0]:,}")
    
    # Main content area
    if selected_schema and selected_table:
        # Tabs for different views
        tab1, tab2, tab3, tab4 = st.tabs(["📋 Data Preview", "📊 Visualizations", "🔍 SQL Query", "ℹ️ Table Info"])
        
        with tab1:
            st.subheader(f"Data Preview: {selected_schema}.{selected_table}")
            
            # Limit selector
            col1, col2 = st.columns([3, 1])
            with col2:
                limit = st.number_input("Rows to display", min_value=10, max_value=1000, value=100, step=10)
            
            # Load and display data
            preview_query = f"SELECT * FROM {selected_schema}.{selected_table} LIMIT {limit}"
            preview_df = load_data(preview_query)
            
            if not preview_df.empty:
                st.dataframe(preview_df, use_container_width=True, height=400)
                
                # Download button
                csv = preview_df.to_csv(index=False)
                st.download_button(
                    label="📥 Download as CSV",
                    data=csv,
                    file_name=f"{selected_table}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                    mime="text/csv"
                )
            else:
                st.info("No data available in this table")
        
        with tab2:
            st.subheader("Data Visualizations")
            
            # Load data for visualization
            viz_query = f"SELECT * FROM {selected_schema}.{selected_table} LIMIT 1000"
            viz_df = load_data(viz_query)
            
            if not viz_df.empty:
                # Column selector for visualization
                numeric_cols = viz_df.select_dtypes(include=['int64', 'float64']).columns.tolist()
                categorical_cols = viz_df.select_dtypes(include=['object', 'category']).columns.tolist()
                date_cols = viz_df.select_dtypes(include=['datetime64']).columns.tolist()
                
                if numeric_cols:
                    col1, col2 = st.columns(2)
                    
                    with col1:
                        st.markdown("#### Distribution Analysis")
                        if numeric_cols:
                            selected_numeric = st.selectbox("Select numeric column", numeric_cols, key="dist")
                            fig = px.histogram(viz_df, x=selected_numeric, nbins=30, 
                                             title=f"Distribution of {selected_numeric}")
                            st.plotly_chart(fig, use_container_width=True)
                    
                    with col2:
                        st.markdown("#### Summary Statistics")
                        if numeric_cols:
                            selected_stat_col = st.selectbox("Select column", numeric_cols, key="stats")
                            stats_df = viz_df[selected_stat_col].describe().to_frame()
                            st.dataframe(stats_df, use_container_width=True)
                    
                    # Time series if date columns exist
                    if date_cols and numeric_cols:
                        st.markdown("#### Time Series Analysis")
                        col1, col2 = st.columns(2)
                        with col1:
                            selected_date = st.selectbox("Select date column", date_cols)
                        with col2:
                            selected_metric = st.selectbox("Select metric", numeric_cols, key="ts_metric")
                        
                        fig = px.line(viz_df.sort_values(selected_date), 
                                     x=selected_date, y=selected_metric,
                                     title=f"{selected_metric} Over Time")
                        st.plotly_chart(fig, use_container_width=True)
                    
                    # Categorical analysis
                    if categorical_cols and numeric_cols:
                        st.markdown("#### Categorical Analysis")
                        col1, col2 = st.columns(2)
                        with col1:
                            selected_cat = st.selectbox("Select category", categorical_cols)
                        with col2:
                            selected_val = st.selectbox("Select value", numeric_cols, key="cat_val")
                        
                        # Group by category and aggregate
                        agg_df = viz_df.groupby(selected_cat)[selected_val].sum().reset_index()
                        agg_df = agg_df.nlargest(10, selected_val)  # Top 10
                        
                        fig = px.bar(agg_df, x=selected_cat, y=selected_val,
                                    title=f"Top 10 {selected_cat} by {selected_val}")
                        st.plotly_chart(fig, use_container_width=True)
                else:
                    st.info("No numeric columns available for visualization")
            else:
                st.info("No data available for visualization")
        
        with tab3:
            st.subheader("Custom SQL Query")
            
            # SQL editor
            custom_query = st.text_area(
                "Enter your SQL query",
                value=f"SELECT * FROM {selected_schema}.{selected_table} LIMIT 100;",
                height=200
            )
            
            if st.button("▶️ Run Query"):
                try:
                    result_df = load_data(custom_query)
                    if not result_df.empty:
                        st.success(f"Query returned {len(result_df)} rows")
                        st.dataframe(result_df, use_container_width=True)
                    else:
                        st.info("Query returned no results")
                except Exception as e:
                    st.error(f"Query error: {str(e)}")
        
        with tab4:
            st.subheader("Table Information")
            
            # Column information
            col_info_query = f"""
                SELECT 
                    column_name,
                    data_type,
                    is_nullable,
                    column_default
                FROM information_schema.columns
                WHERE table_schema = '{selected_schema}'
                AND table_name = '{selected_table}'
                ORDER BY ordinal_position
            """
            col_info_df = load_data(col_info_query)
            if not col_info_df.empty:
                st.markdown("#### Column Details")
                st.dataframe(col_info_df, use_container_width=True)
            
            # Table size
            st.markdown("#### Storage Information")
            size_query = f"""
                SELECT 
                    pg_size_pretty(pg_total_relation_size('{selected_schema}.{selected_table}')) as total_size,
                    pg_size_pretty(pg_relation_size('{selected_schema}.{selected_table}')) as table_size,
                    pg_size_pretty(pg_total_relation_size('{selected_schema}.{selected_table}') - pg_relation_size('{selected_schema}.{selected_table}')) as indexes_size
            """
            size_df = load_data(size_query)
            if not size_df.empty:
                col1, col2, col3 = st.columns(3)
                with col1:
                    st.metric("Total Size", size_df['total_size'].iloc[0])
                with col2:
                    st.metric("Table Size", size_df['table_size'].iloc[0])
                with col3:
                    st.metric("Indexes Size", size_df['indexes_size'].iloc[0])
    
    else:
        st.info("👈 Please select a schema and table from the sidebar to begin")
        
        # Show overview dashboard
        st.subheader("📊 Database Overview")
        
        col1, col2, col3 = st.columns(3)
        
        # Schema count
        schemas_df = get_available_schemas()
        with col1:
            st.metric("Total Schemas", len(schemas_df))
        
        # Get total tables
        tables_query = """
            SELECT COUNT(*) as count 
            FROM information_schema.tables 
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog', 'pg_toast')
        """
        tables_df = load_data(tables_query)
        with col2:
            if not tables_df.empty:
                st.metric("Total Tables", tables_df['count'].iloc[0])
        
        # Database size
        db_size_query = "SELECT pg_size_pretty(pg_database_size(current_database())) as size"
        db_size_df = load_data(db_size_query)
        with col3:
            if not db_size_df.empty:
                st.metric("Database Size", db_size_df['size'].iloc[0])

if __name__ == "__main__":
    main()
