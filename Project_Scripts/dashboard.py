import streamlit as st
import pandas as pd
import plotly.express as px
import os
from dotenv import load_dotenv
from pathlib import Path
c
# 1. Env Loading
env_path = Path(__file__).parent / "AWSKEYS.env"
keys_loaded_successfully = load_dotenv(dotenv_path=env_path)

# Page Configuration
st.set_page_config(
    page_title="Cyber Threat Intelligence Dashboard",
    layout="wide"
)

st.title("Cyber Threat Intelligence Scanning Dashboard")
st.markdown("Real-time monitoring of processed security events and machine learning model predictions.")


# Data Loading Function (with caching)
@st.cache_data
def load_data():
    S3_PATH = "s3://sahal-cyber-threat-intelligence/results-zone/dashboard-data/"

    try:
        # Determine if local environment keys exist. If not, fallback to empty options
        # allowing the native EC2 IAM Role to execute the S3 queries seamlessly (Method A).
        s3_creds = {}
        if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
            s3_creds = {
                "key": os.environ.get("AWS_ACCESS_KEY_ID"),
                "secret": os.environ.get("AWS_SECRET_ACCESS_KEY"),
                "client_kwargs": {"region_name": os.environ.get("AWS_DEFAULT_REGION", "eu-west-2")}
            }
        else:
            # Leave storage options empty so s3fs natively adopts the EC2 instance profile IAM permissions
            s3_creds = {"client_kwargs": {"region_name": os.environ.get("AWS_DEFAULT_REGION", "eu-west-2")}}

        df = pd.read_parquet(
            S3_PATH,
            storage_options=s3_creds
        )

        if 'Timestamp' in df.columns:
            df['Timestamp'] = pd.to_datetime(
                df['Timestamp'],
                dayfirst=True,
                format='mixed',
                errors='coerce'
            )


        # Dynamic Severity Generation based on the ML Predicted_Threat output
        if 'Predicted_Threat' in df.columns:
            df['Predicted_Threat'] = df['Predicted_Threat'].astype(str)

            def assign_severity(threat):
                threat_lower = threat.lower()
                if 'ddos' in threat_lower or 'bot' in threat_lower or 'infiltration' in threat_lower:
                    return 'Critical'
                elif 'scan' in threat_lower or 'brute' in threat_lower or 'dos' in threat_lower:
                    return 'High'
                elif 'benign' in threat_lower or 'normal' in threat_lower:
                    return 'Low'
                else:
                    return 'Medium'

            df['Severity'] = df['Predicted_Threat'].apply(assign_severity)
        else:
            df['Severity'] = 'Medium'

        return df
    except Exception as e:
        st.error(f"Error connecting to S3: {e}")
        # Fail fallback dataset if S3 communication drops
        import numpy as np
        from datetime import datetime, timedelta
        st.warning("Displaying Fallback Data for preview purposes.")
        np.random.seed(42)
        now = datetime.now()
        mock_data = {
            'Timestamp': [now - timedelta(hours=x) for x in range(100)],
            'Predicted_Threat': np.random.choice(['DDoS', 'Benign', 'PortScan', 'Brute Force'], 100),
            'Severity': np.random.choice(['Low', 'Medium', 'High', 'Critical'], 100, p=[0.4, 0.3, 0.2, 0.1]),
            'Source_IP': [f"192.168.1.{np.random.randint(1, 254)}" for _ in range(100)],
        }
        return pd.DataFrame(mock_data)


df = load_data()

# Explicit Column Names Matching Your Optimized 9-Column Schema
threat_col = 'Predicted_Threat'
severity_col = 'Severity'
timestamp_col = 'Timestamp'
ip_col = 'Source_IP'

# 3. Sidebar Filters
st.sidebar.header("Filter Options")

# Threat Type Filter
all_threats = df[threat_col].unique().tolist()
selected_threats = st.sidebar.multiselect("Select Threat Types", all_threats, default=all_threats)

# Severity Filter
all_severities = ['Low', 'Medium', 'High', 'Critical']
available_severities = [s for s in all_severities if s in df[severity_col].unique()]
selected_severities = st.sidebar.multiselect("Select Severity Levels", available_severities,
                                             default=available_severities)

# Filter DataFrame based on selections
filtered_df = df[
    (df[threat_col].isin(selected_threats)) &
    (df[severity_col].isin(selected_severities))
    ]

# 4. Top-level KPIs
kpi1, kpi2, kpi3, kpi4 = st.columns(4)

with kpi1:
    st.metric(label="Total Alerts Found", value=f"{len(filtered_df):,}")

with kpi2:
    critical_count = len(filtered_df[filtered_df[severity_col] == 'Critical'])
    st.metric(label="Critical Threats", value=f"{critical_count:,}")

with kpi3:
    if not filtered_df.empty:
        benign_count = len(filtered_df[filtered_df[threat_col].str.lower().str.contains('benign|normal', na=True)])
        malicious_ratio = 1 - (benign_count / len(filtered_df))
        st.metric(label="Malicious Traffic Ratio", value=f"{malicious_ratio:.2%}")
    else:
        st.metric(label="Malicious Traffic Ratio", value="0.00%")

with kpi4:
    unique_ips = filtered_df[ip_col].nunique() if not filtered_df.empty else 0
    st.metric(label="Unique Attacking IPs", value=f"{unique_ips:,}")

st.markdown("---")

# 5. Charts Section
col1, col2 = st.columns(2)

with col1:
    st.subheader("Threat Types Breakdown")
    if not filtered_df.empty:
        pie_df = filtered_df[threat_col].value_counts().reset_index()
        pie_df.columns = [threat_col, 'count']

        fig_pie = px.pie(
            pie_df,
            values='count',
            names=threat_col,
            hole=0.4,
            color_discrete_sequence=px.colors.sequential.OrRd[::-1]
        )
        st.plotly_chart(fig_pie, use_container_width=True)
    else:
        st.info("No data available for the current filters.")

with col2:
    st.subheader("Alerts Over Time")
    if not filtered_df.empty and timestamp_col in filtered_df.columns:
        try:
            # Aggregate data hourly to keep line charts performing quickly
            time_df = filtered_df.dropna(subset=[timestamp_col]).resample('h', on=timestamp_col).size().to_frame(
                name='Alert Count').reset_index()

            fig_line = px.line(
                time_df,
                x=timestamp_col,
                y='Alert Count',
                title="Alert Volume Trend (Hourly)",
                markers=True
            )
            st.plotly_chart(fig_line, use_container_width=True)
        except Exception as e:
            st.info("Timeline rendering issue. Clear dashboard cache to resolve formatting mismatches.")
    else:
        st.info("No timeline data available.")

# 6. Detailed Data Table View
st.subheader("Detailed Logs Preview (Latest 1000 Records)")
st.markdown("_Showing a capped preview of the latest 1000 alerts to optimise for performance._")

if not filtered_df.empty:
    preview_df = filtered_df.sort_values(by=timestamp_col, ascending=False).head(1000)
    st.dataframe(preview_df, use_container_width=True)
else:
    st.info("No logs available for current filter selection.")
