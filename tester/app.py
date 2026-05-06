import streamlit as st
import pyarrow as pa
import pandas as pd
from engine import (
    create_table,
    append,
    delete_where,
    compact,
    vacuum,
)
from data_gen import generate_junk_table

BASE_PATH = "/app/data"

st.title("🧊 Data Engine Test Console")
st.set_page_config(layout="wide")

# Define supported types (cloud-agnostic)
COLUMN_TYPES = [
    "STRING", "INT", "FLOAT", "BOOLEAN", "TIMESTAMP", "DATE",
    "BYTES", "DECIMAL", "JSON", "ARRAY<STRING>", "ARRAY<INT>"
]

# Default schema
default_schema = pd.DataFrame({
    "column_name": ["sk_id", "weapon_id","weapon_type", "weapon_attribute","primary_skill","group_skill"],
    "type": ["STRING", "INT","STRING","STRING","STRING","STRING",],
    "nullable": [False, False, False, False, False, False],
    "primary_key": [True, False, False, False, False, False],
    "auto_generate": ["UUID", "NONE", "NONE", "NONE", "NONE", "NONE"],
    "default_value": ["", "", "", "", "", ""],
    "description": ["", "", "", "", "", ""]
})

table_name = st.text_input("Table name", "gogma_weapon_tables")
table_description = st.text_input("Table Description","This is a New Table generated in streamlit.")

table_path = f"{BASE_PATH}/{table_name}"

schema = st.data_editor(
    default_schema,
    num_rows="dynamic",
    use_container_width=True,
    column_config={
        "column_name": st.column_config.TextColumn(
            "Column Name",
            help="Name of the column"
        ),
        "type": st.column_config.SelectboxColumn(
            "Type",
            options=COLUMN_TYPES,
            help="Data type for the column"
        ),
        "nullable": st.column_config.CheckboxColumn(
            "Nullable",
            help="Whether the column can contain NULL values"
        ),
        "primary_key": st.column_config.CheckboxColumn(
            "Primary Key",
            help="Marks this column as part of the primary key"
        ),
        "auto_generate": st.column_config.SelectboxColumn(
            "Auto Generate",
            options=["NONE", "UUID", "SEQUENCE"],
            help="Automatically generate values for this column"
        ),
        "default_value": st.column_config.TextColumn(
            "Default Value",
            help="Default value for this column (literal or expression)"
        ),
        "description": st.column_config.TextColumn(
            "Description",
            help="Optional description or comment"
        )
    }
)

st.subheader("Current Schema")
st.dataframe(schema)

# Partition selection
partition_type = st.selectbox("Partition Type", ["none", "time", "integer"])
partition_cols = st.multiselect(
    "Partition Columns",
    options=schema["column_name"].tolist()
)

# TTL
ttl_enabled = st.checkbox("Enable TTL")
ttl_days = st.number_input("TTL (days)", min_value=1, value=365)

st.subheader("Clustering")

clustering_cols = st.multiselect(
    "Cluster By Columns",
    options=schema["column_name"].tolist(),
    help="Choose columns to use for clustering"
)

st.subheader("Cloud Overrides")

enable_overrides = st.checkbox("Enable Cloud-Specific Overrides")
cloud_overrides = {}

if enable_overrides:
    st.markdown("### Google Cloud (BigQuery)")

    bq_require_partition_filter = st.checkbox(
        "Require Partition Filter",
        help="Forces queries to specify a partition filter"
    )

    bq_partition_expiration = st.number_input(
        "Partition Expiration (days)",
        min_value=0,
        value=0,
        help="0 means no expiration"
    )

    cloud_overrides["gcp"] = {
        "bigquery": {
            "require_partition_filter": bq_require_partition_filter,
            "partition_expiration_days": bq_partition_expiration,
        }
    }

    st.markdown("### Azure (Synapse)")

    synapse_distribution = st.selectbox(
        "Distribution Strategy",
        ["ROUND_ROBIN", "HASH", "REPLICATE"],
        help="Synapse table distribution strategy"
    )

    synapse_index_type = st.selectbox(
        "Index Type",
        ["CLUSTERED COLUMNSTORE", "CLUSTERED INDEX", "HEAP"],
        help="Synapse index type"
    )

    cloud_overrides["azure"] = {
        "synapse": {
            "distribution": synapse_distribution,
            "index_type": synapse_index_type,
        }
    }


if st.button("Preview Schema JSON"):

    final_schema = {
        "table_name": table_name,
        "description": table_description,
        "columns": schema.to_dict(orient="records"),
        "partitions": partition_cols,
        "clustering": clustering_cols,
        "ttl": {
            "enabled": ttl_enabled,
            "duration_days": ttl_days
        },
        "cloud_overrides": cloud_overrides,
    }
    st.json(final_schema)

if st.button("Create Table"):
    
    final_schema = {
        "table_name": table_name,
        "description": table_description,
        "columns": schema.to_dict(orient="records"),
        "partitions": partition_cols,
        "clustering": clustering_cols,
        "ttl": {
            "enabled": ttl_enabled,
            "duration_days": ttl_days
        },
        "cloud_overrides": cloud_overrides,
    }

    create_table(table_path, final_schema)
    st.success("Table created")

if st.sidebar.button("Append random data"):
    table = generate_junk_table(1000)
    append(table_path, table, partition_cols = partition_cols)
    st.success("Data appended")

if st.sidebar.button("Predicate delete (value < 0.2)"):
    delete_where(
        table_path,
        column="value",
        op="<",
        value=0.2,
    )
    st.warning("Predicate delete added")

if st.sidebar.button("Compact"):
    compact(table_path)
    st.info("Compaction completed")

if st.sidebar.button("Vacuum"):
    vacuum(table_path)
    st.info("Vacuum completed")

st.header("📊 Current Table Preview")

try:
    df = pd.read_parquet(table_path)
    st.dataframe(df.head(100))
except Exception:
    st.write("No data yet")

# Create Table Button
if st.button("Create Table"):
    try:
        schema_fields = []
        for _, row in schema.iterrows():
            schema_fields.append(pa.field(row["column_name"], pa.type_for_alias(row["type"])))
        
        pa_schema = pa.schema(schema_fields)
        create_table(table_path, pa_schema)
        st.success("Table created!")
    except Exception as e:
        st.error(f"Error: {e}")

# Append Data Section
st.subheader("Append Data")
uploaded_file = st.file_uploader("Upload CSV/Parquet", type=["csv", "parquet"])
if uploaded_file:
    # Parse file and show preview
    if uploaded_file.name.endswith(".csv"):
        df = pd.read_csv(uploaded_file)
    else:
        df = pd.read_parquet(uploaded_file)
    
    st.dataframe(df.head())
    
    if st.button("Append Data"):
        table = pa.Table.from_pandas(df)
        try:
            append(table_path, table)
            st.success("Data appended!")
        except Exception as e:
            st.error(f"Error: {e}")

# Read Data Section
st.subheader("Read Data")
if st.button("Read Current Data"):
    try:
        data = read(table_path)
        df = data.to_pandas()
        st.dataframe(df)
    except Exception as e:
        st.error(f"Error: {e}")

# Compact/Vacuum Section
st.subheader("Maintenance")
col1, col2 = st.columns(2)
with col1:
    if st.button("Compact"):
        try:
            compact(table_path)
            st.success("Compacted!")
        except Exception as e:
            st.error(f"Error: {e}")
with col2:
    if st.button("Vacuum"):
        try:
            vacuum(table_path)
            st.success("Vacuumed!")
        except Exception as e:
            st.error(f"Error: {e}")