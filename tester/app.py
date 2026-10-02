import streamlit as st
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.csv
import pyarrow.dataset as ds
import pandas as pd
import os
import uuid
from engine import (
    create_table,
    append,
    delete_where,
    compact,
    vacuum,
    read,
    _read_operation_lock,
)
from data_gen import generate_junk_table, generate_data_from_schema
from streamlit_autorefresh import st_autorefresh
import time
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
import json

BASE_PATH = "/app/data"

# Ensure data directory exists
os.makedirs(BASE_PATH, exist_ok=True)

# File Monitor Setup
class FileChangeHandler(FileSystemEventHandler):
    def __init__(self, update_callback):
        self.update_callback = update_callback

    def on_any_event(self, event):
        self.update_callback()


def update_file_list():
    st.session_state.file_list_updated = True

def restart_observer(new_path):
    if os.path.exists(new_path):
        monitor_path = new_path
    else:
        monitor_path = BASE_PATH
    if 'observer' in st.session_state:
        st.session_state.observer.stop()
        st.session_state.observer.join()
    st.session_state.observer = Observer()
    st.session_state.observer.schedule(FileChangeHandler(update_file_list), path=monitor_path, recursive=True)
    st.session_state.observer.start()

if 'monitor_directory' not in st.session_state:
    st.session_state.monitor_directory = BASE_PATH

if 'observer' not in st.session_state:
    restart_observer(st.session_state.monitor_directory)
    st.session_state.file_list = []

if 'file_list_updated' not in st.session_state:
    st.session_state.file_list_updated = False

if 'current_page' not in st.session_state:
    st.session_state.current_page = "main_menu"

if 'operation_banner' not in st.session_state:
    st.session_state.operation_banner = None

st.set_page_config(layout="wide")
st.title("🧊 Data Engine Test Console")

def render_active_table_sidebar():
    if 'loaded_table_name' in st.session_state:
        with st.sidebar:
            st.markdown("### Active Table")
            st.write(f"**{st.session_state.loaded_table_name}**")
            st.write(st.session_state.loaded_table_path)
            if 'loaded_table_schema' in st.session_state:
                columns = st.session_state.loaded_table_schema.get("columns", [])
                st.write(f"Columns: {len(columns)}")
                ttl = st.session_state.loaded_table_schema.get("ttl", {})
                if ttl.get("enabled"):
                    st.write(f"TTL: {ttl.get('duration_days', 0)} days")
                else:
                    st.write("TTL: Disabled")


def render_back_button(position="top"):
    if st.session_state.current_page != "main_menu":
        if st.button("⬅️ Back to Main Menu", key=f"back_{st.session_state.current_page}_{position}"):
            st.session_state.current_page = "main_menu"
            st.rerun()


def render_operation_banner():
    if 'loaded_table_path' not in st.session_state:
        return

    lock_info = _read_operation_lock(st.session_state.loaded_table_path)
    if lock_info:
        action = lock_info.get("action", "operation")
        st.warning(f"⏳ {action.title()} is still running. Please wait before starting another operation.")
    elif st.session_state.get("operation_banner"):
        st.success(st.session_state.operation_banner)
        st.session_state.operation_banner = None


def render_advanced_summary(schema_data):
    if not schema_data:
        return

    partitions = schema_data.get("partitions", []) or []
    clustering = schema_data.get("clustering", []) or []
    ttl = schema_data.get("ttl", {}) or {}
    cloud_overrides = schema_data.get("cloud_overrides", {}) or {}

    st.subheader("Advanced Settings")
    col1, col2 = st.columns(2)
    with col1:
        st.markdown("**Partitions**")
        st.write(", ".join(partitions) if partitions else "None")
        st.markdown("**Clustering**")
        st.write(", ".join(clustering) if clustering else "None")
    with col2:
        st.markdown("**TTL**")
        if ttl.get("enabled"):
            st.write(f"Enabled — {ttl.get('duration_days', 0)} days")
        else:
            st.write("Disabled")
        st.markdown("**Cloud Overrides**")
        if cloud_overrides:
            st.json(cloud_overrides)
        else:
            st.write("None")


# =====================================================
# Table Loading Functions
# =====================================================

def get_available_tables():
    """List all tables in the data directory."""
    tables = []
    try:
        for item in os.listdir(BASE_PATH):
            item_path = os.path.join(BASE_PATH, item)
            if os.path.isdir(item_path) and os.path.exists(os.path.join(item_path, "_schemas")):
                tables.append(item)
    except Exception:
        pass
    return sorted(tables)


def load_table_schema(table_path: str):
    """Load the current schema for a table from _current_schema pointer."""
    try:
        pointer_path = os.path.join(table_path, "_current_schema")
        if os.path.exists(pointer_path):
            with open(pointer_path, "r") as f:
                pointer = json.load(f)

            schema_path = pointer.get("schema")
            if schema_path and os.path.exists(schema_path):
                with open(schema_path, "r") as f:
                    schema_data = json.load(f)

                # Handle both "columns" and "fields" keys for backward compatibility
                columns = schema_data.get("columns") or schema_data.get("fields", [])
                
                # Normalize schema columns so both name and column_name aliases exist.
                for col in columns:
                    if "column_name" not in col and "name" in col:
                        col["column_name"] = col["name"]
                    if "name" not in col and "column_name" in col:
                        col["name"] = col["column_name"]

                # Ensure schema_data has "columns" key for consistency
                if "columns" not in schema_data:
                    schema_data["columns"] = columns

                return schema_data
    except Exception as e:
        st.error(f"Error loading schema: {e}")
    return None


def schema_to_dataframe(schema_dict):
    """Convert a schema dict to a pandas DataFrame for the editor."""
    if not schema_dict or "columns" not in schema_dict:
        return None

    columns = []
    for col in schema_dict.get("columns", []):
        columns.append({
            "column_name": col.get("name") or col.get("column_name"),
            "type": col.get("type", "STRING"),
            "nullable": col.get("nullable", True),
            "primary_key": col.get("primary_key", False),
            "auto_generate": col.get("auto_generate", "NONE"),
            "default_value": col.get("default_value", ""),
            "description": col.get("description", "")
        })
    return pd.DataFrame(columns)


def append_data_without_manifest(table_path: str, table: pa.Table, partition_cols=None):
    data_dir = os.path.join(table_path, "data")
    os.makedirs(data_dir, exist_ok=True)

    if partition_cols:
        ds.write_dataset(
            data=table,
            base_dir=data_dir,
            format="parquet",
            partitioning=ds.partitioning(partition_cols, flavor="hive"),
            existing_data_behavior="overwrite_or_ignore",
        )
    else:
        for batch in table.to_batches():
            file_name = f"part-{uuid.uuid4().hex}.parquet"
            file_path = os.path.join(data_dir, file_name)
            pq.write_table(pa.Table.from_batches([batch]), file_path)


# Define supported types (cloud-agnostic)
COLUMN_TYPES = [
    "STRING", "INT", "FLOAT", "BOOLEAN", "TIMESTAMP", "DATE",
    "BYTES", "DECIMAL", "JSON", "ARRAY<STRING>", "ARRAY<INT>"
]


# Default schema
default_schema = pd.DataFrame({
    "column_name": ["sk_id", "weapon_id", "weapon_type", "weapon_attribute", "primary_skill", "group_skill", "event_date"],
    "type": ["STRING", "INT", "STRING", "STRING", "STRING", "STRING", "DATE"],
    "nullable": [False, False, False, False, False, False, False],
    "primary_key": [True, False, False, False, False, False, False],
    "auto_generate": ["UUID", "NONE", "NONE", "NONE", "NONE", "NONE", "NONE"],
    "default_value": ["", "", "", "", "", "", ""],
    "description": ["", "", "", "", "", "", ""]
})


def schema_editor(df, key_prefix):
    return st.data_editor(
        df,
        num_rows="dynamic",
        use_container_width=False,
        column_config={
            "column_name": st.column_config.TextColumn("Column Name", help="Name of the column"),
            "type": st.column_config.SelectboxColumn("Type", options=COLUMN_TYPES, help="Data type for the column"),
            "nullable": st.column_config.CheckboxColumn("Nullable", help="Whether the column can contain NULL values"),
            "primary_key": st.column_config.CheckboxColumn("Primary Key", help="Marks this column as part of the primary key"),
            "auto_generate": st.column_config.SelectboxColumn("Auto Generate", options=["NONE", "UUID", "SEQUENCE"], help="Automatically generate values for this column"),
            "default_value": st.column_config.TextColumn("Default Value", help="Default value for this column (literal or expression)"),
            "description": st.column_config.TextColumn("Description", help="Optional description or comment")
        },
        key=key_prefix
    )


# Main Menu
if st.session_state.current_page == "main_menu":
    st.header("Active Table")
    if 'loaded_table_name' in st.session_state:
        st.write(f"**{st.session_state.loaded_table_name}**")
        st.write(st.session_state.loaded_table_path)
        if 'loaded_table_schema' in st.session_state:
            columns = st.session_state.loaded_table_schema.get("columns", [])
            st.write(f"Columns: {len(columns)}")
            ttl = st.session_state.loaded_table_schema.get("ttl", {})
            if ttl.get("enabled"):
                st.write(f"TTL: {ttl.get('duration_days', 0)} days")
            else:
                st.write("TTL: Disabled")
    else:
        st.write("No table loaded")
    
    st.header("Options")
    if st.button("� Load Table", use_container_width=False):
        st.session_state.current_page = "load_table"
        st.rerun()
    st.write("")
    if st.button("➕ Create Table", use_container_width=False):
        st.session_state.current_page = "create_table"
        st.rerun()
    if 'loaded_table_name' in st.session_state:
        st.write("")
        if st.button("🔧 Table Operations", use_container_width=False):
            st.session_state.current_page = "table_operations"
            st.rerun()
        st.write("")
        if st.button("✏️ Modify Schema", use_container_width=False):
            st.session_state.current_page = "modify_schema"
            st.rerun()


# Table Operations Page
elif st.session_state.current_page == "table_operations":
    st.header("🔧 Table Operations")
    render_back_button("top")
    render_operation_banner()

    available_tables = get_available_tables()

    if 'loaded_table_name' not in st.session_state:
        if available_tables:
            st.warning("No Active Table set. Did you mean to go to Load Table?")
            if st.button("Go to Load Table", key="go_to_load_from_ops"):
                st.session_state.current_page = "load_table"
                st.rerun()
        else:
            st.warning("No Active Table set. No tables exist yet.")
            st.info("Create a new table first before using Table Operations.")
            if st.button("➕ Create a Table", key="go_to_create_from_ops"):
                st.session_state.current_page = "create_table"
                st.rerun()
    else:
        table_name = st.session_state.loaded_table_name
        table_path = st.session_state.loaded_table_path
        st.info(f"Operating on table: **{table_name}**")

        tab1, tab2, tab3, tab4, tab5 = st.tabs(["Append Data", "Delete Data", "Generate Data", "Compaction", "Cleanup"])

        with tab1:
            st.subheader("Append Data")
            uploaded_file = st.file_uploader("Upload CSV/Parquet", type=["csv", "parquet"], key="append_uploader")
            if uploaded_file:
                if uploaded_file.name.endswith(".csv"):
                    df = pd.read_csv(uploaded_file)
                else:
                    df = pd.read_parquet(uploaded_file)
                st.dataframe(df.head())

                create_snapshot = st.checkbox(
                    "Create snapshot + manifest",
                    value=True,
                    help="When enabled, append will write a data manifest and commit a new snapshot for the table.",
                    key="append_create_snapshot"
                )

                if st.button("Append Data", key="append_data_btn"):
                    table = pa.Table.from_pandas(df)
                    try:
                        if _read_operation_lock(table_path):
                            st.warning("Another operation is already running for this table. Please wait.")
                        else:
                            if create_snapshot:
                                append(table_path, table)
                                st.session_state.operation_banner = "Data appended successfully."
                            else:
                                append_data_without_manifest(table_path, table)
                                st.session_state.operation_banner = "Data appended without updating snapshots/manifests."
                            st.session_state.file_list_updated = True
                    except Exception as e:
                        st.error(f"Error: {e}")

        with tab2:
            st.subheader("Delete Data")
            delete_condition = st.text_input("Delete Condition (e.g., column_name = 'value')", key="delete_condition")
            if st.button("Delete Data", key="delete_data_btn"):
                try:
                    if _read_operation_lock(table_path):
                        st.warning("Another operation is already running for this table. Please wait.")
                    else:
                        delete_where(table_path, delete_condition)
                        st.session_state.operation_banner = "Data deleted successfully."
                        st.session_state.file_list_updated = True
                except Exception as e:
                    st.error(f"Error: {e}")

        with tab3:
            st.subheader("Generate Data")
            gen_col1, gen_col2 = st.columns(2)
            with gen_col1:
                num_records = st.number_input("Number of Records", min_value=1, max_value=100000, value=100, step=100, key="gen_num_records")
            with gen_col2:
                output_format = st.selectbox("Output Format", ["Parquet", "CSV"], key="gen_format")
            if st.button("🎲 Generate Sample Data", key="generate_sample_btn"):
                try:
                    schema_dict = st.session_state.loaded_table_schema["columns"]
                    output_ext = "parquet" if output_format == "Parquet" else "csv"
                    output_filename = f"/tmp/{table_name}_sample_{num_records}.{output_ext}"

                    file_path = generate_data_from_schema(
                        schema=schema_dict,
                        num_records=num_records,
                        output_format=output_ext,
                        output_path=output_filename
                    )

                    if output_format == "Parquet":
                        preview_table = pa.parquet.read_table(output_filename)
                    else:
                        preview_table = pa.csv.read_csv(output_filename)

                    # Store in session state to persist across reruns
                    st.session_state.generated_preview_table = preview_table
                    st.session_state.generated_output_filename = output_filename
                    st.session_state.generated_output_format = output_format
                    st.session_state.file_list_updated = True
                    
                    st.success(f"✅ Generated {num_records} records in {output_format} format")
                    st.info(f"File saved to: {file_path}")
                except Exception as e:
                    st.error(f"Error generating data: {e}")
            
            # Display generated data if it exists in session state
            if 'generated_preview_table' in st.session_state:
                preview_table = st.session_state.generated_preview_table
                output_filename = st.session_state.generated_output_filename
                output_format = st.session_state.generated_output_format
                
                preview_df = preview_table.to_pandas()
                st.dataframe(preview_df.head(20), use_container_width=False)

                with open(output_filename, "rb") as f:
                    st.download_button(
                        label=f"⬇️ Download {output_format} ({len(preview_table)} rows)",
                        data=f.read(),
                        file_name=os.path.basename(output_filename),
                        mime="application/octet-stream",
                        key="download_gen_data"
                    )

                if st.button("📥 Append to Table", key="append_generated_data"):
                    try:
                        append(table_path, preview_table)
                        st.success("Generated data appended to table with snapshot and manifest updated!")
                        st.session_state.file_list_updated = True
                    except Exception as e:
                        st.error(f"Error appending data: {e}")

        with tab4:
            st.subheader("Compact Table")
            st.write("Optimize table files by combining and compacting them.")
            
            compact_col1, compact_col2 = st.columns(2)
            
            with compact_col1:
                target_file_size = st.number_input(
                    "Target File Size (MB)",
                    min_value=1,
                    max_value=1000,
                    value=100,
                    step=10,
                    help="Target size for compacted Parquet files. Files will be split if necessary to approach this size."
                )
            
            with compact_col2:
                optimize_size = st.checkbox(
                    "Optimize file sizes",
                    value=True,
                    help="When enabled, compaction will attempt to create files close to the target size."
                )
            
            # Read cleanup preferences from the Cleanup tab (stored in session_state)
            enable_cleanup = st.session_state.get("enable_cleanup_after_compaction", True)
            ttl_days = st.session_state.get("cleanup_ttl_days", 7)

            st.markdown("---")

            if st.button("🔄 Compact Table Now", key="compact_table_btn", use_container_width=True):
                try:
                    with st.spinner("Compacting table... This may take a moment."):
                        target_mb = target_file_size if optimize_size else None
                        compact(table_path, target_file_size_mb=target_mb, cleanup_old_files=enable_cleanup, old_file_ttl_days=ttl_days)
                        st.success("✅ Table compacted successfully!")
                        msg = f"Files optimized to approximately {target_file_size}MB each." if optimize_size else "Files have been combined."
                        if enable_cleanup:
                            msg += f" Old files kept for {ttl_days} days before cleanup."
                        st.info(msg)
                        st.session_state.file_list_updated = True
                except Exception as e:
                    st.error(f"Error compacting table: {e}")

        with tab5:
            st.subheader("Cleanup Old Files")
            st.write("Manage deletion of unreferenced parquet files and TTL settings.")

            col1, col2 = st.columns(2)
            with col1:
                st.checkbox(
                    "Cleanup old files after compaction",
                    value=st.session_state.get("enable_cleanup_after_compaction", True),
                    key="enable_cleanup_after_compaction",
                    help="Automatically remove old parquet files that are no longer referenced by active snapshots."
                )
            with col2:
                st.number_input(
                    "File TTL (days)",
                    min_value=1,
                    max_value=365,
                    value=st.session_state.get("cleanup_ttl_days", 7),
                    step=1,
                    key="cleanup_ttl_days",
                    help="Number of days to keep unreferenced files before deletion (default 7 days)."
                )

            st.markdown("---")
            if st.button("🧹 Run Cleanup Now", key="run_cleanup_now"):
                try:
                    with st.spinner("Cleaning up old parquet files..."):
                        deleted = vacuum(table_path, cleanup_ttl_days=st.session_state.get("cleanup_ttl_days", 7))
                        st.success(f"🧹 Cleanup complete — {deleted} files deleted.")
                        st.session_state.file_list_updated = True
                except Exception as e:
                    st.error(f"Error during cleanup: {e}")
    render_back_button("bottom")


# Load Table Page
elif st.session_state.current_page == "load_table":
    st.header("📂 Load Table")
    render_back_button("top")

    available_tables = get_available_tables()

    if available_tables:
        selected_table = st.selectbox("Select a table", available_tables, key="load_select_table")

        if st.button("📥 Load Table", key="load_table_btn"):
            table_path = os.path.join(BASE_PATH, selected_table)
            schema_data = load_table_schema(table_path)

            if schema_data:
                st.session_state.loaded_table_name = selected_table
                st.session_state.loaded_table_path = table_path
                st.session_state.loaded_table_schema = schema_data
                st.session_state.loaded_schema_df = schema_to_dataframe(schema_data)
                restart_observer(table_path)
                st.success(f"✅ Loaded table: {selected_table}")
                st.info("You can now perform operations on this table from the 'Table Operations' section.")
            else:
                st.error("Failed to load schema")

        if 'loaded_table_schema' in st.session_state and st.session_state.loaded_table_name == selected_table:
            st.subheader("Schema Columns")
            st.dataframe(st.session_state.loaded_schema_df, use_container_width=False)
            render_advanced_summary(st.session_state.loaded_table_schema)
    else:
        st.info("No tables found to load.")
        st.markdown("Start by creating a new table using the button below.")
        if st.button("➕ Create a New Table", use_container_width=False, key="load_no_tables_create_btn"):
            st.session_state.current_page = "create_table"
            st.rerun()
    render_back_button("bottom")


# Modify Schema Page
elif st.session_state.current_page == "modify_schema":
    st.header("✏️ Modify Schema")
    render_back_button("top")

    available_tables = get_available_tables()

    if 'loaded_table_name' not in st.session_state:
        if available_tables:
            st.warning("No Active Table set. Did you mean to go to Load Table?")
            if st.button("Go to Load Table", key="go_to_load_from_modify"):
                st.session_state.current_page = "load_table"
                st.rerun()
        else:
            st.warning("No Active Table set. No tables exist yet.")
            st.info("Create a new table first before modifying schemas.")
            if st.button("➕ Create a Table", key="go_to_create_from_modify"):
                st.session_state.current_page = "create_table"
                st.rerun()
    else:
        table_name = st.session_state.loaded_table_name
        table_path = st.session_state.loaded_table_path
        schema_df = st.session_state.loaded_schema_df
        schema_data = st.session_state.loaded_table_schema

        # Initialize advanced settings from loaded schema
        if 'modify_partition_type' not in st.session_state:
            partitions = schema_data.get("partitions", [])
            if partitions:
                st.session_state.modify_partition_type = partitions[0].get("type", "none")
                st.session_state.modify_partition_cols = [p.get("column") for p in partitions]
            else:
                st.session_state.modify_partition_type = "none"
                st.session_state.modify_partition_cols = []
        if 'modify_ttl_enabled' not in st.session_state:
            ttl = schema_data.get("ttl", {})
            st.session_state.modify_ttl_enabled = ttl.get("enabled", False)
            st.session_state.modify_ttl_days = ttl.get("duration_days", 365)
        if 'modify_clustering_cols' not in st.session_state:
            clustering = schema_data.get("clustering", [])
            st.session_state.modify_clustering_cols = clustering
        if 'modify_enable_overrides' not in st.session_state:
            cloud_overrides = schema_data.get("cloud_overrides", {})
            st.session_state.modify_enable_overrides = bool(cloud_overrides)
            # Initialize specific overrides if present
            if "gcp" in cloud_overrides:
                st.session_state.modify_bq_require_filter = cloud_overrides["gcp"].get("bigquery", {}).get("require_partition_filter", False)
                st.session_state.modify_bq_expiration = cloud_overrides["gcp"].get("bigquery", {}).get("partition_expiration_days", 0)
            else:
                st.session_state.modify_bq_require_filter = False
                st.session_state.modify_bq_expiration = 0
            if "azure" in cloud_overrides:
                st.session_state.modify_synapse_distribution = cloud_overrides["azure"].get("synapse", {}).get("distribution", "ROUND_ROBIN")
                st.session_state.modify_synapse_index = cloud_overrides["azure"].get("synapse", {}).get("index_type", "CLUSTERED COLUMNSTORE")
            else:
                st.session_state.modify_synapse_distribution = "ROUND_ROBIN"
                st.session_state.modify_synapse_index = "CLUSTERED COLUMNSTORE"

        st.info(f"Modifying schema for table: **{table_name}**")

        st.subheader("1. Define Schema")
        edited_schema = schema_editor(schema_df, "modify_schema_editor")

        st.divider()
        st.subheader("2. Advanced Settings")

        adv_col1, adv_col2 = st.columns(2)
        with adv_col1:
            partition_type = st.selectbox(
                "Partition Type",
                ["none", "time", "integer"],
                index=["none", "time", "integer"].index(st.session_state.modify_partition_type),
                key="modify_partition_type"
            )
            if partition_type != "none":
                partition_cols = st.multiselect(
                    "Partition Columns",
                    options=edited_schema["column_name"].tolist(),
                    default=st.session_state.modify_partition_cols,
                    key="modify_partition_cols"
                )
            else:
                partition_cols = []

        with adv_col2:
            ttl_enabled = st.checkbox("Enable TTL", value=st.session_state.modify_ttl_enabled, key="modify_ttl_enabled")
            if ttl_enabled:
                ttl_days = st.number_input(
                    "TTL (days)",
                    min_value=1,
                    value=st.session_state.modify_ttl_days,
                    key="modify_ttl_days"
                )
            else:
                ttl_days = 365

        st.subheader("Clustering")
        clustering_cols = st.multiselect(
            "Cluster By Columns",
            options=edited_schema["column_name"].tolist(),
            default=st.session_state.modify_clustering_cols,
            key="modify_clustering_cols"
        )

        st.subheader("Cloud Overrides")
        enable_overrides = st.checkbox("Enable Cloud-Specific Overrides", value=st.session_state.modify_enable_overrides, key="modify_enable_overrides")
        cloud_overrides = {}

        if enable_overrides:
            cloud_col1, cloud_col2 = st.columns(2)
            with cloud_col1:
                st.markdown("### Google Cloud (BigQuery)")
                bq_require_partition_filter = st.checkbox(
                    "Require Partition Filter",
                    value=st.session_state.modify_bq_require_filter,
                    key="modify_bq_require_filter"
                )
                bq_partition_expiration = st.number_input(
                    "Partition Expiration (days)",
                    min_value=0,
                    value=st.session_state.modify_bq_expiration,
                    key="modify_bq_expiration"
                )
                cloud_overrides["gcp"] = {
                    "bigquery": {
                        "require_partition_filter": bq_require_partition_filter,
                        "partition_expiration_days": bq_partition_expiration,
                    }
                }

            with cloud_col2:
                st.markdown("### Azure (Synapse)")
                synapse_distribution = st.selectbox(
                    "Distribution Strategy",
                    ["ROUND_ROBIN", "HASH", "REPLICATE"],
                    index=["ROUND_ROBIN", "HASH", "REPLICATE"].index(st.session_state.modify_synapse_distribution),
                    key="modify_synapse_distribution"
                )
                synapse_index_type = st.selectbox(
                    "Index Type",
                    ["CLUSTERED COLUMNSTORE", "CLUSTERED INDEX", "HEAP"],
                    index=["CLUSTERED COLUMNSTORE", "CLUSTERED INDEX", "HEAP"].index(st.session_state.modify_synapse_index),
                    key="modify_synapse_index"
                )
                cloud_overrides["azure"] = {
                    "synapse": {
                        "distribution": synapse_distribution,
                        "index_type": synapse_index_type,
                    }
                }

        if st.button("💾 Save Schema Changes", key="save_schema_changes_btn"):
            # Update schema
            st.session_state.loaded_schema_df = edited_schema
            st.session_state.loaded_table_schema["columns"] = edited_schema.to_dict(orient="records")
            
            # Update advanced settings
            partitions = []
            if partition_type != "none":
                for col in partition_cols:
                    partitions.append({"type": partition_type, "column": col})
            st.session_state.loaded_table_schema["partitions"] = partitions
            
            st.session_state.loaded_table_schema["ttl"] = {"enabled": ttl_enabled, "duration_days": ttl_days}
            st.session_state.loaded_table_schema["clustering"] = clustering_cols
            st.session_state.loaded_table_schema["cloud_overrides"] = cloud_overrides if enable_overrides else {}
            
            # Update session state for persistence
            st.session_state.modify_partition_type = partition_type
            st.session_state.modify_partition_cols = partition_cols
            st.session_state.modify_ttl_enabled = ttl_enabled
            st.session_state.modify_ttl_days = ttl_days
            st.session_state.modify_clustering_cols = clustering_cols
            st.session_state.modify_enable_overrides = enable_overrides
            if enable_overrides:
                st.session_state.modify_bq_require_filter = bq_require_partition_filter
                st.session_state.modify_bq_expiration = bq_partition_expiration
                st.session_state.modify_synapse_distribution = synapse_distribution
                st.session_state.modify_synapse_index = synapse_index_type
            
            st.success("Schema changes saved! (Note: Actual schema update in engine not implemented yet)")
    render_back_button("bottom")


# Create Table Page
elif st.session_state.current_page == "create_table":
    st.header("➕ Create Table")
    render_back_button("top")

    if 'create_table_name' not in st.session_state:
        st.session_state.create_table_name = "Test_Table_1"
    if 'create_table_description' not in st.session_state:
        st.session_state.create_table_description = ""
    if 'create_table_schema' not in st.session_state:
        st.session_state.create_table_schema = default_schema.copy()

    st.subheader("1. Table Information")
    col1, col2 = st.columns(2)
    with col1:
        table_name = st.text_input(
            "Table Name",
            value=st.session_state.create_table_name,
            key="create_table_name_input"
        )
        st.session_state.create_table_name = table_name
    with col2:
        table_description = st.text_area(
            "Table Description (optional)",
            value=st.session_state.create_table_description,
            key="create_table_desc_input",
            height=1
        )
        st.session_state.create_table_description = table_description

    st.divider()
    st.subheader("2. Define Schema")
    schema = schema_editor(st.session_state.create_table_schema, "create_table_schema_editor")
    st.session_state.create_table_schema = schema

    st.divider()
    st.subheader("3. Advanced Settings")

    adv_col1, adv_col2 = st.columns(2)
    with adv_col1:
        partition_type = st.selectbox(
            "Partition Type",
            ["none", "time", "integer"],
            key="create_partition_type"
        )
        if partition_type != "none":
            partition_cols = st.multiselect(
                "Partition Columns",
                options=schema["column_name"].tolist(),
                key="create_partition_cols"
            )
        else:
            partition_cols = []

    with adv_col2:
        ttl_enabled = st.checkbox("Enable TTL", key="create_ttl_enabled")
        if ttl_enabled:
            ttl_days = st.number_input(
                "TTL (days)",
                min_value=1,
                value=365,
                key="create_ttl_days"
            )
        else:
            ttl_days = 365

    st.subheader("Clustering")
    clustering_cols = st.multiselect(
        "Cluster By Columns",
        options=schema["column_name"].tolist(),
        key="create_clustering_cols"
    )

    st.subheader("Cloud Overrides")
    enable_overrides = st.checkbox("Enable Cloud-Specific Overrides", key="create_enable_overrides")
    cloud_overrides = {}

    if enable_overrides:
        cloud_col1, cloud_col2 = st.columns(2)
        with cloud_col1:
            st.markdown("### Google Cloud (BigQuery)")
            bq_require_partition_filter = st.checkbox(
                "Require Partition Filter",
                key="create_bq_require_filter"
            )
            bq_partition_expiration = st.number_input(
                "Partition Expiration (days)",
                min_value=0,
                value=0,
                key="create_bq_expiration"
            )
            cloud_overrides["gcp"] = {
                "bigquery": {
                    "require_partition_filter": bq_require_partition_filter,
                    "partition_expiration_days": bq_partition_expiration,
                }
            }

        with cloud_col2:
            st.markdown("### Azure (Synapse)")
            synapse_distribution = st.selectbox(
                "Distribution Strategy",
                ["ROUND_ROBIN", "HASH", "REPLICATE"],
                key="create_synapse_distribution"
            )
            synapse_index_type = st.selectbox(
                "Index Type",
                ["CLUSTERED COLUMNSTORE", "CLUSTERED INDEX", "HEAP"],
                key="create_synapse_index"
            )
            cloud_overrides["azure"] = {
                "synapse": {
                    "distribution": synapse_distribution,
                    "index_type": synapse_index_type,
                }
            }

    st.divider()
    st.subheader("4. Review & Create")

    create_col1, create_col2, create_col3 = st.columns(3)
    with create_col1:
        if st.button("👁️ Preview Schema", use_container_width=False, key="create_preview_schema_btn"):
            final_schema = {
                "table_name": table_name,
                "description": table_description,
                "columns": schema.to_dict(orient="records"),
                "partition_cols": partition_cols,
                "partition_flavor": "hive",
                "clustering": clustering_cols,
                "ttl": {"enabled": ttl_enabled, "duration_days": ttl_days},
                "cloud_overrides": cloud_overrides,
            }
            with st.expander("📋 Full Schema JSON", expanded=True):
                st.json(final_schema)

    with create_col2:
        if st.button("📊 Preview Data", use_container_width=False, key="create_preview_data_btn"):
            try:
                schema_dict = schema.to_dict(orient="records")
                preview_table = generate_data_from_schema(
                    schema=schema_dict,
                    num_records=5,
                    output_format="arrow"
                )
                preview_df = preview_table.to_pandas()
                with st.expander("📊 Sample Data", expanded=True):
                    st.dataframe(preview_df, use_container_width=False)
            except Exception as e:
                st.error(f"Error generating preview: {e}")

    with create_col3:
        if st.button("✅ Create Table", use_container_width=False, key="create_table_final_btn"):
            if not table_name.strip():
                st.error("Please enter a table name")
            elif len(schema) == 0:
                st.error("Please define at least one column")
            else:
                table_path = os.path.join(BASE_PATH, table_name)
                if os.path.exists(table_path):
                    st.warning(f"A table named '{table_name}' already exists. Choose a different name or load the existing table.")
                else:
                    try:
                        final_schema = {
                            "table_name": table_name,
                            "description": table_description,
                            "columns": schema.to_dict(orient="records"),
                            "partition_cols": partition_cols,
                            "partition_flavor": "hive",
                            "clustering": clustering_cols,
                            "ttl": {"enabled": ttl_enabled, "duration_days": ttl_days},
                            "cloud_overrides": cloud_overrides,
                        }
                        create_table(table_path, final_schema)
                        st.success(f"✅ Table '{table_name}' created successfully!")
                        st.session_state.loaded_table_name = table_name
                        st.session_state.loaded_table_path = table_path
                        st.session_state.loaded_table_schema = final_schema
                        st.session_state.loaded_schema_df = schema
                        st.session_state.file_list_updated = True
                        st.info("Table loaded into session. You can now use Table Operations or Modify Schema.")
                    except Exception as e:
                        st.error(f"Error creating table: {e}")
    render_back_button("bottom")


# =====================================================
# File List Helper
# =====================================================

def get_file_list(base_path):
    files = []
    dirs = []
    for root, dirnames, filenames in os.walk(base_path):
        # Filter out /old/ directories and their contents
        dirnames[:] = [d for d in dirnames if d != "old" and "/old/" not in os.path.join(root, d)]
        
        for dirname in dirnames:
            dirpath = os.path.join(root, dirname)
            rel_path = os.path.relpath(dirpath, base_path)
            # Skip if path contains /old/
            if "/old/" in rel_path or rel_path.startswith("old"):
                continue
            mtime = os.path.getmtime(dirpath)
            dirs.append({
                "Type": "Directory",
                "Path": rel_path,
                "Modified": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(mtime))
            })
        for filename in filenames:
            filepath = os.path.join(root, filename)
            rel_path = os.path.relpath(filepath, base_path)
            # Skip files in /old/ directories
            if "/old/" in rel_path:
                continue
            mtime = os.path.getmtime(filepath)
            files.append({
                "Type": "File",
                "Path": rel_path,
                "Modified": time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(mtime))
            })
    return dirs + files


# Live File Monitor (always visible at bottom)
st.header("📁 Live File Monitor")

if st.button("🔄", key="refresh_file_monitor", help="Refresh file list"):
    st.session_state.file_list_updated = True

# Auto-refresh every 2 seconds
st_autorefresh(interval=2000, key="file_monitor")

monitor_root = st.session_state.monitor_directory

if st.session_state.file_list_updated or not st.session_state.file_list:
    st.session_state.file_list = get_file_list(monitor_root)
    st.session_state.file_list_updated = False

# Split into files and directories
files_list = [item for item in st.session_state.file_list if item["Type"] == "File"]
dirs_list = [item for item in st.session_state.file_list if item["Type"] == "Directory"]

all_dirs = ["."] + sorted({os.path.relpath(d["Path"], ".") for d in dirs_list})
current_rel = os.path.relpath(monitor_root, BASE_PATH) if monitor_root != BASE_PATH else "."
if current_rel not in all_dirs:
    all_dirs.insert(0, current_rel)

# Directory selection
info_col, dropdown_col = st.columns([3, 2])
with info_col:
    st.write(f"**Current Directory:** {monitor_root}")
with dropdown_col:
    new_monitor = st.selectbox("Choose directory", all_dirs, index=all_dirs.index(current_rel), key="monitor_dir_select")
selected_monitor = BASE_PATH if new_monitor == "." else os.path.join(BASE_PATH, new_monitor)
if selected_monitor != st.session_state.monitor_directory:
    st.session_state.monitor_directory = selected_monitor
    restart_observer(selected_monitor)
    st.session_state.file_list_updated = True

# Files and directories
st.subheader("Files & Directories")
df_files = pd.DataFrame(st.session_state.file_list)
st.dataframe(df_files, use_container_width=False)

# File preview selector
st.subheader("File Preview")
file_options = [""] + [f["Path"] for f in files_list]
selected_file = st.selectbox("Select a file to preview", file_options, key="file_preview_select")

# Actual file preview
if selected_file:
    file_path = os.path.join(monitor_root, selected_file)
    if os.path.exists(file_path):
        try:
            if selected_file.endswith('.parquet'):
                table = pa.parquet.read_table(file_path)
                df = table.to_pandas()
                st.dataframe(df.head(50), use_container_width=False)
            elif selected_file.endswith('.csv'):
                df = pd.read_csv(file_path)
                st.dataframe(df.head(50), use_container_width=False)
            elif selected_file.endswith('.json'):
                with open(file_path, 'r') as f:
                    data = json.load(f)
                st.json(data)
            else:
                # Try to read as text
                with open(file_path, 'r') as f:
                    content = f.read()
                st.text_area("File Content", content, height=300, key="file_content_preview")
        except Exception as e:
            st.error(f"Error previewing file: {e}")
    else:
        st.error("File not found")
else:
    st.info("Select a file from the list to preview its contents.")
