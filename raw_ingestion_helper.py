# Databricks notebook source
# DBTITLE 1,Import Libraries
from pyspark.sql.types import StructType
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit, when, col, count, to_date
from datetime import datetime
import os
import json

# COMMAND ----------

# DBTITLE 1,Record Process Start Time
start_time = datetime.today()

# COMMAND ----------

# DBTITLE 1,Run raw_ingestion_helper Notebook to Import Helper Functions
# MAGIC %run ../helper/raw_ingestion_helper

# COMMAND ----------

# MAGIC %run ../frameworks/control_framework

# COMMAND ----------

# MAGIC %run ../helper/historical_loading_helper

# COMMAND ----------

# DBTITLE 1,Create Widgets
dbutils.widgets.text("reg_id", "")
dbutils.widgets.text("pipeline_id", "")
dbutils.widgets.text("file_name", "")
dbutils.widgets.text("valuation_dt", "")
dbutils.widgets.text("command_id", "")
dbutils.widgets.text("requestor_emp_id", "")
dbutils.widgets.text("requestor_emp_email", "")
dbutils.widgets.text("SubOrchestrationWebHook", "")

# COMMAND ----------

# DBTITLE 1,Get Parameters from Widgets
reg_id = int(dbutils.widgets.get("reg_id"))
pipeline_id = dbutils.widgets.get("pipeline_id")
file_name = dbutils.widgets.get("file_name")
valuation_dt = dbutils.widgets.get("valuation_dt")
command_id = dbutils.widgets.get("command_id")
requestor_emp_id = dbutils.widgets.get("requestor_emp_id")
requestor_emp_email = dbutils.widgets.get("requestor_emp_email")
web_hook_url = dbutils.widgets.get("SubOrchestrationWebHook")

# COMMAND ----------

# DBTITLE 1,Set Notebook Config Variables
trg_tbl_typ = "raw"
stage_name = "Raw Ingestion"

# COMMAND ----------

# DBTITLE 1,Create Logging Dictionary
status_params = dict()
status_params["reg_id"] = reg_id
status_params["pipeline_id"] = pipeline_id
status_params["start_timestamp"] = start_time
status_params["stage_name"] = stage_name
status_params["valuation_date"] = datetime.strptime(valuation_dt, "%Y-%m-%d").date()

# COMMAND ----------

# DBTITLE 1,Get Registry details
try:
    registry_df = read_registry(reg_id)
    val_dt_path = valuation_dt.replace('-', '')
    ingestion_config_file_nm = str(registry_df.first()["config_file_name"]).strip()
    txt_raw_file_path = file_root_storage + str(registry_df.first()["destination_path"]).strip().replace("<asofDate>", val_dt_path)
    destination_path = str(registry_df.first()["destination_path"]).strip().replace("<asofDate>", val_dt_path)
    ingestion_config_file_path = file_root_storage + ingestion_config_file_nm
    app_name = str(registry_df.first()["application_name"]).strip()
    source_name = str(registry_df.first()["source_name"]).strip()
    source_category = str(registry_df.first()["source_category"]).strip()
    feed_cd = str(registry_df.first()["intake_source_code"]).strip()
    canonical_domain = str(registry_df.first()["canonical_domain"]).strip()
    basis = str(registry_df.first()["basis"]).strip()
    country = str(registry_df.first()["country"]).strip()
    segment = str(registry_df.first()["segment"]).strip()
    product = str(registry_df.first()["product"]).strip()
    year, month, day = valuation_dt.split("-")
    file_location = txt_raw_file_path + "/" + file_name
    directory_location = txt_raw_file_path
    status_params["application_name"] = app_name

except Exception as e:
    status_params["status"] = "Failure"
    status_params["status_msg"] = f"""Failed reading registry table: {registry_tbl_nm} or Column Names not as expected. Error Msg: {str(e)}"""
    status_params["disposition"] = "Fatal"
    status_params["application_name"] = None
    log_ingestion_status(status_params)
    dbutils.notebook.exit(status_params["status"])

# COMMAND ----------

# DBTITLE 1,Get Config details
try:
    config_df = read_config(ingestion_config_file_path)

    # newly added to find source details
    file_format = str(config_df.first()["rawingestion_file_format"]).strip().lower()

    config_cols_list = [
        "rawingestion_hasheader",
        "rawingestion_file_format",
        "rawingestion_delimiter",
        "rawingestion_delimited_file_read_mode",
        "rawingestion_process_name",
        "rawingestion_process_id",
        "rawingestion_batch_key",
        "rawingestion_malformed_records_threshold",
        "rawingestion_controls_admin_control_header_flag",
        "rawingestion_controls_admin_control_delimiter"
    ]

    if "rawingestion_controls_admin_control_header_flag" in config_df.schema.fieldNames():
        config_cols_list.append("rawingestion_controls_admin_control_header_flag")

    if "rawingestion_controls_admin_control_delimiter" in config_df.schema.fieldNames():
        config_cols_list.append("rawingestion_controls_admin_control_delimiter")

    # need additional columns for connection if source type is a database server
    db_col_list = [
        f"rawingestion_db_params_{env}_hostname",
        f"rawingestion_db_params_{env}_instance",
        f"rawingestion_db_params_{env}_domain",
        f"rawingestion_db_params_{env}_username_key",
        f"rawingestion_db_params_{env}_password_key",
    ]
    # add SQL query column name for DB sources
    db_col_list.append("rawingestion_sql_query")

    if file_format == "sqlserver":
        config_cols_list = config_cols_list + db_col_list

    config_df = config_df.select(config_cols_list).distinct()

except Exception as e:
    status_params["status"] = "Failure"
    status_params["status_msg"] = f"""Failed reading ingestion config at path: {ingestion_config_file_nm}. Error Msg: {str(e)}"""
    status_params["disposition"] = "Fatal"
    log_ingestion_status(status_params)
    dbutils.notebook.exit(status_params["status"])

# COMMAND ----------

# DBTITLE 1,Notebook Parameter Dictionary for MetaData Cols
dbutils_params_dict = dict()
dbutils_params_dict["registry_id"] = reg_id
dbutils_params_dict["valuation_date"] = valuation_dt
dbutils_params_dict["file_name"] = file_name
dbutils_params_dict["requestor_emp_id"] = requestor_emp_id
dbutils_params_dict["requestor_emp_email"] = requestor_emp_email

# COMMAND ----------

for row in config_df.collect():
    # ---------------------------------------------------------
    # 1. Parse Configurations
    # ---------------------------------------------------------
    try:
        v_hasheader = str(row["rawingestion_hasheader"]).strip().lower()
        v_hasheader = "false" if v_hasheader == "" else v_hasheader

        v_dateformat = str(row["rawingestion_dateformat"]).strip()
        proc_dt_flag = str(row["rawingestion_include_process_date"]).strip().lower()

        file_format = str(row["rawingestion_file_format"]).strip().lower()
        if file_format not in ["delimited", "fixed width", "excel", "sqlserver"]:
            raise Exception("Invalid file_format specified in the JSON Config. file_format can either be delimited or fixed width or excel or sqlserver")

        delimiter = str(row["rawingestion_delimiter"])
        v_sheet_name = str(row["rawingestion_excel_sheet_name"]).strip()
        read_mode = str(row["rawingestion_delimited_file_read_mode"]).strip().upper()

        skip_first_n_rows = str(row["rawingestion_skip_first_n_rows"]).strip()
        skip_first_n_rows = 0 if skip_first_n_rows == "" else int(skip_first_n_rows)
        
        skip_last_n_rows = str(row["rawingestion_skip_last_n_rows"]).strip()
        skip_last_n_rows = 0 if skip_last_n_rows == "" else int(skip_last_n_rows)

        malformed_records_threshold = str(row["rawingestion_malformed_records_threshold"]).strip()
        malformed_records_threshold = 10 if malformed_records_threshold == "" else int(malformed_records_threshold)

        filter_expr = str(row["rawingestion_filter_condition"]).strip()

        output_catalog = str(row["rawingestion_output_table_catalog"]).strip() + "_" + current_env
        output_tbl_db = str(row["rawingestion_output_table_database"]).strip()
        output_tbl_nm = str(row["rawingestion_output_table_name"]).strip()

        encrypt_cols = str(row["rawingestion_encrypt_col"]).strip()
        drop_duplicates_flag = str(row["rawingestion_drop_duplicates"]).strip().lower()
        populate_file_name_column = str(row["rawingestion_populate_file_name_column"]).strip().lower()

        process_name = str(row["rawingestion_process_name"]).strip()
        status_params["stage_name"] = f"{process_name} - Data"

        process_id = int(str(row["rawingestion_process_id"]).strip())
        status_params["process_id"] = process_id

        rawingestion_control_point_name = str(row["rawingestion_control_point_name"]).strip()

        batch_key_cols_list = [
            column.strip().lower()
            for column in str(row["rawingestion_batch_key"]).split(",")
        ]

        controls_config_file_path = str(row["rawingestion_controls_config_file_path"]).strip()

        admin_control_ingestion_flag = (
            str(row["rawingestion_controls_admin_control_ingestion"]).strip().lower() == "true"
        )

        admin_control_separate_file_flag = (
            str(row["rawingestion_controls_admin_control_separate_file"]).strip().lower() == "true"
        )

        admin_control_at_footer_flag = (
            str(row["rawingestion_controls_admin_control_at_footer"]).strip().lower() == "true"
        )

        admin_control_filter_condition = str(
            row["rawingestion_controls_admin_control_filter_condition"]
        ).strip()

        admin_control_point_name = str(
            row["rawingestion_controls_admin_control_point_name"]
        ).strip()

        admin_control_header_flag = (
            str(row["rawingestion_controls_admin_control_header_flag"]).strip().lower() == "true"
        )

        admin_control_delimiter = str(
            row["rawingestion_controls_admin_control_delimiter"]
        ).strip()

        admin_control_skip_rows = 1 if admin_control_header_flag else 0

        if output_catalog == "" or output_tbl_db == "" or output_tbl_nm == "":
            raise Exception("Invalid output Catalog or DB or Table Name in JSON Config.")

        if file_format == "delimited" and delimiter == "":
            raise Exception("Invalid delimiter. Blank delimiter not allowed in JSON Config for file format - delimited")

        if file_format == "fixed width" and v_hasheader == "true":
            raise Exception("v_hasheader cannot be true for file_format - fixed width. For file_format - fixed width, column details is required.")

        params_dict = dict()
        params_dict["file_location"] = file_location
        params_dict["v_dateformat"] = v_dateformat
        params_dict["v_hasheader"] = v_hasheader
        params_dict["delimiter"] = delimiter
        params_dict["read_mode"] = read_mode
        params_dict["skip_first_n_rows"] = skip_first_n_rows
        params_dict["skip_last_n_rows"] = skip_last_n_rows
        params_dict["malformed_records_threshold"] = malformed_records_threshold
        params_dict["valuation_date"] = valuation_dt
        params_dict["control_config_file_path"] = controls_config_file_path
        params_dict["canonical_domain"] = canonical_domain
        params_dict["registry_id"] = reg_id
        params_dict["application_name"] = app_name
        params_dict["intake_source_code"] = feed_cd
        params_dict["source_name"] = source_name
        params_dict["basis"] = basis
        params_dict["country"] = country
        params_dict["admin_control_at_footer_flag"] = admin_control_at_footer_flag
        params_dict["admin_control_separate_file_flag"] = admin_control_separate_file_flag
        params_dict["admin_control_filter_condition"] = admin_control_filter_condition
        params_dict["destination_path"] = destination_path
        params_dict["file_name"] = file_name
        params_dict["admin_control_skip_rows"] = admin_control_skip_rows
        params_dict["admin_control_delimiter"] = admin_control_delimiter
        params_dict["segment"] = segment
        params_dict["product"] = product

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while reading config parameters. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    # ---------------------------------------------------------
    # 2. Process Raw Ingestion Data
    # ---------------------------------------------------------
    try:
        schema_df = read_schema(schema_store_tbl_nm, output_catalog, output_tbl_db, output_tbl_nm, status_params)

        if file_format == "delimited":
            v_pyschema = to_pyschema(schema_df)
            function_params_dict = params_dict.copy()

            input_df = process_delimited_file(
                v_pyschema,
                function_params_dict,
                schema_df,
                status_params
            )

        elif file_format == "fixed width":
            file_location = f"/Volumes/{common_catalog}/platform_common/uap-filestore-common/{destination_path}/{file_name}"
            input_df = process_fixed_width_file(
                schema_df,
                file_location,
                v_dateformat,
                skip_first_n_rows,
                skip_last_n_rows,
                status_params
            )

        elif file_format == "excel":
            v_pyschema = to_pyschema(schema_df)
            v_file_path = f"/Volumes/{common_catalog}/platform_common/uap-filestore-common/{destination_path}/{file_name}"
            input_df = process_excel_file(
                v_file_path,
                v_pyschema,
                v_dateformat,
                v_sheet_name,
                v_hasheader,
                skip_first_n_rows,
                skip_last_n_rows,
                status_params
            )

        elif file_format == "sqlserver":
            v_pyschema = to_pyschema(schema_df)

            host = str(row[f"rawingestion_db_params_{env}_hostname"]).strip().lower()
            instance = str(row[f"rawingestion_db_params_{env}_instance"]).strip().lower()
            domain = str(row[f"rawingestion_db_params_{env}_domain"]).strip().lower()
            username_key = str(row[f"rawingestion_db_params_{env}_username_key"]).strip()
            password_key = str(row[f"rawingestion_db_params_{env}_password_key"]).strip()
            query = str(row["rawingestion_sql_query"]).strip().lower()

            user = dbutils.secrets.get(scope=akv_secret_scope, key=username_key)
            password = dbutils.secrets.get(scope=akv_secret_scope, key=password_key)

            if not (host and instance and domain and user and password):
                raise ValueError("Missing required parameters for SQL Server source type.")

            sql_table_name = file_name
            final_query = substitute_query_placeholders(query)

            input_df = read_data_from_sqlserver(
                host=host,
                instance=instance,
                query=final_query,
                user=user,
                password=password,
                domain=domain
            )

            if input_df.isEmpty():
                raise Exception(f"No data returned from SQL Server for table: {sql_table_name}.")

        # Data Transformations & Formatting
        col_map = {c.lower(): c for c in input_df.columns}
        select_exprs = []

        for field in v_pyschema.fields:
            col_name = col_map.get(field.name.lower())
            if not col_name:
                raise Exception(f"Schema mismatch: column '{field.name}' not found in input_df")

            if str(field.dataType) == "DateType":
                select_exprs.append(to_date(col(col_name)).alias(field.name))
            else:
                select_exprs.append(col(col_name).cast(field.dataType).alias(field.name))

        # Apply schema to input_df
        input_df = input_df.select(*select_exprs)

        if filter_expr != "":
            input_df = apply_filter_on_data(input_df, filter_expr, status_params)

        input_df, batch_key_dict = add_batch_key_cols_to_df(
            input_df,
            batch_key_cols_list,
            dbutils_params_dict,
            registry_df,
            status_params
        )

        if proc_dt_flag == "true":
            ingestion_timestamp = datetime.today().strftime("%Y-%m-%d")
            input_df = input_df.withColumn("ingestion_timestamp", lit(ingestion_timestamp))

        input_df = encrypt_input_cols(input_df, encrypt_cols, status_params)

        if drop_duplicates_flag == "true":
            duplicates_df = input_df.exceptAll(input_df.dropDuplicates())  # duplicate records
            input_df = input_df.dropDuplicates()  # unique records
            duplicates_df = duplicates_df.withColumn("TransactionType", lit("delete")) \
                                         .withColumn("Comments", lit("Duplicates in raw ingestion"))
        else:
            duplicates_df = spark.createDataFrame([], schema=StructType([]))

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while processing Raw Ingestion data. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    # ---------------------------------------------------------
    # 3. Process Admin Controls 
    # ---------------------------------------------------------
    controls_function_params_dict = params_dict.copy()

    if admin_control_ingestion_flag:
        try:
            admin_control_df = process_admin_control_data(
                controls_function_params_dict,
                status_params
            )

            if admin_control_at_footer_flag:
                if admin_control_filter_condition == "":
                    raise Exception("Admin Control at Footer, Filter condition should not be blank")
                else:
                    admin_control_filter_condition = f"NOT ({admin_control_filter_condition})"
                    input_df = filter_dataframe_by_index(
                        input_df,
                        admin_control_filter_condition,
                        status_params
                    )

            controls_function_params_dict["control_point_name"] = admin_control_point_name

            status_params["stage_name"] = f"{process_name} - Admin Extract Controls"
            status_params["start_timestamp"] = datetime.today()

            insert_control_point_to_table(
                admin_control_df,
                controls_function_params_dict,
                status_params
            )

        except Exception as e:
            status_params["status"] = "Failure"
            status_params["status_msg"] = f"Error while processing Admin Control Summary Extract. Error Msg: {str(e)}"
            status_params["disposition"] = "Fatal"
            log_ingestion_status(status_params)
            dbutils.notebook.exit(status_params["status"])

    # ---------------------------------------------------------
    # 4. Write Data and Insert Controls
    # ---------------------------------------------------------
    try:
        controls_function_params_dict["control_point_name"] = rawingestion_control_point_name

        status_params["stage_name"] = f"{process_name} - Controls"
        status_params["start_timestamp"] = datetime.today()

        insert_control_point_to_table(
            input_df,
            controls_function_params_dict,
            status_params
        )

        delta_tbl_nm = f"{output_catalog}.{output_tbl_db}.{output_tbl_nm}"

        write_to_delta_table(
            input_df,
            delta_tbl_nm,
            batch_key_dict,
            status_params
        )

        status_params["status"] = "Success"
        status_params["stage_name"] = f"{process_name} - Data"
        status_params["status_msg"] = f"{process_name} - Data for valuation date - {valuation_dt} Completed."
        status_params["record_count"] = input_df.count()

        log_ingestion_status(status_params)

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while writing data or controls. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

dbutils.notebook.exit(status_params.get("status", "Success"))
