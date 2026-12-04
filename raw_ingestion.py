# Databricks notebook source
# DBTITLE 1,Import Modules
from pyspark.sql import DataFrame
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col, lit, expr, when, current_timestamp, regexp_extract,
    concat, array, struct, explode, coalesce, lower, trim,
    from_unixtime, unix_timestamp, concat_ws
)
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType,
    DateType, TimestampType, BooleanType, LongType,
    FloatType, ShortType, DecimalType
)
from functools import reduce
import os
import re
import pandas as pd
import numpy as np
from decimal import Decimal

# COMMAND ----------

# DBTITLE 1,Run Utilities Notebook to Import Utility Functions
# MAGIC %run ../common/utilities

# COMMAND ----------

# DBTITLE 1,Import Control Utilities
# MAGIC %run ../controls/control_utilities

# COMMAND ----------


def read_schema(schema_store_tbl_nm: str,
                catalog_nm: str,
                db_nm: str,
                trg_tbl_nm,
                status_params: dict) -> DataFrame:
    try:
        catalog_nm = catalog_nm.replace("_" + current_env, "")
        valuation_date = status_params["valuation_date"].strftime("%Y-%m-%d")

        schema_df = spark.sql(
            f"""SELECT * FROM {schema_store_tbl_nm}
                WHERE catalog_name = '{catalog_nm}'
                AND schema_name = '{db_nm}'
                AND target_table_name = '{trg_tbl_nm}'
                AND valuation_date = '{valuation_date}'"""
        )

        schema_df = schema_df.withColumn(
            "catalog_name",
            concat(col("catalog_name"), lit("_" + current_env))
        )

        if schema_df.count() == 0:
            raise Exception(
                f"No entries found in schema store table {schema_store_tbl_nm} "
                f"for parameters catalog_name = '{catalog_nm}' "
                f"and schema_name = '{db_nm}' "
                f"and target_table_name = '{trg_tbl_nm}'"
            )

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to retrieve schema details. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return schema_df


# COMMAND ----------

def add_batch_key_cols_to_df(
    input_df: DataFrame,
    batch_key_cols_lst: list,
    dbutils_params_dict: dict,
    registry_df: DataFrame,
    status_params: dict
):
    batch_key_dict = dict()
    try:
        for column in batch_key_cols_lst:

            if not has_column(input_df, column):

                if column in dbutils_params_dict.keys():
                    value = dbutils_params_dict[column]

                elif has_column(registry_df, column):
                    value = registry_df.first()[column]

                else:
                    raise Exception("Invalid batch key column name in the JSON Config.")

                if column == "valuation_date":
                    input_df = input_df.withColumn(
                        column,
                        expr(f"cast('{value}' as date)")
                    )
                else:
                    input_df = input_df.withColumn(column, lit(value))

            else:
                if input_df.schema[column].dataType == DateType():
                    value = input_df.first()[column].strftime("%Y-%m-%d")
                else:
                    value = input_df.first()[column]

            batch_key_dict[column] = value

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Add Batch Key Columns to Input DataFrame Failed. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return input_df, batch_key_dict


# COMMAND ----------

def encrypt_input_cols(input_df: DataFrame,
                       encrypt_cols: str,
                       status_params: dict) -> DataFrame:
    try:
        if encrypt_cols:
            encrypt_cols_list = encrypt_cols.split(",")
            for col_nm in encrypt_cols_list:
                input_df = encrypt_col(input_df, col_nm.strip())
    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while encrypting columns. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return input_df


# COMMAND ----------

def get_control_and_non_control_records(input_df: DataFrame,
                                        control_record_ingestion_flag: str,
                                        control_record_column_name: str,
                                        control_record_column_value: str):
    try:
        if control_record_ingestion_flag == "true":

            data_df = input_df.where(f"""
                cast({control_record_column_name} as string) != '{control_record_column_value}'
            """)

            control_df = input_df.where(f"""
                cast({control_record_column_name} as string) = '{control_record_column_value}'
            """)

        else:
            data_df = input_df
            control_df = None

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while separating control and non control records. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return data_df, control_df


# COMMAND ----------

def process_control_records(control_df,
                            control_record_column_name,
                            source_name,
                            feed_cd,
                            canonical_domain,
                            insert_control_point) -> DataFrame:

    from pyspark.sql import functions as F
    from pyspark.sql.functions import col, when

    control_record_count = control_df.count()

    if control_record_count == 0:
        final_control_df = None
    else:
        null_cols = control_df.select(
            [F.count(when(col(col_nm).isNull(), col_nm)).alias(col_nm)
             for col_nm in control_df.columns]
        ).collect()

        cols_to_drop = [
            key for key, value in null_cols[0].asDict().items()
            if value == control_record_count
        ]

        final_control_df = control_df.drop(*cols_to_drop)

        final_control_df = (
            final_control_df
                .withColumnRenamed(final_control_df.columns[3], "record_count")
                .withColumnRenamed(final_control_df.columns[4], "financial_field_1")
                .drop(control_record_column_name,
                      "intake_source_extract_date",
                      "intake_source_code")
                .withColumn("source", F.lit(source_name))
                .withColumn("intake_source_code", F.lit(feed_cd))
                .withColumn("canonical_domain", F.lit(canonical_domain))
                .withColumn("control_point", F.lit(insert_control_point))
                .withColumn("record_count",
                            col("record_count").cast("bigint"))
                .withColumn("financial_field_1",
                            col("financial_field_1").cast("decimal(18,2)"))
        )

    return final_control_df


# COMMAND ----------

# DBTITLE 1,Map Spark DataTypes to Pandas DataTypes
def map_spark_to_pandas_dtype(spark_type):

    if isinstance(spark_type, IntegerType):
        return np.int32
    elif isinstance(spark_type, LongType):
        return np.int64
    elif isinstance(spark_type, ShortType):
        return np.int16
    elif isinstance(spark_type, FloatType):
        return np.float32
    elif isinstance(spark_type, DoubleType):
        return np.float64
    elif isinstance(spark_type, BooleanType):
        return bool
    elif isinstance(spark_type, StringType):
        return object
    elif isinstance(spark_type, DateType) or isinstance(spark_type, TimestampType):
        return 'datetime'
    else:
        return object


# COMMAND ----------

# DBTITLE 1,Process File Using Pandas (Fail Safe)
def process_file_using_pandas(
    file_loc: str,
    delimiter: str,
    v_hasheader: str,
    skip_first_n_rows: int,
    skip_last_n_rows: int,
    input_schema
):
    file_loc = "/dbfs" + file_loc

    column_names = [field.name for field in input_schema.fields]

    if v_hasheader == "true":
        header = 0
    else:
        header = None

    df = pd.read_csv(
        file_loc,
        header=header,
        names=column_names,
        sep=delimiter,
        skipinitialspace=True
    )

    df.drop(df.head(skip_first_n_rows).index, inplace=True)
    df.drop(df.tail(skip_last_n_rows).index, inplace=True)

    pandas_dtypes = {
        field.name: map_spark_to_pandas_dtype(field.dataType)
        for field in input_schema.fields
    }

    for column, dtype in pandas_dtypes.items():
        if dtype == "datetime":
            df[column] = pd.to_datetime(df[column])
        else:
            df[column] = df[column].astype(dtype)

    input_df = spark.createDataFrame(df, schema=input_schema)

    return input_df


# COMMAND ----------

def filter_rows_all_cols_null_except_one_col(
    df: DataFrame,
    non_null_column: str
) -> DataFrame:

    columns = [c for c in df.columns if c != non_null_column]

    filter_condition = reduce(
        lambda a, b: a & b,
        [col(c).isNull() for c in columns]
    )

    return df.filter(~filter_condition)


# COMMAND ----------

def handle_dates_schema(
    df: DataFrame,
    schema_df: DataFrame,
    delimiter: str,
    status_params: dict
):
    try:
        malformed_df = spark.createDataFrame([], "malformed_record string")

        dates_schema_df = (
            schema_df
                .withColumn("data_format_lower", lower(col("data_format")))
                .where(col("data_format_lower").startswith("date"))
        )

        select_cols_list = [field.name for field in df.schema.fields]

        for row in dates_schema_df.collect():

            regex_compile = re.compile(
                r'\(\s*["\']?([^"\')]+)["\']?\s*\)',
                re.IGNORECASE
            )

            match = regex_compile.search(row["data_format"])
            date_format = match.group(1) if match else None

            if date_format:
                df = df.withColumn(
                    row["column_name"],
                    from_unixtime(
                        unix_timestamp(
                            trim(col(row["column_name"])),
                            date_format
                        )
                    ).cast("date")
                )

            df = df.select(*select_cols_list)

            malformed_df = malformed_df.unionByName(
                df.where(f"{row['column_name']} IS NULL")
                  .withColumn(
                      "_malformed_record",
                      concat_ws(
                          delimiter,
                          *[
                              coalesce(col(c).cast("string"), lit("MALFORMED"))
                              for c in df.columns
                              if c != "_malformed_record"
                          ]
                      )
                  )
                  .select("_malformed_record")
            )

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Error while handling dates schema. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return df, malformed_df


# COMMAND ----------

def process_delimited_file(
    input_schema: StructType,
    function_params_dict: dict,
    schema_df: DataFrame,
    status_params: dict
) -> DataFrame:

    try:
        csv_read_options_dict = dict()

        csv_read_options_dict["dateFormat"] = function_params_dict["v_dateformat"]
        csv_read_options_dict["sep"] = function_params_dict["delimiter"]
        csv_read_options_dict["header"] = function_params_dict["v_hasheader"]
        csv_read_options_dict["skipRows"] = function_params_dict["skip_first_n_rows"]
        csv_read_options_dict["ignoreLeadingWhiteSpace"] = True
        csv_read_options_dict["ignoreTrailingWhiteSpace"] = True
        csv_read_options_dict["escape"] = "\""

        if function_params_dict["read_mode"] in ["PERMISSIVE", ""]:
            input_schema = input_schema.add(
                StructField("_malformed_record", StringType(), True)
            )

            if populate_file_name_column == "true":
                input_schema = input_schema.add(
                    StructField("file_name", StringType(), True)
                )

            csv_read_options_dict["mode"] = "PERMISSIVE"
            csv_read_options_dict["columnNameOfCorruptRecord"] = "_malformed_record"

        else:
            csv_read_options_dict["mode"] = function_params_dict["read_mode"]

        input_df = (
            spark.read.format("csv")
                .options(**csv_read_options_dict)
                .schema(input_schema)
                .load(function_params_dict["file_location"])
        )

        input_df, malformed_dates_df = handle_dates_schema(
            input_df,
            schema_df,
            function_params_dict["delimiter"],
            status_params
        )

        malformed_dates_count = malformed_dates_df.count()

        if populate_file_name_column == "true":
            input_df = input_df.withColumn(
                "file_name",
                regexp_extract("_metadata.file_path", r"([^/]+)$", 1)
            )

        if function_params_dict["read_mode"] in ["PERMISSIVE", ""]:
            input_df = filter_rows_all_cols_null_except_one_col(
                input_df,
                "_malformed_record"
            )

            malformed_df = input_df.where("_malformed_record IS NOT NULL")
            malformed_records_count = malformed_df.count()

            if (malformed_records_count + malformed_dates_count) <= function_params_dict["malformed_records_threshold"]:

                input_df = input_df.drop("_malformed_record")

                malformed_df = (
                    malformed_df
                        .select("_malformed_record")
                        .withColumn("registry_id", lit(status_params["reg_id"]))
                        .withColumn("pipeline_id", lit(status_params["pipeline_id"]))
                        .withColumn("application_name", lit(status_params["application_name"]))
                        .withColumn("valuation_date", lit(function_params_dict["valuation_date"]))
                        .withColumn("process_timestamp", current_timestamp())
                )

                malformed_dates_df = (
                    malformed_dates_df
                        .select("_malformed_record")
                        .withColumn("registry_id", lit(status_params["reg_id"]))
                        .withColumn("pipeline_id", lit(status_params["pipeline_id"]))
                        .withColumn("application_name", lit(status_params["application_name"]))
                        .withColumn("valuation_date", lit(function_params_dict["valuation_date"]))
                        .withColumn("process_timestamp", current_timestamp())
                )

                final_malformed_df = malformed_df.unionAll(malformed_dates_df)

                final_malformed_df.write.format("delta") \
                    .mode("append") \
                    .option("path", f"{data_root_storage}/{common_catalog}/{common_db}/malformed_records") \
                    .save()

            else:
                malformed_df = (
                    malformed_df
                        .select("_malformed_record")
                        .withColumn("registry_id", lit(status_params["reg_id"]))
                        .withColumn("pipeline_id", lit(status_params["pipeline_id"]))
                        .withColumn("application_name", lit(status_params["application_name"]))
                        .withColumn("valuation_date", lit(function_params_dict["valuation_date"]))
                        .withColumn("process_timestamp", current_timestamp())
                )

                malformed_dates_df = (
                    malformed_dates_df
                        .select("_malformed_record")
                        .withColumn("registry_id", lit(status_params["reg_id"]))
                        .withColumn("pipeline_id", lit(status_params["pipeline_id"]))
                        .withColumn("application_name", lit(status_params["application_name"]))
                        .withColumn("valuation_date", lit(function_params_dict["valuation_date"]))
                        .withColumn("process_timestamp", current_timestamp())
                )

                final_malformed_df = malformed_df.unionAll(malformed_dates_df)

                final_malformed_df.write.format("delta") \
                    .mode("append") \
                    .option("path", f"{data_root_storage}/{common_catalog}/{common_db}/malformed_records") \
                    .save()

                raise Exception(
                    f"Malformed records are more than threshold. "
                    f"Please check the data file {function_params_dict['file_location']}"
                )

            # Collect and recreate to resolve column pruning issue with _malformed_record
            input_data = input_df.collect()
            final_schema = input_df.schema
            input_df = spark.createDataFrame(input_data, final_schema)

        elif function_params_dict["read_mode"] in ["FAILFAST"]:
            if malformed_dates_count > 0:
                raise Exception(
                    f"Malformed date records are found for read_mode: FAILFAST. "
                    f"Please check the data file {function_params_dict['file_location']}"
                )

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to read file. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return input_df


# COMMAND ----------

# DBTITLE 1,Process Fixed Width File
def process_fixed_width_file(
    schema_df: DataFrame,
    directory_path: str,
    v_dateformat: str,
    skip_first_n_rows: int,
    skip_last_n_rows: int,
    status_params: dict
):
    try:
        fw_schema = (
            "fixed_width_text_processing_value string, file_name string"
            if populate_file_name_column == "true"
            else "fixed_width_text_processing_value string"
        )

        input_df = spark.createDataFrame([], schema=fw_schema)

        # Check if the path is a file or a directory
        if os.path.isfile(directory_path):
            all_files = [directory_path]
        else:
            all_files = [
                os.path.join(directory_path, f)
                for f in os.listdir(directory_path)
                if os.path.isfile(os.path.join(directory_path, f))
            ]

        if skip_first_n_rows != 0 or skip_last_n_rows != 0:
            if all_files:
                for file_location in all_files:

                    file_name = file_location.split("/")[-1]

                    df = pd.read_csv(
                        file_location,
                        header=None,
                        dtype=str,
                        delimiter="\r\n",
                        encoding="unicode_escape"
                    )

                    df.drop(df.head(skip_first_n_rows).index, inplace=True)
                    df.drop(df.tail(skip_last_n_rows).index, inplace=True)

                    fwf_df = spark.createDataFrame(
                        df,
                        schema="fixed_width_text_processing_value string"
                    )

                    if populate_file_name_column == "true":
                        fwf_df = fwf_df.withColumn("file_name", lit(file_name))

                    input_df = input_df.union(fwf_df)

        else:
            input_df = spark.read.format("text").load(directory_path)
            input_df = input_df.withColumnRenamed("value", "fixed_width_text_processing_value")

            if populate_file_name_column == "true":
                input_df = input_df.withColumn(
                    "file_name",
                    regexp_extract("_metadata.file_path", r"([^/]+)$", 1)
                )

        schema_rows = schema_df.select(
            "column_name",
            "data_type",
            "data_format",
            "column_position_length"
        ).collect()

        for row_obj in schema_rows:

            column = "" if row_obj["column_name"] is None else str(row_obj["column_name"]).strip()
            if column == "":
                raise Exception("Invalid Column Name. column_name missing in schema store table.")

            data_type = "" if row_obj["data_type"] is None else str(row_obj["data_type"]).strip()
            if data_type == "":
                raise Exception("Invalid Data Type. data_type missing in schema store table.")

            data_format = "" if row_obj["data_format"] is None else str(row_obj["data_format"]).strip()

            pos_len_list = str(row_obj["column_position_length"]).strip().strip("()").split(",")
            start_position, length = map(lambda x: int(x.strip()), pos_len_list)

            extract_column_value_sql_expr = f"""
                trim(substring(fixed_width_text_processing_value, {start_position + 1}, {length}))
            """

            input_df = input_df.withColumn(column, expr(extract_column_value_sql_expr))

            if data_type.lower() == "decimal":
                precision, scale = map(
                    lambda x: int(x.strip()),
                    data_format.strip("()").split(",")
                )

                # COBOL decimal conversion via UDF
                input_df = input_df.withColumn(
                    column,
                    expr(f"process_amount_udf({column}, {precision}, {scale})")
                )

            elif data_type.lower() == "decimal-nc":
                # Non-COBOL decimal conversion
                data_type = "decimal"
                precision, scale = map(
                    lambda x: int(x.strip()),
                    data_format.strip("()").split(",")
                )

                input_df = input_df.withColumn(
                    column,
                    expr(
                        f"coalesce(cast(regexp_replace({column}, ',', '') as decimal({precision},{scale})), null)"
                    )
                )

            elif data_type.lower() == "date":
                input_df = input_df.withColumn(
                    column,
                    expr(f"to_date({column}, '{v_dateformat}')")
                )

            else:
                input_df = input_df.withColumn(
                    column,
                    expr(f"cast({column} as {data_type + data_format})")
                )

        input_df = input_df.drop("fixed_width_text_processing_value")

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to read file. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return input_df


# COMMAND ----------

def apply_filter_on_data(input_df: DataFrame, filter_expr: str, status_params: dict) -> DataFrame:
    try:
        input_df = input_df.filter(expr(filter_expr))

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to apply filter on data. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return input_df


# COMMAND ----------

def process_excel_file(directory_path: str,
                       input_schema: StructType,
                       dateformat: str,
                       sheet_name: str,
                       hasheader: str,
                       skip_first_n_rows: int,
                       skip_last_n_rows: int):
    try:
        # Check if the path is a file or directory
        if os.path.isfile(directory_path):
            all_files = [directory_path]
        else:
            all_files = [
                os.path.join(directory_path, f)
                for f in os.listdir(directory_path)
                if os.path.isfile(os.path.join(directory_path, f))
            ]

        if all_files:

            if populate_file_name_column == "true" and \
               "file_name" not in [field.name for field in input_schema.fields]:
                input_schema = input_schema.add(
                    StructField("file_name", StringType(), True)
                )

            spark_df = spark.createDataFrame([], schema=input_schema)

            for file_location in all_files:

                file_name = file_location.split("/")[-1]

                v_sheet_name = sheet_name if sheet_name != "" else 0

                if hasheader == "true":
                    pd_df = pd.read_excel(
                        file_location,
                        sheet_name=v_sheet_name,
                        header=0
                    )
                else:
                    v_column_names = [field.name for field in input_schema.fields]
                    pd_df = pd.read_excel(
                        file_location,
                        sheet_name=v_sheet_name,
                        header=None,
                        names=v_column_names
                    )

                if skip_first_n_rows > 0:
                    pd_df = pd_df.iloc[skip_first_n_rows:]

                if skip_last_n_rows > 0:
                    pd_df = pd_df.iloc[:-skip_last_n_rows]

                for field in input_schema.fields:

                    field_type = str(field.dataType).lower()

                    if isinstance(field.dataType, DecimalType):
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: Decimal(str(x)) if pd.notnull(x) else None
                        )

                    elif field_type in ("datetype", "timestamptype"):
                        pd_df[field.name] = pd.to_datetime(
                            pd_df[field.name],
                            format=dateformat,
                            errors="coerce"
                        )

                    elif field_type == "integertype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: int(x) if pd.notnull(x) and str(x).isdigit() else None
                        )

                    elif field_type == "shorttype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: int(x) if pd.notnull(x) and str(x).isdigit() else None
                        )

                    elif field_type == "doubletype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: float(x) if pd.notnull(x) else None
                        )

                    elif field_type == "floattype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: float(x) if pd.notnull(x) else None
                        )

                    elif field_type == "longtype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: int(x) if pd.notnull(x) and str(x).isdigit() else None
                        )

                    elif field_type == "binarytype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: bytes(x, "utf-8") if pd.notnull(x) else None
                        )

                    elif field_type == "booleantype":
                        pd_df[field.name] = pd_df[field.name].apply(
                            lambda x: bool(x) if pd.notnull(x) else None
                        )

                if populate_file_name_column == "true":
                    pd_df["file_name"] = file_name

                file_spark_df = spark.createDataFrame(pd_df, schema=input_schema)
                spark_df = spark_df.union(file_spark_df)

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to read excel files. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return spark_df


# COMMAND ----------

def structurize_admin_extract_schema(df: DataFrame, status_params: dict) -> DataFrame:
    try:
        field_indices = sorted(
            set(int(col_name.split("_")[4]) for col_name in df.columns)
        )

        field_name_col = array(
            *[col(f"admin_extract_schema_field_{i}_name") for i in field_indices]
        )

        field_index_col = array(
            *[col(f"admin_extract_schema_field_{i}_index") for i in field_indices]
        )

        structured_df = (
            df.select(
                explode(
                    array(
                        *[
                            struct(
                                field_name_col[i].alias("field_name"),
                                field_index_col[i].alias("field_index")
                            )
                            for i in range(len(field_indices))
                        ]
                    )
                ).alias("schema_fields")
            )
            .select(
                col("schema_fields.field_name"),
                col("schema_fields.field_index").cast("int").alias("field_index")
            )
        )

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to Structurize Admin Extract Schema. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return structured_df


# COMMAND ----------

def filter_dataframe_by_index(df: DataFrame, filter_condition: str, status_params: dict):
    try:
        for i in range(len(df.columns)):
            placeholder = f"column[{i}]"
            if placeholder in filter_condition:
                filter_condition = filter_condition.replace(
                    placeholder,
                    f"{df.columns[i]}"
                )

        filtered_df = df.filter(expr(filter_condition))

    except Exception as e:
        status_params["status"] = "Failure"
        status_params["status_msg"] = f"Failed to filter dataframe by index. Error Msg: {str(e)}"
        status_params["disposition"] = "Fatal"
        log_ingestion_status(status_params)
        dbutils.notebook.exit(status_params["status"])

    return filtered_df


# COMMAND ----------

def process_admin_control_data(admin_controls_ingestion_dict: dict,
                               status_params: dict) -> DataFrame:

    if admin_controls_ingestion_dict["control_config_file_path"] != "":

        controls_config_df = read_config(
            f"/Volumes/{common_catalog}/platform_common/uap-filestore-common/"
            f"{admin_controls_ingestion_dict['control_config_file_path']}"
        )

        columns_list = [
            col_name for col_name in controls_config_df.columns
            if col_name.startswith("admin_extract_schema_")
        ]

        controls_config_df = controls_config_df.select(columns_list).distinct()

        structured_admin_extract_schema_df = structurize_admin_extract_schema(
            controls_config_df,
            status_params
        )

        if admin_controls_ingestion_dict["admin_control_at_footer_flag"]:

            if len(dbutils.fs.ls(admin_controls_ingestion_dict["file_location"])) > 1:
                raise Exception(
                    "For Admin Control Summary at Footer scenario, "
                    "number of Data Files should be 1, but received Data Files"
                )

            admin_controls_ingestion_dict["file_location_w_footer"] = (
                f"/Volumes/{common_catalog}/platform_common/uap-filestore-common/"
                f"{admin_controls_ingestion_dict['file_location']}"
            )

            skip_rows_count = pd.read_csv(
                admin_controls_ingestion_dict["file_location_w_footer"],
                header=None,
                dtype=str
            ).shape[0]

            controls_pandas_df = pd.read_csv(
                admin_controls_ingestion_dict["file_location_w_footer"],
                header=None,
                dtype=str,
                skiprows=skip_rows_count - 1
            )

            field_indices = [
                row["field_index"]
                for row in structured_admin_extract_schema_df
                    .select("field_index")
                    .collect()
            ]

            controls_pandas_df = controls_pandas_df.iloc[:, field_indices]

            field_names = [
                row["field_name"]
                for row in structured_admin_extract_schema_df
                    .select("field_name")
                    .collect()
            ]

            controls_pandas_df = controls_pandas_df.rename(
                columns=dict(zip(field_indices, field_names))
            )

            admin_extract_control_df = spark.createDataFrame(controls_pandas_df)

            return admin_extract_control_df

        elif admin_controls_ingestion_dict["admin_control_separate_file_flag"]:

            admin_controls_ingestion_dict["file_location_sep_file"] = (
                f"{admin_controls_ingestion_dict['file_location']}/control/"
                if str(admin_controls_ingestion_dict["file_location"]).endswith("/")
                else f"{admin_controls_ingestion_dict['file_location']}/control/"
            )

            admin_extract_control_df = (
                spark.read.format("csv")
                .option("header", False)
                .option("inferSchema", False)
                .option("ignoreLeadingWhiteSpace", True)
                .option("ignoreTrailingWhiteSpace", True)
                .option("delimiter",
                        admin_controls_ingestion_dict["admin_control_delimiter"])
                .option("skipRows",
                        admin_controls_ingestion_dict["admin_control_skip_rows"])
                .load(admin_controls_ingestion_dict["file_location_sep_file"])
            )

            if admin_controls_ingestion_dict["admin_control_filter_condition"] != "":
                admin_extract_control_df = filter_dataframe_by_index(
                    admin_extract_control_df,
                    admin_controls_ingestion_dict["admin_control_filter_condition"],
                    status_params
                )

            admin_extract_control_df = admin_extract_control_df.select(
                *[
                    col(f"_c{index}").alias(name)
                    for index, name in zip(
                        [row.field_index
                         for row in structured_admin_extract_schema_df
                            .select("field_index").collect()],
                        [row.field_name
                         for row in structured_admin_extract_schema_df
                            .select("field_name").collect()]
                    )
                ]
            )

            return admin_extract_control_df

        else:
            raise Exception(
                "For admin_control_ingestion is True, either "
                "admin_control_at_footer_flag or "
                "admin_control_separate_file_flag should be True"
            )
    else:
        raise Exception(
            "For admin_control_ingestion is True, "
            "control_config_file_path should be provided in "
            "Raw Ingestion Config JSON"
        )


# COMMAND ----------

def substitute_query_placeholders(query, variable_scope=None):
    """
    Finds all placeholders in the query string and replaces them
    with variable values from the given scope.
    Raises an exception if any variable is missing.
    """

    if variable_scope is None:
        variable_scope = globals()

    placeholders = re.findall(r"\{(\w+)\}", query)

    params = {}
    missing = []

    for ph in placeholders:
        try:
            params[ph] = variable_scope[ph]
        except KeyError:
            try:
                params[ph] = eval(ph)
            except NameError:
                missing.append(ph)

    if missing:
        raise Exception(f"Missing variables for placeholders: {', '.join(missing)}")

    for ph, val in params.items():
        query = query.replace(f"{{{ph}}}", str(val))

    return query
