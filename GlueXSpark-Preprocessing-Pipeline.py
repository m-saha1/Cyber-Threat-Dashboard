import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, isnan, trim

# AWS Glue Specific Cloud Imports
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job


# Initailises glue context and job context

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# S3 Paths
input_path = "s3://sahal-cyber-threat-intelligence/raw-zone"
output_path = "s3://sahal-cyber-threat-intelligence/processed-zone/"


# Pipeline

try:
    print(f"Ingesting target data stream from: {input_path}")

    # UTF-8 encoding safely handles the hidden binary marks found in the dataset

    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .option("encoding", "UTF-8") \
        .option("ignoreMissingFiles", "true") \
        .option("pathGlobFilter", "*.csv") \  # ← only match actual CSV files
    .csv(input_path

    print(f"Dataset successfully ingested. Total row count: {df.count()}")


    # Sanitises column headers for parquet compatability

    print("Sanitising column header names for Parquet compatibility...")

    illegal_chars = [" ", ",", ";", "{", "}", "(", ")", "\n", "\t", "=", "-", "/"]

    for col_name in df.columns:
        cleaned_name = col_name.strip()
    for char in illegal_chars:
        cleaned_name = cleaned_name.replace(char, "_")
    if cleaned_name != col_name:
        df = df.withColumnRenamed(col_name, cleaned_name)


    # Drops null values

    print("Removing null and missing values")

    df_cleaned = df.na.drop(subset=["Label"])
    df_cleaned = df_cleaned.withColumn("Label", trim(col("Label")))

    numeric_cols = [
        f.name for f in df_cleaned.schema.fields
        if f.dataType.simpleString() in ['double', 'float', 'int', 'bigint', 'long']
    ]

    for c in numeric_cols:
        df_cleaned = df_cleaned.withColumn(
            c,
            when(
                isnan(col(c)) | (col(c) == float('inf')) | (col(c) == float('-inf')),
                0
            ).otherwise(col(c))
        )


    # Writes the parquet files to the output S3 bucket
    print("Saving optimized columnar data chunks to S3 Parquet...")

    df_cleaned.write \
        .mode("overwrite") \
        .parquet(output_path)

    print(f"Finished successfully! Saved to: {output_path}")

except Exception as pipeline_error:
    print("\nPIPELINE CRASHED")
import traceback

traceback.print_exc()
# Re-raises so AWS Glue monitoring registers this job run as a failure
raise pipeline_error

job.commit()
