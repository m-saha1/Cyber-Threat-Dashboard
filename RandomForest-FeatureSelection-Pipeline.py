import sys
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler, IndexToString
from pyspark.ml.classification import RandomForestClassifier
from pyspark.sql.functions import col, coalesce, to_timestamp
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

# Initialise spark session
spark = SparkSession.builder \
    .appName("CyberThreat-Scanning") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

# Ingests the entire database from the S3 Data Lake
S3_INPUT_PATH = "s3a://sahal-cyber-threat-intelligence/processed-zone/"
print(f"Ingesting database: {S3_INPUT_PATH}")
df = spark.read.parquet(S3_INPUT_PATH)

# Standardises the timestamps in the dataset
print("Standardising dataset timestamps...")
df = df.withColumn(
    "Timestamp",
    coalesce(
        to_timestamp(col("Timestamp"), "d/M/yyyy HH:mm:ss"),
        to_timestamp(col("Timestamp"), "d/M/yyyy HH:mm"),
        to_timestamp(col("Timestamp"), "yyyy-MM-dd HH:mm:ss"),
        col("Timestamp") # Fallback if it's already a native timestamp type
    )
)

# Configures the Production ML Pipeline
print("Configuring Threat Detection Engine...")

# Indexes the true labels
label_indexer = StringIndexer(inputCol="Label", outputCol="indexedLabel").setHandleInvalid("skip")
indexer_model = label_indexer.fit(df) # Fit early to capture string classes

# Assembles numeric network columns into a feature vectors
exclude_cols = ["Label", "Label_encoded", "protocol_type", "service", "flag", "indexedLabel"]
feature_cols = [c for c, t in df.dtypes if t in ["int", "double", "bigint", "float"] and c not in exclude_cols]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features").setHandleInvalid("skip")

# Initialises the Deep Random Forest
rf = RandomForestClassifier(labelCol="indexedLabel", featuresCol="features", numTrees=100, maxDepth=15, seed=42)

# Maps the model's numeric prediction back to human-readable text labels
label_converter = IndexToString(inputCol="prediction", outputCol="Predicted_Threat", labels=indexer_model.labels)

# Assembles and runs the pipeline across the entire database
pipeline = Pipeline(stages=[indexer_model, assembler, rf, label_converter])
print("Scanning full database and identifying malicious activity...")
production_model = pipeline.fit(df)
full_predictions = production_model.transform(df)


# Model evaluation layer

print("Calculating production-wide model performance metrics...")

# Initialises specific evaluators targeting data imbalance tracking
acc_eval = MulticlassClassificationEvaluator(labelCol="indexedLabel", predictionCol="prediction", metricName="accuracy")
f1_eval = MulticlassClassificationEvaluator(labelCol="indexedLabel", predictionCol="prediction", metricName="f1")
prec_eval = MulticlassClassificationEvaluator(labelCol="indexedLabel", predictionCol="prediction", metricName="weightedPrecision")
rec_eval = MulticlassClassificationEvaluator(labelCol="indexedLabel", predictionCol="prediction", metricName="weightedRecall")

# Runs parallelized evaluations across the cluster
metrics_accuracy = acc_eval.evaluate(full_predictions)
metrics_f1 = f1_eval.evaluate(full_predictions)
metrics_precision = prec_eval.evaluate(full_predictions)
metrics_recall = rec_eval.evaluate(full_predictions)

# Outputs metrics directly to EMR/Spark logs
print("\n" + "="*50)
print("     STAGE 4: FULL DATASET MODEL PERFORMANCE METRICS")
print("="*50)
print(f" Accuracy:  {metrics_accuracy:.4%}")
print(f" F1-Score:  {metrics_f1:.4%}")
print(f" Precision: {metrics_precision:.4%}")
print(f" Recall:    {metrics_recall:.4%}")
print("="*50 + "\n")

# Persists Metrics to S3
metrics_data = [(metrics_accuracy, metrics_f1, metrics_precision, metrics_recall)]
metrics_df = spark.createDataFrame(metrics_data, ["Accuracy", "F1_Score", "Precision", "Recall"])

S3_METRICS_OUTPUT_PATH = "s3a://sahal-cyber-threat-intelligence/results-zone/model-metrics/"
print(f"Saving evaluated metrics file to S3: {S3_METRICS_OUTPUT_PATH}")
metrics_df.write.mode("overwrite").json(S3_METRICS_OUTPUT_PATH)


# Cleans Data for Dashboard Optimization
print("Dropping heavy ML vectors and behavioral columns ...")
dashboard_columns = [
    "Timestamp",
    "Source_IP",
    "Source_Port",
    "Destination_IP",
    "Destination_Port",
    "Protocol",
    "Flow_Duration",
    "Label",
    "Predicted_Threat"
] # These are the columns that are going to be kept

dashboard_ready_df = full_predictions.select(*dashboard_columns)

# Outputs database to S3 output bucket
S3_OUTPUT_PATH = "s3a://sahal-cyber-threat-intelligence/results-zone/dashboard-data/"
print(f"Writing dashboard data to S3: {S3_OUTPUT_PATH}")

# Saves as parquet files
dashboard_ready_df.write.mode("overwrite").parquet(S3_OUTPUT_PATH)

print("Full database scanned, data saved successfully!")
spark.stop()