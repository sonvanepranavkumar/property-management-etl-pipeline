from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

def upsert_property_management_table(spark, source_df, target_table, key_column="Id"):
    if not spark.catalog.tableExists(target_table):
        # Create property management table
        (
            source_df.write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(target_table)
        )

        print(f"Property management table created: {target_table}")

    else:
        # Upsert property management table
        target = DeltaTable.forName(spark, target_table)

        (
            target.alias("target")
            .merge(
                source_df.alias("source"),
                f"target.{key_column} = source.{key_column}"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"Property management table upsert completed: {target_table}")

def ingest_raw_files_with_autoloader(spark, source_dir, target_table, checkpoint_path):
    # Ingest new files from the landing zone into a raw Bronze table with Auto Loader
    load_time = spark.sql("SELECT current_timestamp()").first()[0]

    query = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
        .load(source_dir)
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("load_timestamp", F.lit(load_time))
        .writeStream
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )

    query.awaitTermination()

    print(f"Auto Loader run completed: {source_dir} to {target_table}")

def read_latest_load(spark, raw_table):
    raw_df = spark.table(raw_table)
    
    # Find the time of the most recent load
    latest_load = raw_df.agg(F.max("load_timestamp").alias("latest_load_timestamp"))

    # Keep only rows from the most recent load then remove the load metadata
    latest_df = (
        raw_df
        .join(latest_load, raw_df["load_timestamp"] == latest_load["latest_load_timestamp"])
        .drop("load_timestamp", "source_file", "latest_load_timestamp", "_rescued_data")
    )

    print(f"Latest load read from {raw_table}: {latest_df.count()} rows")

    return latest_df

def overwrite_table(spark, source_df, target_table):
    # Replace the rejected table with the current run's rejected records
    (
        source_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Property management table overwritten: {target_table}")

def summarise_property_management_etl(source_df, clean_df, rejected_df, source_table):
    total_count = source_df.count()
    clean_count = clean_df.count()
    rejected_count = rejected_df.count()

    # Calculate the clean record success rate
    success_rate = (
        clean_count / total_count * 100
        if total_count > 0
        else 0
    )

    print("=" * 45)
    print("ETL SUMMARY")
    print("=" * 45)
    print(f"Source: {source_table}")
    print(f"Total records: {total_count}")
    print(f"Clean records: {clean_count}")
    print(f"Rejected records: {rejected_count}")
    print(f"Success rate: {success_rate:.2f}%")
    print("=" * 45)

    return {
        "total": total_count,
        "clean": clean_count,
        "rejected": rejected_count,
        "success_rate": success_rate
    }