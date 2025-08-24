# Databricks notebook source
#databricks source for notebook 
dbutils.widgets.text("config_path", "" ,"config_path")
dbutils.widgets.text("catalogue", "" ,"catalogue")
dbutils.widgets.text("schema", "" ,"schema")

from pyspark.sql.functions import col, from_json, expr
import json
import boto3

class IoTDataProcessor:
    def __init__(self, config_path):
        self.config_path = config_path
        try:
            self.config = self.load_config()  # Load configuration from JSON file
            print("Config loaded successfully.")
        except Exception as e:
            print(f"Error loading config: {e}")
            raise
        # Extract configuration parameters
        self.s3_input_path = self.config.get("s3_input_path")
        self.kinesis_stream_name = self.config.get("kinesis_stream_name")
        self.region = self.config.get("region")
        self.checkpoint_location = self.config.get("checkpoint_location")
        self.stream_table_name = self.config.get("stream_table_name")
        self.batch_table_name = self.config.get("batch_table_name")

    def load_config(self):
        # Read config file as text and parse JSON
        lines = spark.read.text(self.config_path).collect()
        config_str = "\n".join([row[0] for row in lines])  
        return json.loads(config_str) 

    def read_from_s3(self):
        try:
            # Read batch data from S3 in CSV format with header
            df = spark.read.format("csv").option("header", "true").option("overwriteSchema", "true").load(self.s3_input_path)
            print(f"Read data from S3 path: {self.s3_input_path}")
            return df
        except Exception as e:
            print(f"Error reading from S3: {e}")
            raise

    def write_to_delta(self, df, batch_table_name, mode="overwrite"):
        try:
            # Write batch DataFrame to Delta table in specified catalog and schema
            df.write.format("delta").mode(mode).saveAsTable(f"`{catalogue}`.`{schema}`.`{batch_table_name}`")
            print(f"Data written to Delta table: {batch_table_name} with mode {mode}")
        except Exception as e:
            print(f"Error writing to Delta table {batch_table_name}: {e}")
            raise
    
    def read_from_kinesis(self):
        try:
            # Read streaming data from Kinesis stream starting from latest record
            df = spark.readStream \
                .format("kinesis") \
                .option("streamName", self.kinesis_stream_name) \
                .option("region", self.region) \
                .option("startingposition", "LATEST") \
                .load()
            
            print(f"Started reading stream from Kinesis: {self.kinesis_stream_name}")
            return df
        except Exception as e:
            print(f"Error reading from Kinesis stream: {e}")
            raise

    def write_stream_to_delta(self, df, stream_table_name):
        try:
            # Write streaming DataFrame to Delta table with checkpointing
            df.writeStream \
                .format("delta") \
                .option("checkpointLocation", self.checkpoint_location) \
                .outputMode("append") \
                .toTable(f"`{catalogue}`.`{schema}`.`{stream_table_name}`")
            print(f"Streaming data writing started to Delta table: {stream_table_name}")
        except Exception as e:
            print(f"Error writing streaming data to Delta table {stream_table_name}: {e}")
            raise

    def kinesis_has_data(self):
        # Check if Kinesis stream has any data available in any shard
        client = boto3.client('kinesis', region_name=self.region)
        response = client.describe_stream(StreamName=self.kinesis_stream_name)
        shards = response['StreamDescription']['Shards']
        for shard in shards:
            shard_iterator = client.get_shard_iterator(
                StreamName=self.kinesis_stream_name,
                ShardId=shard['ShardId'],
                ShardIteratorType='LATEST'
            )['ShardIterator']
            records = client.get_records(ShardIterator=shard_iterator, Limit=1)
            if records['Records']:
                return True
        return False

if __name__ == "__main__":
    # Retrieve widget values for config path, catalog, and schema
    config_path = dbutils.widgets.get("config_path")
    catalogue = dbutils.widgets.get("catalogue")
    schema = dbutils.widgets.get("schema")
    try:
        # Initialize processor with configuration
        processor = IoTDataProcessor(config_path)

        # Process batch data from S3 and write to Delta table
        df_s3 = processor.read_from_s3()
        processor.write_to_delta(df_s3, processor.batch_table_name)

        # Check if Kinesis stream has data and process streaming data if available
        if processor.kinesis_has_data():
            df_kinesis_stream = processor.read_from_kinesis()
            processor.write_stream_to_delta(df_kinesis_stream, processor.stream_table_name)
        else:
            print("No data available in Kinesis stream. Ending job.")
    except Exception as e:
        print(f"Processing failed: {e}")