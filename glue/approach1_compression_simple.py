import sys
import gzip
import base64 as b64
import json
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from awsglue.dynamicframe import DynamicFrame

args = getResolvedOptions(sys.argv, [
    'JOB_NAME',
    'source_database',
    'source_table',
    'output_s3_path',
    'field_to_compress'  # New parameter for field name
])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Configuration
SOURCE_DATABASE = args['source_database']
SOURCE_TABLE = args['source_table']
OUTPUT_S3_PATH = args['output_s3_path']
FIELD_TO_COMPRESS = args['field_to_compress']  # Field to compress

print(f"Processing table: {SOURCE_DATABASE}.{SOURCE_TABLE}")
print(f"Field to compress: {FIELD_TO_COMPRESS}")
print(f"Output S3 path: {OUTPUT_S3_PATH}")

def compress_field_simple(field_value):
    """Compress field value with detailed logging - compresses ALL values"""
    if field_value is None:
        return None
    
    try:
        # Ensure field value is a string
        if not isinstance(field_value, str):
            field_value = str(field_value)
        
        original_size = len(field_value)
        print(f"Compressing {FIELD_TO_COMPRESS} field of size: {original_size:,} bytes")
        
        # Always compress regardless of size
        compressed_data = gzip.compress(field_value.encode('utf-8'), compresslevel=9)
        compressed_size = len(compressed_data)
        
        # Encode as base64
        encoded_data = b64.b64encode(compressed_data).decode('utf-8')
        final_size = len(encoded_data)
        
        compression_ratio = ((original_size - final_size) / original_size) * 100
        
        print(f"Compression results: Original={original_size:,}, Compressed={compressed_size:,}, Base64={final_size:,}, Ratio={compression_ratio:.1f}%")
        
        # Always return compressed version
        print(f"Using compressed version (ratio: {compression_ratio:.1f}%)")
        return encoded_data
            
    except Exception as e:
        print(f"Error compressing {FIELD_TO_COMPRESS} field: {str(e)}")
        return field_value

# Register UDF
compress_field_udf_spark = udf(compress_field_simple, StringType())

# Read data from Glue catalog
print("Reading data from Glue catalog...")
dynamic_frame = glueContext.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    transformation_ctx="source_data"
)

# Convert to DataFrame for processing
df = dynamic_frame.toDF()

print(f"Original schema:")
df.printSchema()

print(f"Original row count: {df.count()}")

# Debug: Check if the specified field exists
if FIELD_TO_COMPRESS in df.columns:
    print(f"Field '{FIELD_TO_COMPRESS}' found. Data type: {df.schema[FIELD_TO_COMPRESS].dataType}")
    
    # Sample field values
    sample_values = df.select(FIELD_TO_COMPRESS).limit(3).collect()
    print(f"Sample {FIELD_TO_COMPRESS} field analysis:")
    for i, row in enumerate(sample_values):
        field_value = row[FIELD_TO_COMPRESS]
        if field_value is not None:
            print(f"  Row {i+1}: Type={type(field_value)}, Length={len(str(field_value)):,} bytes")
            # Show first 100 chars
            preview = str(field_value)[:100]
            print(f"    Preview: {preview}...")
        else:
            print(f"  Row {i+1}: NULL")
else:
    print(f"Warning: Field '{FIELD_TO_COMPRESS}' not found!")
    print(f"Available columns: {df.columns}")
    raise ValueError(f"Field '{FIELD_TO_COMPRESS}' not found in the table. Available columns: {df.columns}")

# Test compression on first few rows
print(f"\nTesting compression on first 3 rows for field '{FIELD_TO_COMPRESS}':")
test_df = df.limit(3)
for row in test_df.collect():
    field_value = row[FIELD_TO_COMPRESS]
    if field_value is not None:
        compressed = compress_field_simple(field_value)
        original_size = len(str(field_value))
        compressed_size = len(str(compressed))
        ratio = ((original_size - compressed_size) / original_size) * 100
        print(f"Row compression test: {original_size:,} -> {compressed_size:,} bytes ({ratio:.1f}% reduction)")

# Apply compression to all data for the specified field
print(f"\nApplying compression to all '{FIELD_TO_COMPRESS}' fields...")
df_compressed = df.withColumn(f'{FIELD_TO_COMPRESS}_compressed', compress_field_udf_spark(col(FIELD_TO_COMPRESS)))

# Drop original field and rename compressed field
df_final = df_compressed.drop(FIELD_TO_COMPRESS).withColumnRenamed(f'{FIELD_TO_COMPRESS}_compressed', FIELD_TO_COMPRESS)

print(f"Final schema:")
df_final.printSchema()

# Convert back to DynamicFrame for writing
processed_dynamic_frame = DynamicFrame.fromDF(
    df_final, 
    glueContext, 
    "processed_data"
)

# Write compressed data to S3
print(f"Writing compressed data to S3: {OUTPUT_S3_PATH}")
glueContext.write_dynamic_frame.from_options(
    frame=processed_dynamic_frame,
    connection_type="s3",
    connection_options={
        "path": OUTPUT_S3_PATH,
        "compression": "snappy"
    },
    format="parquet",
    transformation_ctx="s3_write"
)

print("Compressed data successfully written to S3")
print("Job completed successfully!")
job.commit() 