# Handle Large Objects in Redshift - Data Processing Solution

## Overview

This project provides a comprehensive solution for handling large JSON objects in AWS data pipelines by implementing compression and decompression mechanisms. The solution addresses the challenge of processing large payloads that exceed database field size limits by compressing data during ETL processes and providing efficient decompression capabilities for analysis.

## Architecture

The solution consists of three main components:

1. **AWS Glue Job** - Compresses large fields in source data
2. **AWS Lambda Function** - Provides decompression capabilities as a Redshift UDF
3. **Amazon Redshift** - Stores compressed data and enables querying with decompression

## Project Structure

```
handle_large_objects/
├── glue/
│   ├── approach1_compression_simple.py    # Glue job for field compression
│   └── job_parameters_approach1.json      # Job configuration parameters
├── lambda/
│   └── redshift_lambda_udf_decompress.py  # Lambda UDF for decompression
├── redshift/
│   └── Redshift_sample_scripts.sql        # SQL scripts for Redshift setup
└── README.md                              # This documentation
```

## Components Description

### 1. AWS Glue Job (`glue/approach1_compression_simple.py`)

**Purpose**: Compresses specified fields in database tables to reduce storage size and handle large objects.

**Key Features**:
- Reads data from AWS Glue Data Catalog
- Compresses specified fields using gzip compression (level 9)
- Encodes compressed data as base64 for storage compatibility
- Writes processed data to S3 in Parquet format with Snappy compression
- Provides detailed logging of compression ratios and performance metrics

**Configuration Parameters**:
- `source_database`: Source database name in Glue catalog
- `source_table`: Source table name
- `field_to_compress`: Name of the field to compress
- `output_s3_path`: S3 path for storing compressed data

### 2. AWS Lambda Function (`lambda/redshift_lambda_udf_decompress.py`)

**Purpose**: Serves as a Redshift User Defined Function (UDF) to decompress and extract data from compressed fields.

**Key Features**:
- Decompresses base64-encoded gzip data
- Extracts specific keys from JSON payloads using dot notation
- Handles nested JSON structures
- Cleans large strings by removing whitespace and special characters
- Supports returning full payload or specific field extractions
- Implements robust error handling and logging

**Supported Operations**:
- Full payload decompression
- Single key extraction
- Multiple key extraction (pipe-delimited results)
- Nested key extraction (e.g., `user.profile.id`)

### 3. Redshift SQL Scripts (`redshift/Redshift_sample_scripts.sql`)

**Purpose**: Provides SQL scripts for setting up Redshift tables and UDF functions.

**Includes**:
- Table creation scripts for staging compressed data
- COPY commands for loading data from S3
- External function definitions for Lambda UDF integration
- Sample queries demonstrating usage patterns

## Prerequisites

### AWS Services Required
- AWS Glue (with appropriate IAM roles)
- AWS Lambda
- Amazon Redshift
- Amazon S3
- AWS IAM (for service permissions)

### IAM Permissions
The following permissions are required:

**For Glue Job**:
- Read access to Glue Data Catalog
- Read/Write access to S3 buckets
- CloudWatch Logs permissions

**For Lambda Function**:
- Basic Lambda execution role
- CloudWatch Logs permissions

**For Redshift**:
- Access to invoke Lambda functions
- Read access to S3 for COPY operations

## Deployment Guide

### Step 1: Set Up S3 Bucket
```bash
# Create S3 bucket for storing processed data
aws s3 mb s3://your-data-processing-bucket
```

### Step 2: Deploy Lambda Function

1. **Create Lambda function**:
   ```bash
   # Package the Lambda function
   zip lambda-function.zip lambda/redshift_lambda_udf_decompress.py
   
   # Create Lambda function
   aws lambda create-function \
     --function-name redshift_decompress \
     --runtime python3.9 \
     --role arn:aws:iam::YOUR-ACCOUNT:role/lambda-execution-role \
     --handler redshift_lambda_udf_decompress.lambda_handler \
     --zip-file fileb://lambda-function.zip
   ```

2. **Configure Lambda timeout and memory**:
   ```bash
   aws lambda update-function-configuration \
     --function-name redshift_decompress \
     --timeout 300 \
     --memory-size 512
   ```

### Step 3: Set Up Redshift

1. **Create staging table**:
   ```sql
   CREATE TABLE loan_onboarding_state_transition_staging_grab (
       "is_deleted" BOOLEAN,
       "loan_offer_id" VARCHAR(256),
       "reference_id" VARCHAR(256),
       "updated_at" TIMESTAMP,
       "flow_id" VARCHAR(256),
       "created_at" TIMESTAMP,
       "discovery_id" VARCHAR(256),
       "id" BIGINT,
       "state" VARCHAR(256),
       "reference_type" VARCHAR(256),
       "__run_id" VARCHAR(256),
       "payload" VARCHAR(MAX)
   );
   ```

2. **Create external functions**:
   ```sql
   -- For full payload extraction
   CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX))
   RETURNS VARCHAR(MAX) STABLE
   LAMBDA 'redshift_decompress' 
   IAM_ROLE 'arn:aws:iam::YOUR-ACCOUNT:role/redshift-lambda-role';
   
   -- For single key extraction
   CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX), key1 VARCHAR)
   RETURNS VARCHAR(MAX) STABLE
   LAMBDA 'redshift_decompress' 
   IAM_ROLE 'arn:aws:iam::YOUR-ACCOUNT:role/redshift-lambda-role';
   
   -- For multiple key extraction
   CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX), key1 VARCHAR, key2 VARCHAR)
   RETURNS VARCHAR(MAX) STABLE
   LAMBDA 'redshift_decompress' 
   IAM_ROLE 'arn:aws:iam::YOUR-ACCOUNT:role/redshift-lambda-role';
   ```

### Step 4: Configure and Run Glue Job

1. **Update job parameters** in `glue/job_parameters_approach1.json`:
   ```json
   {
     "--JOB_NAME": "field-compression-job",
     "--source_database": "your_database",
     "--source_table": "your_table",
     "--field_to_compress": "your_field",
     "--output_s3_path": "s3://your-bucket/output-path/"
   }
   ```

2. **Create Glue job**:
   ```bash
   aws glue create-job \
     --name field-compression-job \
     --role arn:aws:iam::YOUR-ACCOUNT:role/glue-service-role \
     --command '{"Name": "glueetl", "ScriptLocation": "s3://your-scripts-bucket/approach1_compression_simple.py"}' \
     --default-arguments file://job_parameters_approach1.json
   ```

3. **Run the job**:
   ```bash
   aws glue start-job-run --job-name field-compression-job
   ```

### Step 5: Load Data into Redshift

```sql
COPY loan_onboarding_state_transition_staging_grab
FROM 's3://your-data-processing-bucket/output-path/'
IAM_ROLE 'arn:aws:iam::YOUR-ACCOUNT:role/redshift-s3-role'
FORMAT AS PARQUET;
```

## Usage Examples

### Extract Single Key
```sql
SELECT 
    reference_id,
    decompress_payload_extract_1(payload, 'program_id') as program_id
FROM loan_onboarding_state_transition_staging_grab;
```

### Extract Multiple Keys
```sql
SELECT 
    reference_id,
    decompress_payload_extract_1(payload, 'program_id', 'user_profile_id') as extracted_data
FROM loan_onboarding_state_transition_staging_grab;
```

### Extract Nested Fields
```sql
SELECT 
    reference_id,
    decompress_payload_extract_1(payload, 'data.fields.terms_and_conditions') as terms_conditions
FROM loan_onboarding_state_transition_staging_grab;
```

### Get Full Decompressed Payload
```sql
SELECT 
    reference_id,
    decompress_payload_extract_1(payload) as full_payload
FROM loan_onboarding_state_transition_staging_grab;
```

## Configuration

### Environment Variables
- Update S3 bucket names in configuration files
- Replace IAM role ARNs with your account-specific roles
- Adjust Lambda timeout and memory based on payload sizes

### Performance Tuning
- **Glue Job**: Adjust DPU allocation based on data volume
- **Lambda**: Increase memory and timeout for large payloads
- **Redshift**: Consider using appropriate distribution and sort keys

## Monitoring and Troubleshooting

### CloudWatch Logs
- Monitor Glue job execution logs
- Check Lambda function logs for decompression errors
- Review Redshift query performance

### Common Issues
1. **Lambda timeout**: Increase timeout for large payloads
2. **Memory errors**: Increase Lambda memory allocation
3. **Permission errors**: Verify IAM roles and policies
4. **Compression ratio**: Monitor compression effectiveness in logs

## Cost Optimization

- Use appropriate Glue DPU settings
- Optimize Lambda memory allocation
- Consider S3 storage classes for archived data
- Monitor Redshift compute usage

## Security Considerations

- Implement least-privilege IAM policies
- Enable encryption at rest for S3 and Redshift
- Use VPC endpoints for service communication
- Sanitize log outputs to prevent information leakage

## Contributing

When contributing to this project:
1. Follow AWS security best practices
2. Add appropriate error handling
3. Include comprehensive logging
4. Update documentation for any changes
5. Test with various payload sizes and structures
