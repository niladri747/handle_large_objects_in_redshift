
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

COPY loan_onboarding_state_transition_staging_grab
FROM 's3://niladri-synthetic-data/large_objects_output_grab/'
IAM_ROLE 'arn:aws:iam::054834381053:role/redshiftadminservicerole'
format as parquet;

-- to extract all the keys in payload field
CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX))
RETURNS VARCHAR(MAX) STABLE
LAMBDA 'redshift_decompress' 
IAM_ROLE 'arn:aws:iam::054834381053:role/redshiftadminservicerole';

-- to extract only 1 key
CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX), key1 VARCHAR)
RETURNS VARCHAR(MAX) STABLE
LAMBDA 'redshift_decompress' 
IAM_ROLE 'arn:aws:iam::054834381053:role/redshiftadminservicerole';

-- to extract only 2 keys. The values would be returned as '|' delimeted
CREATE OR REPLACE EXTERNAL FUNCTION decompress_payload_extract_1(payload VARCHAR(MAX), key1 VARCHAR, key2 VARCHAR)
RETURNS VARCHAR(MAX) STABLE
LAMBDA 'redshift_decompress' 
IAM_ROLE 'arn:aws:iam::054834381053:role/redshiftadminservicerole';


-- sample SQL to extract 1 key

SELECT 
    reference_id,
    decompress_payload_extract_1(payload, 'program_id') as program_id,
    decompress_payload_extract_1(payload, 'user_profile_id') as user_id,
    -- now extracting nested field
    decompress_payload_extract_1(payload, 'data.fields.terms_and_conditions') as terms_and_conditions,
    -- now extracting the large field. the value will be returned with all the whitespaces and special charcters removed with 65k bytes.
    decompress_payload_extract_1(payload, 'data.fields.agreement') as agreement
FROM loan_onboarding_state_transition_staging_grab
where reference_id = '8139fe8919e04627bcc776cefc28b63b' --- this is the reference_id with 250K value
;