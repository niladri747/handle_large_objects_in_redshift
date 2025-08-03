import json
import gzip
import base64 as b64
import boto3
import logging
import re

logger = logging.getLogger()
logger.setLevel(logging.INFO)

def clean_large_string(value, max_size=60000):
    """
    Clean large strings by removing whitespaces and special characters, then truncate if still too large.
    
    Args:
        value: The string value to clean
        max_size: Maximum size in bytes before cleaning is applied
    
    Returns:
        Cleaned and truncated string that is always under max_size
    """
    if not isinstance(value, str):
        return value
    
    original_size = len(value.encode('utf-8'))
    
    if original_size <= max_size:
        return value
    
    logger.info(f"String size ({original_size:,} bytes) exceeds limit ({max_size:,} bytes), cleaning and truncating...")
    
    # Remove extra whitespaces (multiple spaces, tabs, newlines)
    cleaned = re.sub(r'\s+', ' ', value)
    
    # Remove special characters (keep alphanumeric, basic punctuation, and common symbols)
    cleaned = re.sub(r'[^\w\s\.\,\-\_\:\;\?\!\(\)\[\]\{\}\"\']', '', cleaned)
    
    # Remove extra whitespaces again after special character removal
    cleaned = re.sub(r'\s+', ' ', cleaned)
    
    # Strip leading/trailing whitespace
    cleaned = cleaned.strip()
    
    cleaned_size = len(cleaned.encode('utf-8'))
    reduction = ((original_size - cleaned_size) / original_size) * 100
    
    logger.info(f"Cleaning results: Original={original_size:,}, Cleaned={cleaned_size:,}, Reduction={reduction:.1f}%")
    
    # If still too large after cleaning, truncate
    if cleaned_size > max_size:
        logger.info(f"String still too large after cleaning ({cleaned_size:,} bytes), truncating...")
        
        # Calculate how many characters we can keep (approximate)
        # Use a conservative estimate to ensure we stay under the limit
        max_chars = int(max_size * 0.9)  # Use 90% of max_size to be safe
        
        # Truncate the string
        truncated = cleaned[:max_chars]
        
        # Ensure we're actually under the limit
        while len(truncated.encode('utf-8')) > max_size and len(truncated) > 0:
            truncated = truncated[:-1]
        
        final_size = len(truncated.encode('utf-8'))
        total_reduction = ((original_size - final_size) / original_size) * 100
        
        logger.info(f"Truncation results: Final size={final_size:,} bytes, Total reduction={total_reduction:.1f}%")
        logger.info(f"Truncated string ends with: ...{truncated[-50:]}")
        
        return truncated
    
    return cleaned

def extract_nested_value(data, key_path):
    """
    Extract a value from nested JSON using dot notation.
    
    Args:
        data: The JSON object (dict)
        key_path: The key path using dot notation (e.g., 'user.profile.id')
    
    Returns:
        The value at the specified path, or None if not found
    """
    try:
        keys = key_path.split('.')
        current = data
        
        for key in keys:
            if isinstance(current, dict) and key in current:
                current = current[key]
            elif isinstance(current, list):
                # Handle array access with numeric index
                try:
                    index = int(key)
                    if 0 <= index < len(current):
                        current = current[index]
                    else:
                        return None
                except ValueError:
                    return None
            else:
                return None
        
        # Clean the extracted value if it's a large string
        if isinstance(current, str):
            current = clean_large_string(current)
        
        return current
    except Exception as e:
        logger.warning(f"Error extracting nested value for path '{key_path}': {str(e)}")
        return None

def lambda_handler(event, context):
    """
    Lambda UDF for Redshift to decompress payload data and extract specific keys
    
    Based on AWS blog: https://aws.amazon.com/blogs/big-data/accessing-external-components-using-amazon-redshift-lambda-udfs/
    
    Expected input format from Redshift:
    {
        "arguments": [
            ["base64_encoded_compressed_payload_1", "key1", "key2"],
            ["base64_encoded_compressed_payload_2", "key1"],
            ["base64_encoded_compressed_payload_3", "key1", "key2", "key3"]
        ]
    }
    
    Expected output format for Redshift:
    {
        "success": true,
        "results": [
            "value1|value2",
            "value1",
            "value1|value2|value3"
        ]
    }
    
    Usage in Redshift:
    SELECT decompress_payload_extract(payload, 'msg_id', 'flow_id') FROM table;
    
    Nested key support:
    SELECT decompress_payload_extract(payload, 'user.profile.id', 'address.city') FROM table;
    
    Return full payload (no keys specified):
    SELECT decompress_payload_extract(payload) FROM table;
    """
    
    try:
        logger.info(f"Received event: {json.dumps(event)}")
        
        # Extract the arguments array from the event
        if 'arguments' not in event or not event['arguments']:
            logger.error("No arguments provided in event")
            return json.dumps({
                'success': False,
                'error_msg': 'No arguments provided'
            })
        
        results = []
        
        # Process each argument (each row from Redshift)
        for argument in event['arguments']:
            try:
                # Each argument is an array: [compressed_payload, key1, key2, ...]
                if not argument or len(argument) < 1:
                    results.append(None)
                    continue
                
                compressed_payload = argument[0]
                keys_to_extract = argument[1:] if len(argument) > 1 else []  # All remaining arguments are keys
                
                if compressed_payload is None or compressed_payload == '':
                    results.append(None)
                    continue
                
                if keys_to_extract:
                    logger.info(f"Processing payload of length: {len(str(compressed_payload))} with keys: {keys_to_extract}")
                else:
                    logger.info(f"Processing payload of length: {len(str(compressed_payload))} - no keys specified, returning full payload")
                
                # Decompress the payload
                decompressed_payload = None
                try:
                    # Try to decode base64
                    compressed_bytes = b64.b64decode(compressed_payload)
                    logger.info(f"Successfully decoded base64, compressed size: {len(compressed_bytes)}")
                    
                    # Decompress using gzip
                    decompressed_bytes = gzip.decompress(compressed_bytes)
                    logger.info(f"Successfully decompressed, size: {len(decompressed_bytes)}")
                    
                    # Convert to string
                    decompressed_payload = decompressed_bytes.decode('utf-8')
                    logger.info(f"Final decompressed payload length: {len(decompressed_payload)}")
                    
                except Exception as decode_error:
                    logger.warning(f"Failed to decode/decompress, using original: {str(decode_error)}")
                    # If it's not base64 encoded or compressed, use as-is
                    decompressed_payload = compressed_payload
                
                # Handle key extraction or return full payload
                if keys_to_extract:
                    # Parse JSON and extract specified keys
                    try:
                        payload_json = json.loads(decompressed_payload)
                        extracted_values = []
                        
                        for key in keys_to_extract:
                            value = extract_nested_value(payload_json, key)
                            # Convert to string if not already
                            if value is not None and not isinstance(value, str):
                                value = str(value)
                            elif value is None:
                                value = ""
                            extracted_values.append(value)
                        
                        # Join values with pipe separator
                        result = "|".join(extracted_values)
                        results.append(result)
                        logger.info(f"Extracted values: {extracted_values}")
                        
                    except json.JSONDecodeError as json_error:
                        logger.error(f"Failed to parse JSON: {str(json_error)}")
                        # Return empty string for each requested key
                        result = "|".join([""] * len(keys_to_extract))
                        results.append(result)
                else:
                    # No keys specified, return the full decompressed payload
                    results.append(decompressed_payload)
                    logger.info(f"Returning full payload of length: {len(decompressed_payload)}")
                    
            except Exception as row_error:
                logger.error(f"Error processing row: {str(row_error)}")
                # Return empty string for each requested key, or None if no keys
                if len(argument) > 1:
                    result = "|".join([""] * (len(argument) - 1))
                    results.append(result)
                else:
                    results.append(None)
        
        logger.info(f"Processed {len(results)} rows successfully")
        
        return json.dumps({
            'success': True,
            'results': results
        })
        
    except Exception as e:
        logger.error(f"Error in lambda_handler: {str(e)}")
        return json.dumps({
            'success': False,
            'error_msg': str(e)
        }) 