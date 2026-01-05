"""
Example event payloads for testing the Lambda function
"""

# Example 1: Basic usage with default settings
# Uses default region 'us-west-2' and retrieves filesystems from FSx API
basic_event = {}

# Example 2: Custom region
custom_region_event = {
    "region": "us-east-1"
}

# Example 3: Custom filesystems with secrets
custom_filesystems_event = {
    "region": "us-west-2",
    "filesystems": [
        {
            "name": "prod-fsx-filesystem",
            "fsxnid": "fs-0123456789abcdef0",
            "ip": "10.0.1.100",
            "secret": "securePassword123"
        }
    ]
}

# Example 4: Generate PDF and upload to S3
pdf_to_s3_event = {
    "region": "us-west-2",
    "s3_bucket": "my-snapmirror-reports"
}

# Example 5: Complete configuration
complete_event = {
    "region": "us-east-1",
    "filesystems": [
        {
            "name": "prod-fsx-east",
            "fsxnid": "fs-0123456789abcdef0",
            "ip": "10.0.1.100",
            "secret": "securePassword123"
        },
        {
            "name": "prod-fsx-west",
            "fsxnid": "fs-fedcba9876543210f",
            "ip": "10.0.2.100",
            "secret": "securePassword456"
        }
    ],
    "s3_bucket": "my-snapmirror-reports"
}

# Example 6: Generate PDF without S3 upload (for testing)
generate_pdf_only_event = {
    "region": "us-west-2",
    "generate_pdf": True
}

if __name__ == "__main__":
    import json
    
    print("Example Event Payloads for Lambda Function\n")
    print("=" * 60)
    
    examples = [
        ("Basic Usage (Default Settings)", basic_event),
        ("Custom Region", custom_region_event),
        ("Custom Filesystems", custom_filesystems_event),
        ("PDF to S3", pdf_to_s3_event),
        ("Complete Configuration", complete_event),
        ("Generate PDF Only", generate_pdf_only_event)
    ]
    
    for title, event in examples:
        print(f"\n{title}:")
        print("-" * 60)
        print(json.dumps(event, indent=2))
