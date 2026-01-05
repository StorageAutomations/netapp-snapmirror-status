# Snapmirror Status

## Overview

This AWS Lambda function retrieves SnapMirror replication status from NetApp FSx ONTAP filesystems and optionally generates PDF reports that can be stored in S3 buckets.

## Getting started

<img src="images/snapmirror-status.jpg" width="600">

1. User assumes an IAM Role with permission to execute Lambda function
2. User invokes Lambda function to get output in JSON format
3. Lambda function execution:  
   3a. gets credentials from Secrets Manager for the FSxN  
   3b. requests Snapmirror replication status using the credentials
4. Lambda function processes response from FSxN and reformats response to JSON format
5. (Optional) Lambda function generates PDF report and uploads to S3 bucket

## Features

- **Flexible Region Configuration**: Accept AWS region as an input parameter instead of hardcoding
- **Filesystem Input Flexibility**: Accept filesystem details as input parameters or retrieve from FSx API
- **PDF Report Generation**: Generate formatted PDF reports of SnapMirror status
- **S3 Integration**: Automatically upload PDF reports to specified S3 buckets

## Dependencies

The Lambda function requires the following Python packages (see `requirements.txt`):

- `pandas` - Data manipulation and analysis
- `requests` - HTTP library for API calls
- `boto3` - AWS SDK for Python
- `reportlab` - PDF generation (Lambda-compatible)
- `urllib3` - HTTP client

## Lambda Handler Event Parameters

The `lambda_handler` function accepts the following optional parameters through the `event` object:

### `region` (string, optional)
AWS region for creating boto3 clients. If not provided, defaults to `'us-west-2'`.

**Example:**
```json
{
  "region": "us-east-1"
}
```

### `filesystems` (list, optional)
List of filesystem configurations. If not provided, the function will retrieve filesystem information from the FSx API.

Each filesystem object should contain:
- `name` (string): Filesystem name
- `fsxnid` (string): FSx filesystem ID
- `ip` (string): Management IP address
- `secret` (string): Password for fsxadmin user

**Example:**
```json
{
  "filesystems": [
    {
      "name": "my-fsx-filesystem",
      "fsxnid": "fs-0123456789abcdef0",
      "ip": "198.19.255.1",
      "secret": "mySecretPassword123"
    }
  ]
}
```

### `s3_bucket` (string, optional)
S3 bucket name where the PDF report should be uploaded. If provided, the function will generate a PDF report and upload it to the specified bucket.

**Example:**
```json
{
  "s3_bucket": "my-snapmirror-reports"
}
```

### `generate_pdf` (boolean, optional)
Flag to generate PDF report even without uploading to S3. Defaults to `false`.

**Example:**
```json
{
  "generate_pdf": true
}
```

## Usage Examples

### Example 1: Basic Usage (Original Behavior)
Retrieve SnapMirror status using default region and FSx API:

```json
{}
```

**Response:**
```json
{
  "snapmirror_relationships": [
    {
      "SourceSvm": "svm1",
      "SourceVol": "vol1",
      "TargetSvm": "svm2",
      "TargetVol": "vol1_dr",
      "SnapMirrorPolicy": "MirrorAllSnapshots",
      "State": "snapmirrored",
      "LagTime": "PT2M"
    }
  ]
}
```

### Example 2: Custom Region
Use a specific AWS region:

```json
{
  "region": "eu-west-1"
}
```

### Example 3: Custom Filesystems
Provide filesystem details directly:

```json
{
  "region": "us-west-2",
  "filesystems": [
    {
      "name": "prod-fsx",
      "fsxnid": "fs-0123456789abcdef0",
      "ip": "10.0.1.100",
      "secret": "securePassword123"
    }
  ]
}
```

### Example 4: Generate and Upload PDF Report
Generate PDF report and upload to S3:

```json
{
  "region": "us-west-2",
  "s3_bucket": "my-snapmirror-reports"
}
```

**Response:**
```json
{
  "snapmirror_relationships": [...],
  "pdf_report": {
    "bucket": "my-snapmirror-reports",
    "key": "snapmirror_reports/snapmirror_status_20250101_120000.pdf",
    "region": "us-west-2",
    "url": "s3://my-snapmirror-reports/snapmirror_reports/snapmirror_status_20250101_120000.pdf"
  }
}
```

### Example 5: Complete Configuration
All parameters combined:

```json
{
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
```

## PDF Report Format

The generated PDF report includes:

- **Header**: "SnapMirror Status Report" with timestamp
- **Summary**: Total count of SnapMirror relationships
- **Detailed Table**: All SnapMirror relationships with the following columns:
  - Source SVM
  - Source Volume
  - Target SVM
  - Target Volume
  - Policy
  - State
  - Lag Time

PDF files are automatically named with timestamp: `snapmirror_status_YYYYMMDD_HHMMSS.pdf`

## IAM Permissions

The Lambda execution role requires the following permissions:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "fsx:DescribeFileSystems"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "secretsmanager:GetSecretValue"
      ],
      "Resource": "arn:aws:secretsmanager:*:*:secret:fsx-*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:PutObject"
      ],
      "Resource": "arn:aws:s3:::your-bucket-name/*"
    }
  ]
}
```

## Error Handling

If PDF generation or S3 upload fails, the function will:
1. Log the error to CloudWatch Logs
2. Include a `pdf_error` field in the response with the error message
3. Still return the SnapMirror relationships data

**Error Response Example:**
```json
{
  "snapmirror_relationships": [...],
  "pdf_error": "Error generating/uploading PDF: [error details]"
}
```

## Deployment

1. Install dependencies:
   ```bash
   pip install -r requirements.txt -t .
   ```

2. Package the Lambda function:
   ```bash
   zip -r lambda_function.zip .
   ```

3. Deploy to AWS Lambda with appropriate IAM role and environment configuration

## Notes

- The `reportlab` library is fully compatible with AWS Lambda runtime
- PDF files are stored in the `snapmirror_reports/` prefix within the specified S3 bucket
- When using custom filesystems, ensure the `secret` field contains the actual password (not the Secrets Manager secret ID)
