import pandas as pd
import requests
import boto3
import json
from time import sleep
from time import time
from io import BytesIO
from datetime import datetime
from reportlab.lib.pagesizes import letter, A4
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, Paragraph, Spacer
from reportlab.lib.units import inch

from snap_functions import fsxn

from urllib3.exceptions import InsecureRequestWarning
requests.packages.urllib3.disable_warnings(category=InsecureRequestWarning)


def get_snapmirror_status_df(targetClusterDict):
    sprlist=[]
    fieldstring='source.path=*&destination.path=*&policy.name=*&destination.svm.name=*&lag_time=>PT0S&state=*'
    snapString = f"/api/snapmirror/relationships/?{fieldstring}"
    spr=requests.get(targetClusterDict['url']+snapString,
        headers=targetClusterDict['header'],
        verify=False).json()['records']
    timestamp=round(time()*1000)
    for sp in spr:
        sprlist.append(
            [timestamp] +
            sp['source']['path'].split(':') + 
            sp['destination']['path'].split(':') + 
            [sp['policy']['name'], sp['state'], sp['lag_time']]
        )
    columns=['Timestamp','SourceSvm','SourceVol','TargetSvm','TargetVol','SnapMirrorPolicy','State','LagTime']
    sprdf=pd.DataFrame(sprlist, columns=columns)
    
    return sprdf


def generate_pdf_report(sprdf, filename="snapmirror_status_report.pdf"):
    """
    Generate a PDF report from SnapMirror status DataFrame
    
    Args:
        sprdf: pandas DataFrame with SnapMirror status data
        filename: name of the PDF file
    
    Returns:
        BytesIO object containing the PDF
    """
    buffer = BytesIO()
    doc = SimpleDocTemplate(buffer, pagesize=letter, 
                           rightMargin=30, leftMargin=30,
                           topMargin=30, bottomMargin=18)
    
    elements = []
    styles = getSampleStyleSheet()
    
    # Title
    title_style = ParagraphStyle(
        'CustomTitle',
        parent=styles['Heading1'],
        fontSize=24,
        textColor=colors.HexColor('#1f4788'),
        spaceAfter=30,
        alignment=1  # Center alignment
    )
    title = Paragraph("SnapMirror Status Report", title_style)
    elements.append(title)
    
    # Timestamp
    timestamp_text = f"Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S UTC')}"
    timestamp = Paragraph(timestamp_text, styles['Normal'])
    elements.append(timestamp)
    elements.append(Spacer(1, 0.3*inch))
    
    # Summary statistics
    summary_style = ParagraphStyle(
        'Summary',
        parent=styles['Normal'],
        fontSize=12,
        spaceAfter=20
    )
    
    total_relationships = len(sprdf)
    summary_text = f"<b>Total SnapMirror Relationships:</b> {total_relationships}"
    summary = Paragraph(summary_text, summary_style)
    elements.append(summary)
    elements.append(Spacer(1, 0.2*inch))
    
    # Prepare table data
    if len(sprdf) > 0:
        # Table header
        table_data = [['Source SVM', 'Source Vol', 'Target SVM', 'Target Vol', 'Policy', 'State', 'Lag Time']]
        
        # Table rows
        for ind in sprdf.index:
            table_data.append([
                str(sprdf['SourceSvm'][ind]),
                str(sprdf['SourceVol'][ind]),
                str(sprdf['TargetSvm'][ind]),
                str(sprdf['TargetVol'][ind]),
                str(sprdf['SnapMirrorPolicy'][ind]),
                str(sprdf['State'][ind]),
                str(sprdf['LagTime'][ind])
            ])
        
        # Create table
        col_widths = [1.0*inch, 1.0*inch, 1.0*inch, 1.0*inch, 1.2*inch, 0.8*inch, 1.0*inch]
        table = Table(table_data, colWidths=col_widths)
        
        # Style the table
        table.setStyle(TableStyle([
            ('BACKGROUND', (0, 0), (-1, 0), colors.HexColor('#1f4788')),
            ('TEXTCOLOR', (0, 0), (-1, 0), colors.whitesmoke),
            ('ALIGN', (0, 0), (-1, -1), 'LEFT'),
            ('FONTNAME', (0, 0), (-1, 0), 'Helvetica-Bold'),
            ('FONTSIZE', (0, 0), (-1, 0), 10),
            ('BOTTOMPADDING', (0, 0), (-1, 0), 12),
            ('BACKGROUND', (0, 1), (-1, -1), colors.beige),
            ('GRID', (0, 0), (-1, -1), 1, colors.black),
            ('FONTNAME', (0, 1), (-1, -1), 'Helvetica'),
            ('FONTSIZE', (0, 1), (-1, -1), 8),
            ('ROWBACKGROUNDS', (0, 1), (-1, -1), [colors.white, colors.lightgrey])
        ]))
        
        elements.append(table)
    else:
        no_data = Paragraph("<i>No SnapMirror relationships found.</i>", styles['Normal'])
        elements.append(no_data)
    
    # Build PDF
    doc.build(elements)
    buffer.seek(0)
    
    return buffer


def upload_to_s3(pdf_buffer, bucket_name, region='us-east-1'):
    """
    Upload PDF buffer to S3 bucket
    
    Args:
        pdf_buffer: BytesIO object containing PDF data
        bucket_name: S3 bucket name
        region: AWS region for S3 client
    
    Returns:
        S3 object key (file path)
    """
    s3_client = boto3.client('s3', region)
    
    # Generate unique filename with timestamp
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    object_key = f"snapmirror_reports/snapmirror_status_{timestamp}.pdf"
    
    # Upload to S3
    s3_client.put_object(
        Bucket=bucket_name,
        Key=object_key,
        Body=pdf_buffer.getvalue(),
        ContentType='application/pdf'
    )
    
    return object_key


def lambda_handler(event, context):
    """
    Lambda handler for SnapMirror status reporting
    
    Event parameters:
        - region (optional): AWS region for boto3 clients, defaults to 'us-west-2'
        - filesystems (optional): List of filesystem configurations. If not provided, 
                                 retrieves from FSx API
            Each filesystem should have:
                - name: Filesystem name
                - fsxnid: FSx filesystem ID
                - ip: Management IP address
                - secret: Password for fsxadmin user
        - s3_bucket (optional): S3 bucket name for PDF report upload. If provided,
                               generates and uploads PDF report
        - generate_pdf (optional): Boolean to generate PDF even without s3_bucket
    
    Returns:
        dict: Contains JSON list of SnapMirror relationships and optionally S3 location
    """
    # Get region from event or default to 'us-west-2'
    region = event.get('region', 'us-west-2')
    print(f"Using AWS region: {region}")
    
    # Create boto3 clients with the specified region
    fsx_client = boto3.client('fsx', region)
    secmgr_client = boto3.client('secretsmanager', region)
    
    # Get filesystem list from event or retrieve from FSx API
    if 'filesystems' in event and event['filesystems']:
        # Use filesystem details from event
        fsxlist = event['filesystems']
        print(f"Using {len(fsxlist)} filesystem(s) from event parameters")
    else:
        # Retrieve filesystem information from FSx API (original behavior)
        print("Retrieving filesystem information from FSx API")
        fsx = fsx_client.describe_file_systems()['FileSystems']
        fsxlist = []
        for fs in fsx:
            for t in fs['Tags']:
                if t['Key'] == 'Name':
                    print(f"Getting cluster details for {t['Value']}")
                    fsxlist.append(
                        {
                            'name': t['Value'], 
                            'fsxnid': fs['FileSystemId'],
                            'ip': fs['OntapConfiguration']['Endpoints']['Management']['IpAddresses'][0],
                            'secret': json.loads(secmgr_client.get_secret_value(
                                            SecretId=f"fsx-{t['Value']}"
                                        )['SecretString'])['fsxadmin']
                        }
                    )

    # Get SnapMirror status for all filesystems
    columns = ['SourceSvm', 'SourceVol', 'TargetSvm', 'TargetVol', 'SnapMirrorPolicy', 'State', 'LagTime']
    sprdf = pd.DataFrame([], columns=columns)
    
    for sp in fsxlist:
        print(f"Getting snapmirror details for {sp['name']}, {sp['ip']}")
        targetFSxN = fsxn.getClusterInformation(
            sp['ip'],
            'fsxadmin',
            sp['secret']
        )
        sprdf = pd.concat([sprdf, get_snapmirror_status_df(targetFSxN)])

    # Convert DataFrame to list of dictionaries
    sprdflist = []
    for ind in sprdf.index:
        sprdflist.append({
                "SourceSvm": sprdf['SourceSvm'][ind],
                "SourceVol": sprdf['SourceVol'][ind],
                "TargetSvm": sprdf['TargetSvm'][ind],
                "TargetVol": sprdf['TargetVol'][ind],
                "SnapMirrorPolicy": sprdf['SnapMirrorPolicy'][ind],
                "State": sprdf['State'][ind],
                "LagTime": sprdf['LagTime'][ind]
            })
    
    print(sprdflist)
    
    # Prepare response
    response = {
        "snapmirror_relationships": json.loads(json.dumps(sprdflist, default=str))
    }
    
    # Generate and upload PDF if S3 bucket is specified
    s3_bucket = event.get('s3_bucket')
    generate_pdf = event.get('generate_pdf', False)
    
    if s3_bucket or generate_pdf:
        try:
            print("Generating PDF report")
            pdf_buffer = generate_pdf_report(sprdf)
            
            if s3_bucket:
                print(f"Uploading PDF to S3 bucket: {s3_bucket}")
                object_key = upload_to_s3(pdf_buffer, s3_bucket, region)
                response['pdf_report'] = {
                    "bucket": s3_bucket,
                    "key": object_key,
                    "region": region,
                    "url": f"s3://{s3_bucket}/{object_key}"
                }
                print(f"PDF report uploaded to: s3://{s3_bucket}/{object_key}")
            else:
                response['pdf_generated'] = True
                print("PDF generated successfully (no S3 upload)")
                
        except Exception as e:
            error_msg = f"Error generating/uploading PDF: {str(e)}"
            print(error_msg)
            response['pdf_error'] = error_msg
    
    return response

def main():
    fsx_client = boto3.client('fsx', 'us-west-2')
    secmgr_client = boto3.client('secretsmanager', 'us-west-2')

    fsx=fsx_client.describe_file_systems()['FileSystems']
    fsxlist=[]
    for fs in fsx:
        for t in fs['Tags']:
            if t['Key'] == 'Name':
                # print(f"Getting cluster details for {t['Value']}")
                fsxlist.append(
                    {
                        'name':t['Value'], 
                        'fsxnid':fs['FileSystemId'],
                        'ip':fs['OntapConfiguration']['Endpoints']['Management']['IpAddresses'][0],
                        'secret':json.loads(secmgr_client.get_secret_value(
                                        SecretId=f"fsx-{t['Value']}"
                                    )['SecretString'])['fsxadmin']
                    }
                )

    columns=['Timestamp','SourceSvm','SourceVol','TargetSvm','TargetVol','SnapMirrorPolicy','State','LagTime']
    sprdf=pd.DataFrame([], columns=columns)
    while(True):
        for sp in fsxlist:
            print(f"Tracking snapmirror details for {sp['name']}, {sp['ip']}")
            targetFSxN=fsxn.getClusterInformation(
                sp['ip'],
                'fsxadmin',
                sp['secret']
            )
            sprdf=pd.concat([sprdf, get_snapmirror_status_df(targetFSxN)])

        sprdflist=[]
        for ind in sprdf.index:
            sprdflist.append({
                    "Timestamp":sprdf['Timestamp'][ind],
                    "SourceSvm":sprdf['SourceSvm'][ind],
                    "SourceVol":sprdf['SourceVol'][ind],
                    "TargetSvm":sprdf['TargetSvm'][ind],
                    "TargetVol":sprdf['TargetVol'][ind],
                    "SnapMirrorPolicy":sprdf['SnapMirrorPolicy'][ind],
                    "State":sprdf['State'][ind],
                    "LagTime":sprdf['LagTime'][ind]
                })
        print(sprdf)
        sleep(300)

if __name__ == "__main__":
    main()