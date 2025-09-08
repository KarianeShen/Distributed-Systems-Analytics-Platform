"""
AWS Connector - Links local code to real AWS services
"""

try:
    import boto3
    AWS_AVAILABLE = True
except ImportError:
    AWS_AVAILABLE = False
    print("Warning: boto3 not installed. Using mock mode.")

import json
import time
from datetime import datetime

class AWSConnector:
    """Connect to real AWS services or use mock for testing"""
    
    def __init__(self, use_mock=False):
        """
        Initialize AWS connection
        Args:
            use_mock: If True, use mock services (no AWS needed)
        """
        self.use_mock = use_mock or not AWS_AVAILABLE
        
        if not self.use_mock:
            try:
                # Initialize real AWS clients
                self.dynamodb = boto3.client('dynamodb', region_name='us-east-1')
                self.s3 = boto3.client('s3', region_name='us-east-1')
                print("✓ Connected to real AWS services")
            except Exception as e:
                print(f"Failed to connect to AWS: {e}")
                print("Falling back to mock mode")
                self.use_mock = True
        
        if self.use_mock:
            print("Running in mock mode (no AWS charges)")
    
    def test_connection(self):
        """Test AWS connection"""
        print("\n=== Testing AWS Connection ===")
        
        if self.use_mock:
            print("✓ Mock DynamoDB ready. Tables: ['analytics-data']")
            print("✓ Mock S3 ready. Buckets: ['analytics-data-kariane-2024']")
            return True
        
        try:
            # Test real DynamoDB
            response = self.dynamodb.list_tables()
            print(f"✓ DynamoDB connected. Tables: {response['TableNames']}")
            
            # Test real S3
            response = self.s3.list_buckets()
            bucket_names = [b['Name'] for b in response['Buckets']]
            print(f"✓ S3 connected. Buckets: {bucket_names}")
            
            return True
        except Exception as e:
            print(f"Connection test failed: {e}")
            return False
    
    def write_to_dynamodb(self, data):
        """
        Write data to DynamoDB
        Args:
            data: Dictionary with id, timestamp, value, category
        """
        if self.use_mock:
            print(f"[Mock] Writing to DynamoDB: ID={data['id']}")
            return {'ResponseMetadata': {'HTTPStatusCode': 200}}
        
        try:
            response = self.dynamodb.put_item(
                TableName='analytics-data',
                Item={
                    'id': {'S': str(data['id'])},
                    'timestamp': {'N': str(data['timestamp'])},
                    'value': {'N': str(data.get('value', 0))},
                    'category': {'S': data.get('category', 'unknown')}
                }
            )
            print(f"✓ Data written to DynamoDB: {data['id']}")
            return response
        except Exception as e:
            print(f"DynamoDB write failed: {e}")
            return None
    
    def read_from_dynamodb(self, item_id):
        """
        Read item from DynamoDB
        Args:
            item_id: The ID of the item to retrieve
        """
        if self.use_mock:
            print(f"[Mock] Reading from DynamoDB: ID={item_id}")
            return {
                'Item': {
                    'id': {'S': item_id},
                    'timestamp': {'N': str(int(time.time()))},
                    'value': {'N': '100'},
                    'category': {'S': 'test'}
                }
            }
        
        try:
            response = self.dynamodb.get_item(
                TableName='analytics-data',
                Key={
                'id': {'S': item_id},
                'timestamp': {'N': str(int(time.time()))}  
            }
            )
            if 'Item' in response:
                print(f"✓ Data retrieved from DynamoDB: {item_id}")
            else:
                print(f"Item not found: {item_id}")
            return response
        except Exception as e:
            print(f"DynamoDB read failed: {e}")
            return None
    
    def upload_to_s3(self, file_content, key):
        """
        Upload file to S3
        Args:
            file_content: Content to upload
            key: S3 object key (filename)
        """
        bucket_name = 'analytics-data-kariane-2024'
        
        if self.use_mock:
            print(f"[Mock] Uploading to S3: {key}")
            return {'ResponseMetadata': {'HTTPStatusCode': 200}}
        
        try:
            response = self.s3.put_object(
                Bucket=bucket_name,
                Key=key,
                Body=file_content
            )
            print(f"✓ File uploaded to S3: s3://{bucket_name}/{key}")
            return response
        except Exception as e:
            print(f"S3 upload failed: {e}")
            return None
    
    def download_from_s3(self, key):
        """
        Download file from S3
        Args:
            key: S3 object key to download
        """
        bucket_name = 'analytics-data-kariane-2024'
        
        if self.use_mock:
            print(f"[Mock] Downloading from S3: {key}")
            return b"Mock file content"
        
        try:
            response = self.s3.get_object(
                Bucket=bucket_name,
                Key=key
            )
            content = response['Body'].read()
            print(f"✓ File downloaded from S3: {key}")
            return content
        except Exception as e:
            print(f"S3 download failed: {e}")
            return None
    
    def demonstrate_integration(self):
        """
        Demonstrate full AWS integration
        """
        print("\n" + "="*50)
        print("AWS INTEGRATION DEMONSTRATION")
        print("="*50)
        
        # Test connection
        if not self.test_connection():
            return
        
        # Demo data
        test_data = {
            'id': f'test_{int(time.time())}',
            'timestamp': int(time.time()),
            'value': 42.5,
            'category': 'demo'
        }
        
        print("\n1. Writing to DynamoDB...")
        self.write_to_dynamodb(test_data)
        
        print("\n2. Reading from DynamoDB...")
        result = self.read_from_dynamodb(test_data['id'])
        if result and 'Item' in result:
            print(f"   Retrieved: {result['Item']}")
        
        print("\n3. Uploading to S3...")
        file_content = json.dumps(test_data, indent=2)
        s3_key = f"demo/{test_data['id']}.json"
        self.upload_to_s3(file_content, s3_key)
        
        print("\n4. Downloading from S3...")
        downloaded = self.download_from_s3(s3_key)
        if downloaded:
            print(f"   Downloaded {len(downloaded)} bytes")
        
        print("\n" + "="*50)
        print("✅ AWS Integration Complete!")
        print("="*50)


# Test the connection
if __name__ == "__main__":
    # Try real AWS first, fall back to mock if needed
    connector = AWSConnector(use_mock=False) 
    connector.demonstrate_integration()