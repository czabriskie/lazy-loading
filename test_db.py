#!/usr/bin/env python3
"""
Quick test script to verify DynamoDB table and data
"""

import boto3
import os
from dotenv import load_dotenv
from botocore.exceptions import ClientError

load_dotenv()

def test_dynamodb():
    """Test DynamoDB connection and data"""
    print("=== DynamoDB Quick Test ===\n")
    
    # Initialize DynamoDB
    region = os.getenv('AWS_DEFAULT_REGION', 'us-east-1')
    endpoint_url = os.getenv('DYNAMODB_ENDPOINT')
    
    if endpoint_url:
        dynamodb = boto3.resource('dynamodb', endpoint_url=endpoint_url, region_name=region)
        client = boto3.client('dynamodb', endpoint_url=endpoint_url, region_name=region)
    else:
        dynamodb = boto3.resource('dynamodb', region_name=region)
        client = boto3.client('dynamodb', region_name=region)
    
    table_name = 'Users'
    
    try:
        # List all tables
        print("1. Listing all tables:")
        response = client.list_tables()
        tables = response['TableNames']
        print(f"   Found tables: {tables}")
        
        if table_name not in tables:
            print(f"   ❌ Table '{table_name}' not found!")
            return False
        else:
            print(f"   ✅ Table '{table_name}' exists!")
        
        # Get table info
        print(f"\n2. Getting table '{table_name}' info:")
        table = dynamodb.Table(table_name)
        table.reload()
        
        print(f"   Status: {table.table_status}")
        print(f"   Item count: {table.item_count}")
        print(f"   Size: {table.table_size_bytes} bytes")
        
        # Check GSIs
        if hasattr(table, 'global_secondary_indexes') and table.global_secondary_indexes:
            print("   GSIs:")
            for gsi in table.global_secondary_indexes:
                print(f"     - {gsi['IndexName']}: {gsi['IndexStatus']}")
        else:
            print("   No GSIs found")
        
        # Try to scan for some items
        print(f"\n3. Scanning for sample data:")
        response = table.scan(Limit=5)
        items = response.get('Items', [])
        
        print(f"   Found {len(items)} items in scan")
        
        if items:
            print("   Sample item keys:")
            for i, item in enumerate(items[:3]):
                print(f"     Item {i+1}: user_id='{item.get('user_id')}', timestamp={item.get('timestamp')}")
                if 'name' in item:
                    print(f"             name='{item.get('name')}', city='{item.get('city')}'")
        else:
            print("   ❌ No items found in table!")
        
        # Test a specific query if we have data
        if items:
            print(f"\n4. Testing specific item retrieval:")
            first_item = items[0]
            user_id = first_item['user_id']
            timestamp = first_item['timestamp']
            
            specific_response = table.get_item(
                Key={
                    'user_id': user_id,
                    'timestamp': timestamp
                }
            )
            
            if 'Item' in specific_response:
                print(f"   ✅ Successfully retrieved item for user_id='{user_id}'")
                item = specific_response['Item']
                print(f"      Name: {item.get('name', 'N/A')}")
                print(f"      Email: {item.get('email', 'N/A')}")
                print(f"      City: {item.get('city', 'N/A')}")
            else:
                print(f"   ❌ Could not retrieve specific item")
        
        return True
        
    except ClientError as e:
        print(f"❌ AWS ClientError: {e}")
        return False
    except Exception as e:
        print(f"❌ Error: {e}")
        return False

if __name__ == "__main__":
    success = test_dynamodb()
    print(f"\n{'='*50}")
    if success:
        print("✅ Test completed - check output above for any issues")
    else:
        print("❌ Test failed - check your AWS credentials and configuration")
