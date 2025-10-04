import boto3
import os
from dotenv import load_dotenv
from botocore.exceptions import ClientError
import json

# Load environment variables
load_dotenv()

class DynamoDBManager:
    def __init__(self):
        """Initialize DynamoDB client"""
        # boto3 will automatically use:
        # 1. AWS SSO credentials if configured
        # 2. Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)
        # 3. AWS credentials file (~/.aws/credentials)
        # 4. IAM roles if running on EC2
        
        # Set region from environment or default
        region = os.getenv('AWS_DEFAULT_REGION', 'us-east-1')
        
        # For local DynamoDB testing (optional)
        endpoint_url = os.getenv('DYNAMODB_ENDPOINT')
        if endpoint_url:
            self.dynamodb = boto3.resource('dynamodb', endpoint_url=endpoint_url, region_name=region)
            self.dynamodb_client = boto3.client('dynamodb', endpoint_url=endpoint_url, region_name=region)
        else:
            self.dynamodb = boto3.resource('dynamodb', region_name=region)
            self.dynamodb_client = boto3.client('dynamodb', region_name=region)

    def create_table(self, table_name='Users'):
        """
        Create a DynamoDB table
        
        Args:
            table_name (str): Name of the table to create
            
        Returns:
            bool: True if table created successfully, False otherwise
        """
        try:
            # Define table schema
            table = self.dynamodb.create_table(
                TableName=table_name,
                KeySchema=[
                    {
                        'AttributeName': 'user_id',
                        'KeyType': 'HASH'  # Partition key
                    },
                    {
                        'AttributeName': 'timestamp',
                        'KeyType': 'RANGE'  # Sort key
                    }
                ],
                AttributeDefinitions=[
                    {
                        'AttributeName': 'user_id',
                        'AttributeType': 'S'  # String
                    },
                    {
                        'AttributeName': 'timestamp',
                        'AttributeType': 'N'  # Number
                    }
                ],
                BillingMode='PAY_PER_REQUEST'  # On-demand billing
            )
            
            # Wait until the table exists
            table.meta.client.get_waiter('table_exists').wait(TableName=table_name)
            print(f"Table '{table_name}' created successfully!")
            return True
            
        except ClientError as e:
            if e.response['Error']['Code'] == 'ResourceInUseException':
                print(f"Table '{table_name}' already exists!")
                return True
            else:
                print(f"Error creating table: {e}")
                return False

    def write_to_dynamodb(self, table_name='Users', user_data=None):
        """
        Write data to DynamoDB table
        
        Args:
            table_name (str): Name of the table to write to
            user_data (dict): Data to write to the table
            
        Returns:
            bool: True if write successful, False otherwise
        """
        if user_data is None:
            user_data = {
                'user_id': 'user123',
                'timestamp': 1696204800,  # Unix timestamp
                'name': 'John Doe',
                'email': 'john.doe@example.com',
                'age': 30,
                'preferences': {
                    'theme': 'dark',
                    'notifications': True
                }
            }
        
        try:
            table = self.dynamodb.Table(table_name)
            
            # Put item into table
            response = table.put_item(Item=user_data)
            
            print(f"Successfully wrote data to table '{table_name}':")
            print(json.dumps(user_data, indent=2, default=str))
            return True
            
        except ClientError as e:
            print(f"Error writing to table: {e}")
            return False

    def read_from_dynamodb(self, table_name='Users', user_id='user123', timestamp=1696204800):
        """
        Read data from DynamoDB table
        
        Args:
            table_name (str): Name of the table to read from
            user_id (str): Partition key value
            timestamp (int): Sort key value
            
        Returns:
            dict: Item data if found, None otherwise
        """
        try:
            table = self.dynamodb.Table(table_name)
            
            response = table.get_item(
                Key={
                    'user_id': user_id,
                    'timestamp': timestamp
                }
            )
            
            if 'Item' in response:
                print(f"Found item in table '{table_name}':")
                print(json.dumps(response['Item'], indent=2, default=str))
                return response['Item']
            else:
                print(f"No item found with user_id='{user_id}' and timestamp='{timestamp}'")
                return None
                
        except ClientError as e:
            print(f"Error reading from table: {e}")
            return None

    def list_tables(self):
        """List all DynamoDB tables"""
        try:
            response = self.dynamodb_client.list_tables()
            tables = response['TableNames']
            print(f"DynamoDB tables: {tables}")
            return tables
        except ClientError as e:
            print(f"Error listing tables: {e}")
            return []


def main():
    """Main function to demonstrate DynamoDB operations"""
    print("=== DynamoDB Example ===\n")
    
    # Initialize DynamoDB manager
    db_manager = DynamoDBManager()
    
    # List existing tables
    print("1. Listing existing tables:")
    db_manager.list_tables()
    print()
    
    # Create table
    print("2. Creating table:")
    table_name = 'Users'
    if db_manager.create_table(table_name):
        print(f"Table '{table_name}' is ready!")
    print()
    
    # Write data to table
    print("3. Writing data to table:")
    sample_data = {
        'user_id': 'user456',
        'timestamp': 1696291200,
        'name': 'Jane Smith',
        'email': 'jane.smith@example.com',
        'age': 28,
        'city': 'San Francisco',
        'preferences': {
            'theme': 'light',
            'notifications': False,
            'language': 'en'
        }
    }
    db_manager.write_to_dynamodb(table_name, sample_data)
    print()
    
    # Read data from table
    print("4. Reading data from table:")
    db_manager.read_from_dynamodb(table_name, 'user456', 1696291200)
    print()
    
    print("=== Example completed ===")


if __name__ == "__main__":
    main()
