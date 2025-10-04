import boto3
import os
import time
import json
from dotenv import load_dotenv
from botocore.exceptions import ClientError
from concurrent.futures import ThreadPoolExecutor, as_completed
import random
from faker import Faker

# Load environment variables
load_dotenv()

fake = Faker()

class BulkDataLoader:
    def __init__(self):
        """Initialize DynamoDB client for bulk operations"""
        region = os.getenv('AWS_DEFAULT_REGION', 'us-east-1')
        
        endpoint_url = os.getenv('DYNAMODB_ENDPOINT')
        if endpoint_url:
            self.dynamodb = boto3.resource('dynamodb', endpoint_url=endpoint_url, region_name=region)
            self.dynamodb_client = boto3.client('dynamodb', endpoint_url=endpoint_url, region_name=region)
        else:
            self.dynamodb = boto3.resource('dynamodb', region_name=region)
            self.dynamodb_client = boto3.client('dynamodb', region_name=region)
        
        self.table_name = 'Users'

    def create_large_table(self):
        """Create a table optimized for larger datasets"""
        try:
            # Delete existing table if it exists
            try:
                table = self.dynamodb.Table(self.table_name)
                table.delete()
                print(f"Deleting existing table '{self.table_name}'...")
                table.meta.client.get_waiter('table_not_exists').wait(TableName=self.table_name)
                print("Table deleted successfully!")
            except ClientError:
                pass  # Table doesn't exist
            
            # Create new table with higher capacity for bulk operations
            table = self.dynamodb.create_table(
                TableName=self.table_name,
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
                        'AttributeType': 'S'
                    },
                    {
                        'AttributeName': 'timestamp',
                        'AttributeType': 'N'
                    },
                    {
                        'AttributeName': 'email',
                        'AttributeType': 'S'
                    },
                    {
                        'AttributeName': 'city',
                        'AttributeType': 'S'
                    }
                ],
                GlobalSecondaryIndexes=[
                    {
                        'IndexName': 'email-index',
                        'KeySchema': [
                            {
                                'AttributeName': 'email',
                                'KeyType': 'HASH'
                            }
                        ],
                        'Projection': {
                            'ProjectionType': 'ALL'
                        }
                    },
                    {
                        'IndexName': 'city-index',
                        'KeySchema': [
                            {
                                'AttributeName': 'city',
                                'KeyType': 'HASH'
                            }
                        ],
                        'Projection': {
                            'ProjectionType': 'ALL'
                        }
                    }
                ],
                BillingMode='PAY_PER_REQUEST'
            )
            
            # Wait until the table exists
            table.meta.client.get_waiter('table_exists').wait(TableName=self.table_name)
            print(f"Table '{self.table_name}' created successfully with GSIs!")
            return True
            
        except ClientError as e:
            print(f"Error creating table: {e}")
            return False

    def generate_user_data(self, user_index):
        """Generate realistic user data"""
        cities = [
            'New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix', 'Philadelphia',
            'San Antonio', 'San Diego', 'Dallas', 'San Jose', 'Austin', 'Jacksonville',
            'Fort Worth', 'Columbus', 'Charlotte', 'San Francisco', 'Indianapolis',
            'Seattle', 'Denver', 'Washington DC', 'Boston', 'El Paso', 'Nashville',
            'Detroit', 'Oklahoma City', 'Portland', 'Las Vegas', 'Memphis', 'Louisville',
            'Baltimore', 'Milwaukee', 'Albuquerque', 'Tucson', 'Fresno', 'Sacramento',
            'Mesa', 'Kansas City', 'Atlanta', 'Colorado Springs', 'Omaha', 'Raleigh',
            'Miami', 'Virginia Beach', 'Oakland', 'Minneapolis', 'Tulsa', 'Arlington',
            'Tampa', 'New Orleans', 'Wichita', 'Cleveland'
        ]
        
        companies = [
            'TechCorp', 'DataSystems', 'CloudFirst', 'InnovateLab', 'FutureTech',
            'SmartSolutions', 'DigitalWorks', 'CodeFactory', 'WebServices', 'AppDev'
        ]
        
        departments = [
            'Engineering', 'Marketing', 'Sales', 'HR', 'Finance', 'Operations',
            'Product', 'Design', 'Support', 'Legal'
        ]
        
        skills = [
            'Python', 'JavaScript', 'React', 'Node.js', 'AWS', 'Docker', 'Kubernetes',
            'SQL', 'MongoDB', 'Redis', 'GraphQL', 'TypeScript', 'Go', 'Rust',
            'Machine Learning', 'Data Analysis', 'DevOps', 'Cybersecurity'
        ]
        
        # Generate timestamps spread over the last year
        base_timestamp = int(time.time())
        timestamp_offset = random.randint(0, 365 * 24 * 3600)  # Random time in last year
        
        user_data = {
            'user_id': f'user_{str(user_index).zfill(6)}',
            'timestamp': base_timestamp - timestamp_offset,
            'name': fake.name(),
            'email': fake.email(),
            'age': random.randint(22, 65),
            'city': random.choice(cities),
            'company': random.choice(companies),
            'department': random.choice(departments),
            'salary': random.randint(40000, 200000),
            'phone': fake.phone_number(),
            'address': fake.address(),
            'bio': fake.text(max_nb_chars=200),
            'skills': random.sample(skills, random.randint(3, 8)),
            'preferences': {
                'theme': random.choice(['light', 'dark', 'auto']),
                'notifications': random.choice([True, False]),
                'language': random.choice(['en', 'es', 'fr', 'de', 'zh']),
                'timezone': fake.timezone()
            },
            'metadata': {
                'last_login': base_timestamp - random.randint(0, 30 * 24 * 3600),
                'account_created': base_timestamp - random.randint(30 * 24 * 3600, 365 * 24 * 3600),
                'login_count': random.randint(1, 1000),
                'is_premium': random.choice([True, False]),
                'subscription_type': random.choice(['free', 'basic', 'premium', 'enterprise'])
            }
        }
        
        return user_data

    def batch_write_users(self, start_index, batch_size):
        """Write a batch of users to DynamoDB"""
        table = self.dynamodb.Table(self.table_name)
        
        with table.batch_writer() as batch:
            for i in range(start_index, start_index + batch_size):
                user_data = self.generate_user_data(i)
                batch.put_item(Item=user_data)
        
        return batch_size

    def load_bulk_data(self, total_users=5000, batch_size=25, max_workers=10):
        """Load bulk data using parallel batch writes"""
        print(f"Loading {total_users} users into DynamoDB...")
        print(f"Using batch size: {batch_size}, workers: {max_workers}")
        
        start_time = time.time()
        users_written = 0
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            # Submit batch jobs
            futures = []
            for start_index in range(0, total_users, batch_size):
                current_batch_size = min(batch_size, total_users - start_index)
                future = executor.submit(self.batch_write_users, start_index, current_batch_size)
                futures.append(future)
            
            # Process completed batches
            for future in as_completed(futures):
                try:
                    batch_count = future.result()
                    users_written += batch_count
                    print(f"Progress: {users_written}/{total_users} users written ({(users_written/total_users)*100:.1f}%)")
                except Exception as e:
                    print(f"Batch failed: {e}")
        
        end_time = time.time()
        duration = end_time - start_time
        
        print(f"\n=== Bulk Load Complete ===")
        print(f"Total users written: {users_written}")
        print(f"Time taken: {duration:.2f} seconds")
        print(f"Average rate: {users_written/duration:.1f} users/second")
        
        return users_written

    def get_table_stats(self):
        """Get statistics about the table"""
        try:
            table = self.dynamodb.Table(self.table_name)
            table.reload()
            
            print(f"\n=== Table Statistics ===")
            print(f"Table name: {table.table_name}")
            print(f"Table status: {table.table_status}")
            print(f"Item count: {table.item_count}")
            print(f"Table size: {table.table_size_bytes} bytes")
            
            return table.item_count
        except ClientError as e:
            print(f"Error getting table stats: {e}")
            return 0

def main():
    """Main function to load bulk data"""
    print("=== DynamoDB Bulk Data Loader ===\n")
    
    loader = BulkDataLoader()
    
    # Create table
    print("1. Creating table with GSIs...")
    if not loader.create_large_table():
        print("Failed to create table!")
        return
    
    # Wait a bit for GSIs to be ready
    print("Waiting for GSIs to be ready...")
    time.sleep(10)
    
    # Load bulk data
    print("\n2. Loading bulk data...")
    total_users = int(input("Enter number of users to create (default 5000): ") or "5000")
    
    users_created = loader.load_bulk_data(total_users=total_users)
    
    # Show final stats
    print("\n3. Final table statistics:")
    loader.get_table_stats()
    
    print(f"\n🎉 Successfully loaded {users_created} users!")
    print("You can now run the web app and see the larger dataset in action.")

if __name__ == "__main__":
    main()
