# -*- coding: utf-8 -*-
from flask import Flask, render_template, request, jsonify, redirect, url_for, flash
import boto3
import os
from dotenv import load_dotenv
from botocore.exceptions import ClientError
import json
from datetime import datetime
import time
import redis
import hashlib

# Load environment variables
load_dotenv()

app = Flask(__name__)
app.secret_key = os.getenv('SECRET_KEY', 'your-secret-key-here')

# Redis configuration
try:
    redis_client = redis.Redis(
        host=os.getenv('REDIS_HOST', 'localhost'),
        port=int(os.getenv('REDIS_PORT', 6379)),
        db=int(os.getenv('REDIS_DB', 0)),
        password=os.getenv('REDIS_PASSWORD', None),
        decode_responses=True,
        socket_connect_timeout=5,
        socket_timeout=5
    )
    # Test Redis connection
    redis_client.ping()
    redis_available = True
    print("[OK] Redis connection successful")
except Exception as e:
    redis_client = None
    redis_available = False
    print(f"[ERROR] Redis not available: {e}")

class CacheManager:
    def __init__(self, redis_client):
        self.redis = redis_client
        self.default_ttl = 300  # 5 minutes
        
    def is_available(self):
        return self.redis is not None and redis_available
    
    def get_cache_key(self, prefix, *args):
        """Generate a readable cache key from prefix and arguments"""
        # Use readable keys instead of hashed ones for easier debugging
        key_data = prefix + ":" + ":".join(str(arg).replace(" ", "_") for arg in args)
        return key_data
    
    def get(self, key):
        """Get value from cache"""
        if not self.is_available():
            return None
        try:
            cached_data = self.redis.get(key)
            if cached_data:
                return json.loads(cached_data)
        except Exception as e:
            print(f"Cache get error: {e}")
        return None
    
    def set(self, key, value, ttl=None):
        """Set value in cache"""
        if not self.is_available():
            return False
        try:
            ttl = ttl or self.default_ttl
            return self.redis.setex(key, ttl, json.dumps(value, default=str))
        except Exception as e:
            print(f"Cache set error: {e}")
            return False
    
    def delete(self, key):
        """Delete key from cache"""
        if not self.is_available():
            return False
        try:
            return self.redis.delete(key)
        except Exception as e:
            print(f"Cache delete error: {e}")
            return False
    
    def clear_all(self):
        """Clear all cache"""
        if not self.is_available():
            return False
        try:
            return self.redis.flushdb()
        except Exception as e:
            print(f"Cache clear error: {e}")
            return False

# Initialize cache manager
cache = CacheManager(redis_client)

# Template filter for timestamp conversion
@app.template_filter('timestamp_to_date')
def timestamp_to_date(timestamp):
    """Convert Unix timestamp to readable date"""
    try:
        return datetime.fromtimestamp(int(timestamp)).strftime('%B %d, %Y at %I:%M %p')
    except (ValueError, TypeError):
        return 'Unknown'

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
        
        self.table_name = 'Users'

    def create_table_if_not_exists(self):
        """Create table if it doesn't exist - compatible with bulk loader table"""
        try:
            # Check if table exists and is active
            table = self.dynamodb.Table(self.table_name)
            table.reload()
            if table.table_status == 'ACTIVE':
                return True
        except ClientError:
            pass  # Table doesn't exist or error accessing it
        
        # Table doesn't exist or isn't active, create it
        try:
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
                        'AttributeType': 'S'  # String
                    },
                    {
                        'AttributeName': 'timestamp',
                        'AttributeType': 'N'  # Number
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

    def write_user_data(self, user_data):
        """Write user data to DynamoDB"""
        try:
            table = self.dynamodb.Table(self.table_name)
            
            # Add timestamp if not provided
            if 'timestamp' not in user_data:
                user_data['timestamp'] = int(time.time())
            
            response = table.put_item(Item=user_data)
            return True, "User data saved successfully!"
            
        except ClientError as e:
            return False, f"Error writing to table: {str(e)}"

    def get_all_users(self, limit=50, last_evaluated_key=None, use_cache=False):
        """Get users from the table with pagination and optional caching"""
        try:
            # Generate cache key
            cache_key = cache.get_cache_key('all_users', limit, last_evaluated_key or 'none')
            
            # Try cache first if enabled
            if use_cache and cache.is_available():
                cached_result = cache.get(cache_key)
                if cached_result:
                    print(f"[CACHE HIT] all_users (key: {cache_key})")
                    return cached_result.get('items', []), cached_result.get('last_key')
                print(f"[CACHE MISS] all_users (key: {cache_key})")
            
            table = self.dynamodb.Table(self.table_name)
            
            scan_kwargs = {
                'Limit': limit
            }
            
            if last_evaluated_key:
                scan_kwargs['ExclusiveStartKey'] = last_evaluated_key
            
            response = table.scan(**scan_kwargs)
            items = response.get('Items', [])
            last_key = response.get('LastEvaluatedKey')
            
            # Cache the result if caching is enabled
            if use_cache and cache.is_available():
                cache_data = {
                    'items': items,
                    'last_key': last_key
                }
                cache.set(cache_key, cache_data, ttl=180)  # 3 minutes TTL
                print(f"[CACHED] all_users result (key: {cache_key})")
            
            return items, last_key
        except ClientError as e:
            print(f"Error scanning table: {e}")
            return [], None

    def search_users_by_city(self, city, limit=50, use_cache=False):
        """Search users by city using GSI or scan fallback with optional caching"""
        try:
            # Generate cache key
            cache_key = cache.get_cache_key('city_users', city, limit)
            
            # Try cache first if enabled
            if use_cache and cache.is_available():
                cached_result = cache.get(cache_key)
                if cached_result:
                    print(f"[CACHE HIT] city '{city}' (key: {cache_key})")
                    return cached_result
                print(f"[CACHE MISS] city '{city}' (key: {cache_key})")
            
            table = self.dynamodb.Table(self.table_name)
            
            print(f"Searching for users in city: '{city}' with limit: {limit}")
            
            items = []
            # First try using GSI
            try:
                response = table.query(
                    IndexName='city-index',
                    KeyConditionExpression='city = :city',
                    ExpressionAttributeValues={':city': city},
                    Limit=limit
                )
                items = response.get('Items', [])
                print(f"GSI query returned {len(items)} items")
            except ClientError as gsi_error:
                print(f"GSI query failed ({gsi_error.response['Error']['Code']}), falling back to scan")
                
                # Fallback to scan with filter - get more results with pagination
                all_items = []
                response = table.scan(
                    FilterExpression='city = :city',
                    ExpressionAttributeValues={':city': city}
                )
                all_items.extend(response.get('Items', []))
                
                # Handle pagination for scan
                while 'LastEvaluatedKey' in response and len(all_items) < limit:
                    response = table.scan(
                        FilterExpression='city = :city',
                        ExpressionAttributeValues={':city': city},
                        ExclusiveStartKey=response['LastEvaluatedKey']
                    )
                    all_items.extend(response.get('Items', []))
                
                # Limit results
                items = all_items[:limit]
                print(f"Scan with filter returned {len(items)} items")
            
            # Cache the result if caching is enabled
            if use_cache and cache.is_available():
                cache.set(cache_key, items, ttl=300)  # 5 minutes TTL
                print(f"[CACHED] city search result (key: {cache_key})")
            
            return items
                
        except ClientError as e:
            print(f"Error searching by city: {e}")
            return []

    def get_all_cities(self, use_cache=False):
        """Get list of all unique cities with optional caching"""
        try:
            # Generate cache key
            cache_key = cache.get_cache_key('all_cities')
            
            # Try cache first if enabled
            if use_cache and cache.is_available():
                cached_result = cache.get(cache_key)
                if cached_result:
                    print(f"[CACHE HIT] all_cities")
                    return cached_result
                print(f"[CACHE MISS] all_cities")
            
            table = self.dynamodb.Table(self.table_name)
            
            # Scan table to get all cities
            cities = set()
            response = table.scan(
                ProjectionExpression='city',
                FilterExpression='attribute_exists(city)'
            )
            
            for item in response.get('Items', []):
                if 'city' in item and item['city']:
                    cities.add(item['city'])
            
            # Handle pagination
            while 'LastEvaluatedKey' in response:
                response = table.scan(
                    ProjectionExpression='city',
                    FilterExpression='attribute_exists(city)',
                    ExclusiveStartKey=response['LastEvaluatedKey']
                )
                for item in response.get('Items', []):
                    if 'city' in item and item['city']:
                        cities.add(item['city'])
            
            cities_list = sorted(list(cities))
            
            # Cache the result if caching is enabled
            if use_cache and cache.is_available():
                cache.set(cache_key, cities_list, ttl=600)  # 10 minutes TTL
                print(f"[CACHED] cities list")
            
            return cities_list
        except ClientError as e:
            print(f"Error getting cities: {e}")
            return []

    def get_table_item_count(self, use_scan=False):
        """Get item count - either from table metadata or actual scan"""
        try:
            table = self.dynamodb.Table(self.table_name)
            
            if use_scan:
                # Do actual scan for real-time count (slower but accurate)
                response = table.scan(Select='COUNT')
                return response.get('Count', 0)
            else:
                # Use table metadata (faster but may be outdated)
                table.reload()
                return table.item_count or 0
        except Exception as e:
            print(f"Error getting item count: {e}")
            return 0

    def get_user_by_id_and_timestamp(self, user_id, timestamp):
        """Get a specific user by ID and timestamp"""
        try:
            table = self.dynamodb.Table(self.table_name)
            response = table.get_item(
                Key={
                    'user_id': user_id,
                    'timestamp': int(timestamp)
                }
            )
            return response.get('Item')
        except ClientError as e:
            print(f"Error getting item: {e}")
            return None

# Initialize DynamoDB manager
db_manager = DynamoDBManager()

@app.route('/')
def index():
    """Home page with form to add users and table of existing users"""
    # Ensure table exists
    if not db_manager.create_table_if_not_exists():
        flash('Error: Could not create or access DynamoDB table', 'error')
        return render_template('error.html')
    
    # Get search parameters
    city_filter = request.args.get('city', '').strip()
    page = int(request.args.get('page', 1))
    per_page = 20
    
    # Get caching parameter
    use_caching = request.args.get('cache', '').lower() == 'true'
    
    if city_filter:
        # For city searches, use a higher limit since we're filtering
        city_search_limit = 100  # Much higher limit for city searches
        users = db_manager.search_users_by_city(city_filter, limit=city_search_limit, 
                                               use_cache=use_caching)
        last_evaluated_key = None
        total_count = len(users)
        print(f"City filter '{city_filter}' returned {len(users)} users")  # Debug log
    else:
        users, last_evaluated_key = db_manager.get_all_users(limit=per_page, 
                                                            use_cache=use_caching)
        total_count = db_manager.get_table_item_count(use_scan=True)
    
    # Sort users by timestamp (newest first)
    users.sort(key=lambda x: x.get('timestamp', 0), reverse=True)
    
    # Get all cities for filter dropdown (from entire table, not just current page)
    all_cities = db_manager.get_all_cities(use_cache=use_caching)
    
    return render_template('index.html', 
                         users=users, 
                         total_count=total_count,
                         city_filter=city_filter,
                         cities=all_cities,
                         has_more=last_evaluated_key is not None)

@app.route('/add_user', methods=['POST'])
def add_user():
    """Add a new user to DynamoDB"""
    try:
        user_data = {
            'user_id': request.form.get('user_id'),
            'name': request.form.get('name'),
            'email': request.form.get('email'),
            'age': int(request.form.get('age', 0)),
            'city': request.form.get('city', ''),
            'timestamp': int(time.time())
        }
        
        # Add preferences if provided
        theme = request.form.get('theme')
        notifications = request.form.get('notifications') == 'on'
        
        if theme or notifications:
            user_data['preferences'] = {
                'theme': theme,
                'notifications': notifications
            }
        
        success, message = db_manager.write_user_data(user_data)
        
        if success:
            flash(message, 'success')
        else:
            flash(message, 'error')
            
    except Exception as e:
        flash(f'Error adding user: {str(e)}', 'error')
    
    return redirect(url_for('index'))

@app.route('/user/<user_id>/<timestamp>')
def get_user_detail(user_id, timestamp):
    """Get detailed view of a specific user"""
    user = db_manager.get_user_by_id_and_timestamp(user_id, timestamp)
    
    if not user:
        flash('User not found', 'error')
        return redirect(url_for('index'))
    
    return render_template('user_detail.html', user=user)

@app.route('/api/user/<user_id>/<timestamp>')
def api_get_user(user_id, timestamp):
    """API endpoint to get user data as JSON"""
    user = db_manager.get_user_by_id_and_timestamp(user_id, timestamp)
    
    if user:
        return jsonify(user)
    else:
        return jsonify({'error': 'User not found'}), 404

@app.route('/demo_data')
def add_demo_data():
    """Add sample demo data for testing"""
    import random
    
    demo_users = [
        {
            'user_id': f'demo_{random.randint(1000, 9999)}',
            'name': 'Alice Johnson',
            'email': 'alice.johnson@example.com',
            'age': 28,
            'city': 'San Francisco',
            'preferences': {'theme': 'dark', 'notifications': True}
        },
        {
            'user_id': f'demo_{random.randint(1000, 9999)}',
            'name': 'Bob Smith',
            'email': 'bob.smith@example.com',
            'age': 35,
            'city': 'New York',
            'preferences': {'theme': 'light', 'notifications': False}
        },
        {
            'user_id': f'demo_{random.randint(1000, 9999)}',
            'name': 'Carol Davis',
            'email': 'carol.davis@example.com',
            'age': 42,
            'city': 'Chicago',
            'preferences': {'theme': 'dark', 'notifications': True}
        }
    ]
    
    success_count = 0
    for user_data in demo_users:
        success, message = db_manager.write_user_data(user_data)
        if success:
            success_count += 1
    
    flash(f'Added {success_count} demo users successfully!', 'success')
    return redirect(url_for('index'))

@app.route('/load_bulk_data')
def load_bulk_data():
    """Show bulk data loading interface"""
    # Get current table stats
    current_count = 0
    table_exists = False
    
    try:
        table = db_manager.dynamodb.Table(db_manager.table_name)
        table.reload()
        table_exists = table.table_status == 'ACTIVE'
        
        # Try to get real-time count with a quick scan
        if table_exists:
            current_count = db_manager.get_table_item_count(use_scan=True)
    except Exception as e:
        print(f"Error getting table stats: {e}")
    
    return render_template('bulk_loader.html', 
                         current_count=current_count, 
                         table_exists=table_exists)

@app.route('/api/load_bulk_data', methods=['POST'])
def api_load_bulk_data():
    """Actually load bulk data via API"""
    import random
    from datetime import datetime, timedelta
    
    try:
        # Get the number of users to create
        data = request.get_json()
        num_users = int(data.get('count', 1000))
        
        if num_users > 10000:
            return jsonify({'error': 'Maximum 10,000 users allowed'}), 400
        
        # Ensure table exists
        if not db_manager.create_table_if_not_exists():
            return jsonify({'error': 'Could not create table'}), 500
        
        # Generate and insert real data
        cities = ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix', 'Philadelphia',
                 'San Antonio', 'San Diego', 'Dallas', 'San Jose', 'Austin', 'Jacksonville',
                 'Seattle', 'Denver', 'Boston', 'Nashville', 'Detroit', 'Portland', 'Las Vegas']
        
        companies = ['TechCorp', 'DataSystems', 'CloudFirst', 'InnovateLab', 'FutureTech',
                    'SmartSolutions', 'DigitalWorks', 'CodeFactory', 'WebServices', 'AppDev']
        
        first_names = ['James', 'Mary', 'John', 'Patricia', 'Robert', 'Jennifer', 'Michael', 'Linda',
                      'William', 'Elizabeth', 'David', 'Barbara', 'Richard', 'Susan', 'Joseph', 'Jessica',
                      'Thomas', 'Sarah', 'Christopher', 'Karen', 'Charles', 'Nancy', 'Daniel', 'Lisa']
        
        last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis',
                     'Rodriguez', 'Martinez', 'Hernandez', 'Lopez', 'Gonzalez', 'Wilson', 'Anderson',
                     'Thomas', 'Taylor', 'Moore', 'Jackson', 'Martin', 'Lee', 'Perez', 'Thompson']
        
        users_created = 0
        batch_size = 25
        
        # Process in batches
        table = db_manager.dynamodb.Table(db_manager.table_name)
        
        for batch_start in range(0, num_users, batch_size):
            batch_end = min(batch_start + batch_size, num_users)
            
            with table.batch_writer() as batch:
                for i in range(batch_start, batch_end):
                    first_name = random.choice(first_names)
                    last_name = random.choice(last_names)
                    
                    # Generate timestamp (spread over last year)
                    base_time = datetime.now()
                    random_days = random.randint(0, 365)
                    timestamp = int((base_time - timedelta(days=random_days)).timestamp())
                    
                    user_data = {
                        'user_id': f'bulk_user_{str(i+1).zfill(6)}',
                        'timestamp': timestamp,
                        'name': f'{first_name} {last_name}',
                        'email': f'{first_name.lower()}.{last_name.lower()}{random.randint(1,999)}@example.com',
                        'age': random.randint(22, 65),
                        'city': random.choice(cities),
                        'company': random.choice(companies),
                        'salary': random.randint(40000, 150000),
                        'phone': f'({random.randint(200,999)}) {random.randint(200,999)}-{random.randint(1000,9999)}',
                        'preferences': {
                            'theme': random.choice(['light', 'dark', 'auto']),
                            'notifications': random.choice([True, False]),
                            'language': random.choice(['en', 'es', 'fr', 'de'])
                        },
                        'metadata': {
                            'last_login': timestamp - random.randint(0, 30 * 24 * 3600),
                            'is_premium': random.choice([True, False]),
                            'subscription_type': random.choice(['free', 'basic', 'premium'])
                        }
                    }
                    
                    batch.put_item(Item=user_data)
                    users_created += 1
            
            # Return progress update
            progress = (users_created / num_users) * 100
            if batch_end < num_users:
                # Still processing
                yield f"data: {json.dumps({'progress': progress, 'users_created': users_created, 'total': num_users})}\n\n"
        
        # Final response
        yield f"data: {json.dumps({'progress': 100, 'users_created': users_created, 'total': num_users, 'complete': True})}\n\n"
        
    except Exception as e:
        yield f"data: {json.dumps({'error': str(e)})}\n\n"

@app.route('/api/load_bulk_data_simple', methods=['POST'])
def api_load_bulk_data_simple():
    """Simple bulk data loading endpoint"""
    import random
    from datetime import datetime, timedelta
    
    try:
        # Get the number of users to create
        data = request.get_json() or {}
        num_users = int(data.get('count', 1000))
        
        if num_users > 10000:
            return jsonify({'success': False, 'error': 'Maximum 10,000 users allowed'}), 400
        
        # Check if table exists (don't create automatically)
        try:
            table = db_manager.dynamodb.Table(db_manager.table_name)
            table.reload()
            if table.table_status != 'ACTIVE':
                return jsonify({'success': False, 'error': 'Table exists but is not active. Please wait or recreate the table.'}), 400
        except:
            return jsonify({'success': False, 'error': 'Table does not exist. Please create the table first using the "Create/Reset Table" button.'}), 400
        
        # Generate and insert real data
        cities = ['New York', 'Los Angeles', 'Chicago', 'Houston', 'Phoenix', 'Philadelphia',
                 'San Antonio', 'San Diego', 'Dallas', 'San Jose', 'Austin', 'Jacksonville',
                 'Seattle', 'Denver', 'Boston', 'Nashville', 'Detroit', 'Portland', 'Las Vegas']
        
        first_names = ['James', 'Mary', 'John', 'Patricia', 'Robert', 'Jennifer', 'Michael', 'Linda',
                      'William', 'Elizabeth', 'David', 'Barbara', 'Richard', 'Susan', 'Joseph', 'Jessica']
        
        last_names = ['Smith', 'Johnson', 'Williams', 'Brown', 'Jones', 'Garcia', 'Miller', 'Davis',
                     'Rodriguez', 'Martinez', 'Hernandez', 'Lopez', 'Wilson', 'Anderson', 'Thomas']
        
        users_created = 0
        batch_size = 25
        
        # Process in batches
        table = db_manager.dynamodb.Table(db_manager.table_name)
        
        for batch_start in range(0, num_users, batch_size):
            batch_end = min(batch_start + batch_size, num_users)
            
            with table.batch_writer() as batch:
                for i in range(batch_start, batch_end):
                    first_name = random.choice(first_names)
                    last_name = random.choice(last_names)
                    
                    # Generate timestamp (spread over last year)
                    base_time = datetime.now()
                    random_days = random.randint(0, 365)
                    timestamp = int((base_time - timedelta(days=random_days)).timestamp())
                    
                    user_data = {
                        'user_id': f'bulk_user_{str(i+1).zfill(6)}',
                        'timestamp': timestamp,
                        'name': f'{first_name} {last_name}',
                        'email': f'{first_name.lower()}.{last_name.lower()}{random.randint(1,999)}@example.com',
                        'age': random.randint(22, 65),
                        'city': random.choice(cities),
                        'phone': f'({random.randint(200,999)}) {random.randint(200,999)}-{random.randint(1000,9999)}',
                        'preferences': {
                            'theme': random.choice(['light', 'dark']),
                            'notifications': random.choice([True, False])
                        }
                    }
                    
                    batch.put_item(Item=user_data)
                    users_created += 1
        
        return jsonify({
            'success': True,
            'users_created': users_created,
            'message': f'Successfully created {users_created} users in DynamoDB'
        })
        
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/recreate_table', methods=['POST'])
def api_recreate_table():
    """Recreate the DynamoDB table (deletes existing data)"""
    try:
        table_name = db_manager.table_name
        
        # Try to delete existing table
        try:
            table = db_manager.dynamodb.Table(table_name)
            table.delete()
            # Wait for table to be deleted
            table.meta.client.get_waiter('table_not_exists').wait(TableName=table_name)
        except:
            pass  # Table might not exist
        
        # Create new table
        success = db_manager.create_table_if_not_exists()
        
        if success:
            return jsonify({
                'success': True,
                'message': f'Table "{table_name}" recreated successfully with GSIs'
            })
        else:
            return jsonify({
                'success': False,
                'error': 'Failed to create table'
            }), 500
            
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/table_stats')
def api_table_stats():
    """Get current table statistics"""
    try:
        table = db_manager.dynamodb.Table(db_manager.table_name)
        table.reload()
        
        # Get real-time count using scan
        real_count = db_manager.get_table_item_count(use_scan=True)
        
        return jsonify({
            'success': True,
            'table_name': table.table_name,
            'table_status': table.table_status,
            'item_count': real_count,
            'metadata_count': table.item_count or 0,
            'table_size_bytes': table.table_size_bytes or 0,
            'exists': True
        })
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e),
            'exists': False,
            'item_count': 0
        })

@app.route('/debug')
def debug_table():
    """Debug route to check table status and sample data"""
    try:
        table = db_manager.dynamodb.Table(db_manager.table_name)
        table.reload()
        
        # Get table info
        table_info = {
            'table_name': table.table_name,
            'table_status': table.table_status,
            'item_count': table.item_count,
            'table_size_bytes': table.table_size_bytes,
        }
        
        # Try to get some sample items
        try:
            response = table.scan(Limit=5)
            sample_items = response.get('Items', [])
        except Exception as e:
            sample_items = f"Error scanning: {str(e)}"
        
        # Check if GSIs exist
        gsi_info = []
        if hasattr(table, 'global_secondary_indexes') and table.global_secondary_indexes:
            for gsi in table.global_secondary_indexes:
                gsi_info.append({
                    'name': gsi['IndexName'],
                    'status': gsi['IndexStatus']
                })
        
        debug_data = {
            'table_info': table_info,
            'sample_items': sample_items,
            'gsi_info': gsi_info,
            'total_items_from_scan': len(sample_items) if isinstance(sample_items, list) else 0
        }
        
        return render_template('debug.html', debug_data=debug_data)
        
    except Exception as e:
        return render_template('debug.html', debug_data={'error': str(e)})

@app.route('/api/debug')
def api_debug():
    """API endpoint for debug info"""
    try:
        table = db_manager.dynamodb.Table(db_manager.table_name)
        table.reload()
        
        # Quick scan to check if data exists
        response = table.scan(Limit=10)
        items = response.get('Items', [])
        
        return jsonify({
            'table_exists': True,
            'item_count': table.item_count,
            'sample_count': len(items),
            'sample_items': items[:3] if items else [],
            'last_evaluated_key': response.get('LastEvaluatedKey')
        })
    except Exception as e:
        return jsonify({'error': str(e)})

@app.route('/api/quick_test')
def api_quick_test():
    """Quick test to see what's actually in the table"""
    try:
        table = db_manager.dynamodb.Table(db_manager.table_name)
        
        # Try different methods to count items
        results = {}
        
        # Method 1: Table metadata
        table.reload()
        results['metadata_count'] = table.item_count or 0
        results['table_status'] = table.table_status
        
        # Method 2: Scan with count only
        scan_response = table.scan(Select='COUNT', Limit=1000)
        results['scan_count'] = scan_response.get('Count', 0)
        results['scanned_count'] = scan_response.get('ScannedCount', 0)
        
        # Method 3: Actually get a few items
        items_response = table.scan(Limit=5)
        sample_items = items_response.get('Items', [])
        results['sample_items_found'] = len(sample_items)
        results['sample_user_ids'] = [item.get('user_id', 'no_id') for item in sample_items[:3]]
        
        # Method 4: Check table exists
        results['table_exists'] = True
        
        return jsonify({
            'success': True,
            'results': results
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e),
            'results': {'table_exists': False}
        })

@app.route('/api/test_city_filter/<city>')
def api_test_city_filter(city):
    """Test city filtering with detailed results"""
    try:
        # Test city search with higher limit
        users = db_manager.search_users_by_city(city, limit=100, use_cache=False)
        
        # Get all cities
        all_cities = db_manager.get_all_cities()
        
        # Count users by city using scan
        table = db_manager.dynamodb.Table(db_manager.table_name)
        city_count_response = table.scan(
            FilterExpression='city = :city',
            ExpressionAttributeValues={':city': city},
            Select='COUNT'
        )
        actual_count = city_count_response.get('Count', 0)
        
        return jsonify({
            'success': True,
            'city_searched': city,
            'users_found': len(users),
            'actual_city_count': actual_count,
            'sample_users': [{'user_id': u.get('user_id'), 'name': u.get('name'), 'city': u.get('city')} for u in users[:5]],
            'all_cities': all_cities[:10],  # First 10 cities
            'total_cities': len(all_cities),
            'search_limit_used': 100
        })
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e)
        })

@app.route('/api/cache/status')
def api_cache_status():
    """Get cache status and statistics"""
    try:
        if not cache.is_available():
            return jsonify({
                'success': False,
                'available': False,
                'message': 'Redis cache not available'
            })
        
        # Get Redis info
        info = redis_client.info()
        stats = {
            'available': True,
            'connected_clients': info.get('connected_clients', 0),
            'used_memory_human': info.get('used_memory_human', '0B'),
            'keyspace_hits': info.get('keyspace_hits', 0),
            'keyspace_misses': info.get('keyspace_misses', 0),
            'total_commands_processed': info.get('total_commands_processed', 0)
        }
        
        # Calculate hit rate
        hits = stats['keyspace_hits']
        misses = stats['keyspace_misses']
        if hits + misses > 0:
            stats['hit_rate'] = round((hits / (hits + misses)) * 100, 2)
        else:
            stats['hit_rate'] = 0
            
        return jsonify({
            'success': True,
            'stats': stats
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e)
        })

@app.route('/api/cache/clear', methods=['POST'])
def api_cache_clear():
    """Clear all cache"""
    try:
        if not cache.is_available():
            return jsonify({
                'success': False,
                'message': 'Redis cache not available'
            })
        
        result = cache.clear_all()
        return jsonify({
            'success': result,
            'message': 'Cache cleared successfully' if result else 'Failed to clear cache'
        })
        
    except Exception as e:
        return jsonify({
            'success': False,
            'error': str(e)
        })

if __name__ == '__main__':
    app.run(debug=True, host='0.0.0.0', port=5000)
