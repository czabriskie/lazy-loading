# DynamoDB Web App

A Flask web application for interacting with Amazon DynamoDB. Add users through a form and click on user records to view detailed information.

## Features

- 📝 **Add Users**: Web form to add new users to DynamoDB
- 📋 **View Users**: Table showing all users with basic info
- 🔍 **User Details**: Click on any user to see complete record details
- ⚡ **Redis Caching**: Toggle caching on/off to see performance differences
- 🎛️ **Performance Controls**: Compare cached vs non-cached performance
- 🏙️ **City Filtering**: Filter users by city with GSI support
- 📊 **Cache Analytics**: View hit rates and cache statistics
- 🌐 **API Access**: REST API endpoints for programmatic access
- 🎨 **Modern UI**: Bootstrap-based responsive design

## Setup

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

2. **Install and start Redis (for caching):**
   ```bash
   # Ubuntu/Debian
   sudo apt install redis-server
   sudo systemctl start redis-server
   
   # macOS
   brew install redis
   brew services start redis
   
   # Docker
   docker run -d -p 6379:6379 redis:alpine
   ```

3. **Configure AWS credentials (choose one):**
   - **AWS SSO**: `aws sso login` (recommended)
   - **AWS CLI**: `aws configure`
   - **Environment variables**: Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in `.env`
   - **IAM roles**: Automatic if running on EC2

4. **Configure the app:**
   - Update `SECRET_KEY` in `.env` for production use
   - Optionally set `AWS_DEFAULT_REGION` in `.env`
   - Configure Redis connection in `.env` (defaults to localhost:6379)

5. **For local testing (optional):**
   - Install DynamoDB Local
   - Start it on port 8000
   - Set `DYNAMODB_ENDPOINT=http://localhost:8000` in `.env`

## Usage

### Run the web app:
```bash
python app.py
```

Then open your browser to `http://localhost:5000`

### Run the CLI example:
```bash
python dynamodb_example.py
```

## What the code does:

1. **Creates a table** called 'Users' with:
   - Partition key: `user_id` (String)
   - Sort key: `timestamp` (Number)
   - Pay-per-request billing mode

2. **Writes data** to the table with sample user information

3. **Reads data** back from the table

## Key Features:

- **Table Creation**: Creates a table with composite primary key
- **Write Operations**: Demonstrates putting items into DynamoDB
- **Read Operations**: Shows how to retrieve items by key
- **Error Handling**: Includes proper exception handling
- **Environment Configuration**: Uses environment variables for AWS credentials

## Table Schema:

```
Users Table:
- user_id (String, Partition Key)
- timestamp (Number, Sort Key)
- name (String)
- email (String)
- age (Number)
- preferences (Map)
```

## AWS Permissions Required:

Your AWS user/role needs the following DynamoDB permissions:
- `dynamodb:CreateTable`
- `dynamodb:PutItem`
- `dynamodb:GetItem`
- `dynamodb:ListTables`

Some nonsense
