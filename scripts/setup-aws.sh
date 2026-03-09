#!/bin/bash
# ═══════════════════════════════════════════════════════════════════════════════
# IoT Alert Engine — AWS Infrastructure Setup Script
# Author: Chintala Mahindra
# Run this ONCE to provision all AWS resources for the project
# ═══════════════════════════════════════════════════════════════════════════════

set -e  # Exit on any error

# ── CONFIG — Edit these ────────────────────────────────────────────────────────
AWS_REGION="ap-south-1"          # Mumbai (closest to Hyderabad, cost-efficient)
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
EMAIL_FOR_ALERTS="chintalamahindra163@gmail.com"
PROJECT="iot-alert-engine"

echo "═══════════════════════════════════════════════"
echo "  IoT Alert Engine — AWS Setup"
echo "  Account: $AWS_ACCOUNT_ID"
echo "  Region:  $AWS_REGION"
echo "═══════════════════════════════════════════════"

# ── STEP 1: Configure AWS CLI ──────────────────────────────────────────────────
echo ""
echo "[ STEP 1 ] Checking AWS CLI..."
if ! command -v aws &> /dev/null; then
    echo "ERROR: AWS CLI not installed."
    echo "Install: https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html"
    exit 1
fi

echo "AWS CLI found. Configuring..."
aws configure set region $AWS_REGION
echo "✅ AWS CLI configured for region: $AWS_REGION"

# ── STEP 2: Create DynamoDB Table ─────────────────────────────────────────────
echo ""
echo "[ STEP 2 ] Creating DynamoDB table..."
TABLE_EXISTS=$(aws dynamodb list-tables --query "TableNames[?@=='iot-sensor-events']" --output text 2>/dev/null)

if [ -z "$TABLE_EXISTS" ]; then
    aws dynamodb create-table \
        --table-name iot-sensor-events \
        --attribute-definitions \
            AttributeName=deviceId,AttributeType=S \
            AttributeName=timestamp,AttributeType=S \
            AttributeName=status,AttributeType=S \
            AttributeName=sensorType,AttributeType=S \
        --key-schema \
            AttributeName=deviceId,KeyType=HASH \
            AttributeName=timestamp,KeyType=RANGE \
        --global-secondary-indexes \
            '[
                {
                    "IndexName": "status-index",
                    "KeySchema": [{"AttributeName":"status","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],
                    "Projection": {"ProjectionType":"ALL"}
                },
                {
                    "IndexName": "sensorType-index",
                    "KeySchema": [{"AttributeName":"sensorType","KeyType":"HASH"},{"AttributeName":"timestamp","KeyType":"RANGE"}],
                    "Projection": {"ProjectionType":"ALL"}
                }
            ]' \
        --billing-mode PAY_PER_REQUEST \
        --region $AWS_REGION \
        --tags Key=Project,Value=$PROJECT
    echo "✅ DynamoDB table 'iot-sensor-events' created"
else
    echo "✅ DynamoDB table already exists — skipping"
fi

# ── STEP 3: Create SNS Topic ──────────────────────────────────────────────────
echo ""
echo "[ STEP 3 ] Creating SNS Topic..."
SNS_TOPIC_ARN=$(aws sns create-topic \
    --name iot-alerts \
    --region $AWS_REGION \
    --tags Key=Project,Value=$PROJECT \
    --query TopicArn --output text)
echo "✅ SNS Topic: $SNS_TOPIC_ARN"

# Subscribe email for alert notifications
aws sns subscribe \
    --topic-arn $SNS_TOPIC_ARN \
    --protocol email \
    --notification-endpoint $EMAIL_FOR_ALERTS \
    --region $AWS_REGION > /dev/null

echo "📧 Subscription email sent to $EMAIL_FOR_ALERTS — CONFIRM it in your inbox!"

# ── STEP 4: Create SQS FIFO Queue + DLQ ──────────────────────────────────────
echo ""
echo "[ STEP 4 ] Creating SQS FIFO Queue..."

# Dead-letter queue first
DLQ_URL=$(aws sqs create-queue \
    --queue-name iot-events-dlq.fifo \
    --attributes FifoQueue=true,ContentBasedDeduplication=true \
    --region $AWS_REGION \
    --tags Project=$PROJECT \
    --query QueueUrl --output text)
echo "✅ DLQ: $DLQ_URL"

DLQ_ARN=$(aws sqs get-queue-attributes \
    --queue-url $DLQ_URL \
    --attribute-names QueueArn \
    --query Attributes.QueueArn --output text)

# Main FIFO queue with redrive to DLQ
MAIN_QUEUE_URL=$(aws sqs create-queue \
    --queue-name iot-events.fifo \
    --attributes "{
        \"FifoQueue\": \"true\",
        \"ContentBasedDeduplication\": \"true\",
        \"VisibilityTimeout\": \"30\",
        \"MessageRetentionPeriod\": \"86400\",
        \"RedrivePolicy\": \"{\\\"deadLetterTargetArn\\\":\\\"$DLQ_ARN\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"
    }" \
    --region $AWS_REGION \
    --query QueueUrl --output text)
echo "✅ Main SQS Queue: $MAIN_QUEUE_URL"

# ── STEP 5: Create IAM Role for Lambda ────────────────────────────────────────
echo ""
echo "[ STEP 5 ] Creating IAM Role for Lambda..."

TRUST_POLICY='{
    "Version": "2012-10-17",
    "Statement": [{
        "Effect": "Allow",
        "Principal": {"Service": "lambda.amazonaws.com"},
        "Action": "sts:AssumeRole"
    }]
}'

aws iam create-role \
    --role-name iot-lambda-role \
    --assume-role-policy-document "$TRUST_POLICY" \
    --region $AWS_REGION > /dev/null 2>&1 || echo "Role already exists"

# Attach policies
aws iam attach-role-policy \
    --role-name iot-lambda-role \
    --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam attach-role-policy \
    --role-name iot-lambda-role \
    --policy-arn arn:aws:iam::aws:policy/AmazonDynamoDBFullAccess
aws iam attach-role-policy \
    --role-name iot-lambda-role \
    --policy-arn arn:aws:iam::aws:policy/AmazonSNSFullAccess
aws iam attach-role-policy \
    --role-name iot-lambda-role \
    --policy-arn arn:aws:iam::aws:policy/AmazonSQSFullAccess

LAMBDA_ROLE_ARN="arn:aws:iam::${AWS_ACCOUNT_ID}:role/iot-lambda-role"
echo "✅ Lambda IAM Role: $LAMBDA_ROLE_ARN"
echo "   Waiting 10s for IAM propagation..."
sleep 10

# ── STEP 6: Deploy Lambda Function ────────────────────────────────────────────
echo ""
echo "[ STEP 6 ] Deploying Lambda Function..."

if [ -f "target/iot-alert-engine-1.0.0.jar" ]; then
    aws lambda create-function \
        --function-name iot-sensor-ingest \
        --runtime java17 \
        --role $LAMBDA_ROLE_ARN \
        --handler com.mahindra.iot.lambda.SensorIngestLambdaHandler::handleRequest \
        --zip-file fileb://target/iot-alert-engine-1.0.0.jar \
        --timeout 30 \
        --memory-size 512 \
        --environment "Variables={
            AWS_REGION=$AWS_REGION,
            SNS_TOPIC_ARN=$SNS_TOPIC_ARN,
            SQS_QUEUE_URL=$MAIN_QUEUE_URL
        }" \
        --region $AWS_REGION \
        --tags Project=$PROJECT 2>/dev/null || \
    aws lambda update-function-code \
        --function-name iot-sensor-ingest \
        --zip-file fileb://target/iot-alert-engine-1.0.0.jar \
        --region $AWS_REGION
    echo "✅ Lambda function 'iot-sensor-ingest' deployed"
else
    echo "⚠️  JAR not found. Run: mvn clean package -DskipTests first, then re-run this script"
fi

# ── STEP 7: Create API Gateway ────────────────────────────────────────────────
echo ""
echo "[ STEP 7 ] Creating API Gateway..."

API_ID=$(aws apigateway create-rest-api \
    --name "iot-alert-engine-api" \
    --description "IoT Alert Engine REST API" \
    --region $AWS_REGION \
    --tags Project=$PROJECT \
    --query id --output text)

ROOT_RESOURCE=$(aws apigateway get-resources \
    --rest-api-id $API_ID \
    --region $AWS_REGION \
    --query 'items[0].id' --output text)

# Create /sensor resource
SENSOR_RESOURCE=$(aws apigateway create-resource \
    --rest-api-id $API_ID \
    --parent-id $ROOT_RESOURCE \
    --path-part sensor \
    --region $AWS_REGION \
    --query id --output text)

# Create /sensor/ingest resource
INGEST_RESOURCE=$(aws apigateway create-resource \
    --rest-api-id $API_ID \
    --parent-id $SENSOR_RESOURCE \
    --path-part ingest \
    --region $AWS_REGION \
    --query id --output text)

# PUT POST method
aws apigateway put-method \
    --rest-api-id $API_ID \
    --resource-id $INGEST_RESOURCE \
    --http-method POST \
    --authorization-type NONE \
    --region $AWS_REGION > /dev/null

# Integrate with Lambda
LAMBDA_ARN="arn:aws:lambda:${AWS_REGION}:${AWS_ACCOUNT_ID}:function:iot-sensor-ingest"
aws apigateway put-integration \
    --rest-api-id $API_ID \
    --resource-id $INGEST_RESOURCE \
    --http-method POST \
    --type AWS_PROXY \
    --integration-http-method POST \
    --uri "arn:aws:apigateway:${AWS_REGION}:lambda:path/2015-03-31/functions/${LAMBDA_ARN}/invocations" \
    --region $AWS_REGION > /dev/null

# Grant API Gateway permission to invoke Lambda
aws lambda add-permission \
    --function-name iot-sensor-ingest \
    --statement-id apigateway-invoke \
    --action lambda:InvokeFunction \
    --principal apigateway.amazonaws.com \
    --source-arn "arn:aws:execute-api:${AWS_REGION}:${AWS_ACCOUNT_ID}:${API_ID}/*/*" \
    --region $AWS_REGION > /dev/null 2>&1 || true

# Deploy API
aws apigateway create-deployment \
    --rest-api-id $API_ID \
    --stage-name prod \
    --region $AWS_REGION > /dev/null

API_URL="https://${API_ID}.execute-api.${AWS_REGION}.amazonaws.com/prod"
echo "✅ API Gateway: $API_URL"

# ── SUMMARY ───────────────────────────────────────────────────────────────────
echo ""
echo "═══════════════════════════════════════════════════════════"
echo "  ✅ AWS SETUP COMPLETE!"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "  DynamoDB Table : iot-sensor-events"
echo "  SNS Topic ARN  : $SNS_TOPIC_ARN"
echo "  SQS Queue URL  : $MAIN_QUEUE_URL"
echo "  Lambda Function: iot-sensor-ingest"
echo "  API Gateway URL: $API_URL"
echo ""
echo "  📌 Add to your .env file:"
echo "     SNS_TOPIC_ARN=$SNS_TOPIC_ARN"
echo "     SQS_QUEUE_URL=$MAIN_QUEUE_URL"
echo ""
echo "  📧 IMPORTANT: Confirm SNS email subscription in your inbox!"
echo ""
echo "  🧪 Test your API:"
echo "  curl -X POST $API_URL/sensor/ingest \\"
echo "    -H 'Content-Type: application/json' \\"
echo "    -d '{\"deviceId\":\"DEV-001\",\"sensorType\":\"TEMPERATURE\",\"value\":52.5,\"location\":\"Warehouse-A\"}'"
echo ""
echo "═══════════════════════════════════════════════════════════"

# Save env vars to file
cat > .env << EOF
AWS_REGION=$AWS_REGION
SNS_TOPIC_ARN=$SNS_TOPIC_ARN
SQS_QUEUE_URL=$MAIN_QUEUE_URL
API_GATEWAY_URL=$API_URL
EOF
echo "  💾 Saved environment variables to .env"
