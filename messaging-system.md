# Messaging System Configuration

## Overview
The copy trading platform uses Apache Kafka as the primary messaging system for inter-service communication. Each service communicates asynchronously through various topics to ensure loose coupling and resilience.

## Topics

### 1. Trade Signals Topic
- **Topic Name**: `trade-signals`
- **Purpose**: Used by Trader Service to broadcast trade signals to Copy Engine Service
- **Producers**: Trader Service
- **Consumers**: Copy Engine Service
- **Message Structure**:
  ```json
  {
    "traderId": "string",
    "symbol": "string",
    "side": "BUY|SELL",
    "quantity": "number",
    "price": "number",
    "tradeSignalId": "string",
    "timestamp": "ISO date string"
  }
  ```

### 2. Subscriptions Topic
- **Topic Name**: `subscriptions`
- **Purpose**: Used by Subscription Service to broadcast subscription events
- **Producers**: Subscription Service
- **Consumers**: Copy Engine Service (potentially for real-time updates)
- **Message Structure**:
  ```json
  {
    "userId": "string",           // Follower ID
    "userAccountNumber": "string",
    "traderId": "string",
    "traderAccountNumber": "string",
    "subscriptionId": "string",
    "timestamp": "ISO date string"
  }
  ```

### 3. Trade Executions Topic
- **Topic Name**: `trade-executions`
- **Purpose**: Used by Copy Engine Service to notify Accounting Service of trade results
- **Producers**: Copy Engine Service, Exchange Proxy Service
- **Consumers**: Accounting Service
- **Message Structure**:
  ```json
  {
    "eventType": "TRADE_EXECUTED|TRADE_FAILED",
    "accountId": "string",
    "type": "BUY|SELL",
    "symbol": "string",
    "quantity": "number",
    "price": "number",
    "orderId": "string",
    "timestamp": "ISO date string"
  }
  ```

## Kafka Configuration

### Client Configuration
```javascript
const kafkaConfig = {
    clientId: process.env.KAFKA_CLIENT_ID || 'copy-trading-platform',
    brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092']
};
```

### Producer Configuration
- Each service has its own producer instance
- Messages are sent with appropriate keys for partitioning
- Producers connect/disconnect as needed to minimize connection overhead

### Consumer Configuration
- Consumer group ID: `copy-trading-group` (or service-specific groups)
- Consumers process messages individually with error handling
- Duplicate detection is implemented using Inbox pattern

## Message Processing Guarantees

### At-least-once Delivery
- Implemented through Kafka's acknowledgment mechanism
- Services handle potential duplicates using idempotency checks

### Duplicate Prevention
- **Inbox Pattern**: Each service maintains an inbox collection to track processed messages
- **Hash-based Detection**: Messages are hashed and checked against previously processed messages
- **Idempotency Keys**: Each message has a unique identifier to prevent reprocessing

## Service Communication Flow

### Trade Signal Processing
1. Trader Service receives trade signal via API
2. Signal stored in database
3. Message added to Outbox
4. Outbox processor sends to `trade-signals` topic
5. Copy Engine Service consumes from topic
6. Copy Engine validates and processes duplicates via Inbox
7. Copy Engine initiates copy trading saga

### Trade Execution Confirmation
1. Exchange Proxy Service executes order
2. Result sent to `trade-executions` topic
3. Accounting Service consumes execution result
4. Account balances updated accordingly
5. Transaction recorded in accounting ledger

## Error Handling

### Network Failures
- Kafka producers implement automatic reconnection
- Services implement retry mechanisms for transient failures
- Outbox pattern ensures messages are not lost during network issues

### Consumer Errors
- Individual message processing errors are logged but don't stop the consumer
- Failed messages can be retried manually if needed
- Dead letter queue pattern can be implemented for problematic messages

## Performance Considerations

### Partitioning Strategy
- Topics partitioned by traderId or accountId for parallel processing
- Related messages grouped together to maintain ordering where needed

### Batching
- Outbox processing handles multiple messages in batches
- Consumer processes messages individually to maintain flexibility

### Monitoring
- Consumer lag monitored to detect processing bottlenecks
- Message throughput tracked for capacity planning