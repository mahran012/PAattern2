# Implemented Design Patterns

## Overview
This document describes the design patterns implemented in the copy trading platform according to the requirements.

## 1. Outbox Pattern

### Services Using Outbox Pattern
- **Trader Service**: Used for reliably publishing trade signals to Kafka
- **Subscription Service**: Used for reliably publishing subscription events to Kafka

### Implementation Details
- Each service maintains an `Outbox` collection/table
- When an event occurs, it's first saved to the outbox with `processed: false`
- A background job periodically processes unprocessed outbox entries
- After successful message publication to Kafka, the outbox entry is marked as processed
- This ensures no messages are lost during system failures

### Code Location
- Trader Service: `trader-service/index.js` (lines 108-117, 226-261)
- Subscription Service: `subscription-service/index.js` (lines 116-125, 317-351)

## 2. Event Sourcing

### Services Using Event Sourcing
- **Trader Service**: Trade signals stored as immutable events
- **Accounting Service**: All account changes stored as transaction events
- **Copy Engine Service**: Order events stored for audit trail

### Implementation Details
- Events are stored permanently and never modified (only status updates)
- Account balances calculated by replaying all transactions
- Complete audit trail maintained for all financial operations
- Supports temporal queries and business analytics

### Code Location
- Trade signals: `trader-service/index.js` (TradeSignalModel schema)
- Transactions: `accounting-service/index.js` (TransactionModel schema)
- Orders: `copy-engine-service/index.js` (OrderModel schema)

## 3. Circuit Breaker

### Services Using Circuit Breaker
- **Exchange Proxy Service**: Prevents cascading failures when exchange is down

### Implementation Details
- Uses `opossum` library for circuit breaker implementation
- Configurable failure threshold (default 50%)
- Timeout configuration (3 seconds)
- Automatic recovery after reset timeout (30 seconds)
- Different states: OPEN, CLOSED, HALF_OPEN

### Code Location
- Exchange Proxy Service: `exchange-proxy-service/index.js` (lines 25-29, 51-53)

## 4. CQRS (Command Query Responsibility Segregation)

### Services Using CQRS
- **Accounting Service**: Separate read and write models for accounts

### Implementation Details
- Write model: Transaction events stored in immutable log
- Read model: Account balances updated from transaction events
- Separation of concerns between command and query operations
- Optimized read models for fast queries

### Code Location
- Accounting Service: `accounting-service/index.js` (AccountModel for reads, TransactionModel for writes)

## 5. Saga Pattern

### Services Using Saga Pattern
- **Copy Engine Service**: Manages distributed transaction for copying trades

### Implementation Details
- Choreography-based saga implementation
- Each trade copy involves multiple steps across services
- Compensation logic for handling failures
- Saga state tracked in `SagaState` collection
- Steps: Reserve funds/securities → Send to exchange → Confirm execution

### Code Location
- Copy Engine Service: `copy-engine-service/index.js` (SagaState schema, startCopyTradingSaga function)

## 6. Idempotency/Inbox Pattern

### Services Using Inbox Pattern
- **Accounting Service**: Prevents duplicate transaction processing
- **Copy Engine Service**: Prevents duplicate trade copying

### Implementation Details
- Each service maintains an `Inbox` collection
- Incoming messages hashed and checked against previously processed messages
- If hash exists, message is ignored as duplicate
- Ensures at-least-once delivery semantics without duplicates

### Code Location
- Accounting Service: `accounting-service/index.js` (Inbox schema, lines 222-247)
- Copy Engine Service: `copy-engine-service/index.js` (Inbox schema, lines 100-108)

## 7. Retry Pattern

### Services Using Retry Pattern
- **Trader Service**: Retry outbox processing
- **Subscription Service**: Retry outbox processing
- **Exchange Proxy Service**: Implicit retries through circuit breaker

### Implementation Details
- Outbox processors run continuously with periodic retry intervals
- Failed message processing doesn't stop the entire system
- Circuit breaker provides automatic retry with exponential backoff

### Code Location
- Trader Service: `trader-service/index.js` (lines 263-265)
- Subscription Service: `subscription-service/index.js` (lines 353-355)

## 8. Sharding (Conceptual)

### Services Supporting Sharding
- **All Services**: Designed to support sharding by traderId/accountId

### Implementation Details
- Kafka topics partitioned by traderId or accountId
- Messages for the same trader/account stay in the same partition
- Allows horizontal scaling by distributing load across partitions
- Services designed to work independently per partition

### Code Location
- All services use traderId/accountId as Kafka message key for partitioning

## Summary Table

| Pattern | Trader Service | Subscription Service | Exchange Proxy Service | Accounting Service | Copy Engine Service |
|---------|----------------|----------------------|------------------------|--------------------|-------------------|
| Outbox | ✅ | ✅ | ❌ | ❌ | ❌ |
| Event Sourcing | ✅ | ❌ | ❌ | ✅ | ✅ |
| Circuit Breaker | ❌ | ❌ | ✅ | ❌ | ❌ |
| CQRS | ❌ | ❌ | ❌ | ✅ | ❌ |
| Saga | ❌ | ❌ | ❌ | ❌ | ✅ |
| Idempotency/Inbox | ❌ | ❌ | ❌ | ✅ | ✅ |
| Retry | ✅ | ✅ | ✅ | ❌ | ❌ |
| Sharding | ✅* | ✅* | ✅* | ✅* | ✅* |

*Conceptually supported through Kafka partitioning strategy