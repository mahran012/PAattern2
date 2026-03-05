// copy-engine-service/index.js
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const helmet = require('helmet');
const { v4: uuidv4 } = require('uuid');

// Import common models and Kafka config
const { Order } = require('../common/models');
const { consumer, producer } = require('../common/kafka-config');

const app = express();
const PORT = process.env.PORT || 3005;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// MongoDB Connection
mongoose.connect(process.env.DB_URL || 'mongodb://localhost:27017/copyenginedb', {
    useNewUrlParser: true,
    useUnifiedTopology: true,
});

const db = mongoose.connection;
db.on('error', console.error.bind(console, 'MongoDB connection error:'));
db.once('open', () => {
    console.log('Connected to MongoDB for Copy Engine Service');
});

// Order Schema
const orderSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    traderId: { type: String, required: true },
    followerAccountId: { type: String, required: true },
    symbol: { type: String, required: true },
    side: { type: String, required: true }, // BUY or SELL
    quantity: { type: Number, required: true },
    price: { type: Number, required: true },
    originalOrderId: { type: String }, // Reference to the original trader order
    timestamp: { type: Date, required: true },
    status: { type: String, default: 'PENDING' }, // PENDING, SENT_TO_EXCHANGE, EXECUTED, FAILED
    executionDetails: { type: Object } // Details from exchange execution
}, { timestamps: true });

const OrderModel = mongoose.model('Order', orderSchema);

// Inbox Pattern Schema for idempotency
const inboxSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true }, // Message ID
    eventType: { type: String, required: true },
    processedAt: { type: Date, default: null },
    payloadHash: { type: String, required: true } // To detect duplicates
}, { timestamps: true });

const Inbox = mongoose.model('Inbox', inboxSchema);

// Saga State Schema to track saga progress
const sagaStateSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true }, // Saga ID
    originalTradeSignalId: { type: String, required: true },
    traderId: { type: String, required: true },
    orders: [{ // Track each follower order in the saga
        followerAccountId: { type: String, required: true },
        orderId: { type: String, required: true },
        status: { type: String, default: 'PENDING' }, // PENDING, RESERVATION_SUCCESS, ORDER_SENT, EXECUTED, FAILED
        error: { type: String }
    }],
    status: { type: String, default: 'RUNNING' }, // RUNNING, COMPLETED, FAILED
    createdAt: { type: Date, default: Date.now },
    completedAt: { type: Date }
}, { timestamps: true });

const SagaState = mongoose.model('SagaState', sagaStateSchema);

// Helper function to generate hash for idempotency
function generatePayloadHash(payload) {
    const crypto = require('crypto');
    const str = JSON.stringify(payload);
    return crypto.createHash('md5').update(str).digest('hex');
}

// Get all orders for a trader
app.get('/orders/trader/:traderId', async (req, res) => {
    try {
        const orders = await OrderModel.find({ traderId: req.params.traderId });
        res.json(orders);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get all orders for a follower account
app.get('/orders/follower/:accountId', async (req, res) => {
    try {
        const orders = await OrderModel.find({ followerAccountId: req.params.accountId });
        res.json(orders);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get saga states
app.get('/sagas', async (req, res) => {
    try {
        const sagas = await SagaState.find();
        res.json(sagas);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get specific saga state
app.get('/sagas/:sagaId', async (req, res) => {
    try {
        const saga = await SagaState.findOne({ id: req.params.sagaId });
        if (!saga) {
            return res.status(404).json({ error: 'Saga not found' });
        }
        res.json(saga);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Kafka Consumer for processing trade signals
async function setupKafkaConsumer() {
    try {
        await consumer.connect();
        
        // Subscribe to trade signals
        await consumer.subscribe({ topic: 'trade-signals', fromBeginning: true });
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                try {
                    const payload = JSON.parse(message.value.toString());
                    
                    // Check for duplicate messages using inbox pattern
                    const payloadHash = generatePayloadHash(payload);
                    const existingMessage = await Inbox.findOne({ payloadHash });
                    
                    if (existingMessage) {
                        console.log(`Duplicate trade signal detected and skipped: ${payloadHash}`);
                        return; // Skip processing duplicate
                    }
                    
                    // Store in inbox to prevent duplicates
                    const inboxEntry = new Inbox({
                        id: message.key?.toString() || uuidv4(),
                        eventType: payload.eventType || 'TRADE_SIGNAL',
                        payloadHash,
                        processedAt: new Date()
                    });
                    
                    await inboxEntry.save();
                    
                    console.log(`Processing trade signal:`, payload);
                    
                    // Start the copy trading saga
                    await startCopyTradingSaga(payload);
                } catch (error) {
                    console.error('Error processing trade signal:', error);
                }
            },
        });
        
        console.log('Kafka consumer started for Copy Engine Service');
    } catch (error) {
        console.error('Error setting up Kafka consumer:', error);
    }
}

// Main function to start the copy trading saga
async function startCopyTradingSaga(tradeSignal) {
    try {
        console.log(`Starting copy trading saga for trader: ${tradeSignal.traderId}`);
        
        // Create saga state
        const sagaId = uuidv4();
        const sagaState = new SagaState({
            id: sagaId,
            originalTradeSignalId: tradeSignal.tradeSignalId,
            traderId: tradeSignal.traderId,
            orders: []
        });
        
        await sagaState.save();
        
        // Get followers for this trader by calling subscription service
        // In a real system, we'd call the subscription service API
        // For now, we'll simulate getting followers
        const followers = await getFollowersForTrader(tradeSignal.traderId);
        
        console.log(`Found ${followers.length} followers for trader ${tradeSignal.traderId}`);
        
        // For each follower, replicate the trade
        for (const follower of followers) {
            try {
                await replicateTradeToSubscriber(sagaState.id, tradeSignal, follower);
            } catch (error) {
                console.error(`Error replicating trade to follower ${follower.userId}:`, error);
                
                // Update saga state with error
                const orderIndex = sagaState.orders.findIndex(o => o.followerAccountId === follower.accountId);
                if (orderIndex !== -1) {
                    sagaState.orders[orderIndex].status = 'FAILED';
                    sagaState.orders[orderIndex].error = error.message;
                }
            }
        }
        
        // Update saga status
        sagaState.status = 'COMPLETED';
        sagaState.completedAt = new Date();
        await sagaState.save();
        
        console.log(`Copy trading saga completed for trader: ${tradeSignal.traderId}`);
    } catch (error) {
        console.error('Error starting copy trading saga:', error);
        
        // Update saga state as failed
        try {
            const sagaState = await SagaState.findOne({ originalTradeSignalId: tradeSignal.tradeSignalId });
            if (sagaState) {
                sagaState.status = 'FAILED';
                sagaState.completedAt = new Date();
                await sagaState.save();
            }
        } catch (updateError) {
            console.error('Error updating saga state:', updateError);
        }
    }
}

// Function to get followers for a trader (would call subscription service in real implementation)
async function getFollowersForTrader(traderId) {
    // In a real implementation, this would call the subscription service API
    // For now, we'll return a mock list
    console.log(`Fetching followers for trader: ${traderId}`);
    
    // This is a simplified approach - in a real system, we'd make an HTTP call to the subscription service
    // For demo purposes, we'll return a mock response
    return [
        { userId: 'user1', accountId: 'acc1', accountNumber: 'ACC001' },
        { userId: 'user2', accountId: 'acc2', accountNumber: 'ACC002' }
    ];
}

// Function to replicate trade to a specific subscriber
async function replicateTradeToSubscriber(sagaId, tradeSignal, follower) {
    try {
        console.log(`Replicating trade to follower: ${follower.userId} (Account: ${follower.accountId})`);
        
        // Step 1: Reserve funds/securities for the trade
        const reservationResult = await reserveFundsOrSecurities(follower.accountId, tradeSignal);
        if (!reservationResult.success) {
            throw new Error(`Failed to reserve funds/securities: ${reservationResult.error}`);
        }
        
        // Update saga state
        const sagaState = await SagaState.findById(sagaId);
        sagaState.orders.push({
            followerAccountId: follower.accountId,
            orderId: null, // Will be set after order creation
            status: 'RESERVATION_SUCCESS'
        });
        await sagaState.save();
        
        // Step 2: Create follower order
        const followerOrder = new OrderModel({
            id: uuidv4(),
            traderId: tradeSignal.traderId,
            followerAccountId: follower.accountId,
            symbol: tradeSignal.symbol,
            side: tradeSignal.side,
            quantity: tradeSignal.quantity,
            price: tradeSignal.price,
            originalOrderId: tradeSignal.tradeSignalId,
            timestamp: new Date().toISOString(),
            status: 'PENDING'
        });
        
        await followerOrder.save();
        
        // Update saga state with order ID
        const orderIndex = sagaState.orders.findIndex(o => o.followerAccountId === follower.accountId);
        if (orderIndex !== -1) {
            sagaState.orders[orderIndex].orderId = followerOrder.id;
            sagaState.orders[orderIndex].status = 'ORDER_CREATED';
        }
        await sagaState.save();
        
        // Step 3: Send order to exchange proxy
        const exchangeResponse = await sendOrderToExchange(followerOrder);
        
        // Update order status
        followerOrder.status = 'SENT_TO_EXCHANGE';
        followerOrder.executionDetails = exchangeResponse;
        await followerOrder.save();
        
        // Update saga state
        const orderIdx = sagaState.orders.findIndex(o => o.followerAccountId === follower.accountId);
        if (orderIdx !== -1) {
            sagaState.orders[orderIdx].status = 'ORDER_SENT';
        }
        await sagaState.save();
        
        console.log(`Successfully replicated trade to follower: ${follower.userId}`);
    } catch (error) {
        console.error(`Error replicating trade to follower ${follower.userId}:`, error);
        
        // Update saga state with error
        try {
            const sagaState = await SagaState.findById(sagaId);
            const orderIndex = sagaState.orders.findIndex(o => o.followerAccountId === follower.accountId);
            if (orderIndex !== -1) {
                sagaState.orders[orderIndex].status = 'FAILED';
                sagaState.orders[orderIndex].error = error.message;
            }
            await sagaState.save();
        } catch (updateError) {
            console.error('Error updating saga state:', updateError);
        }
        
        // Attempt compensation (reverse the reservation)
        try {
            await reverseReservation(follower.accountId, tradeSignal);
        } catch (compensationError) {
            console.error('Error during compensation:', compensationError);
        }
        
        throw error;
    }
}

// Function to reserve funds or securities before placing order
async function reserveFundsOrSecurities(accountId, tradeSignal) {
    try {
        // Call accounting service to reserve funds/securities
        // In a real implementation, this would be an HTTP call to the accounting service
        
        // For BUY orders, check if there are sufficient funds
        if (tradeSignal.side === 'BUY') {
            const totalCost = tradeSignal.quantity * tradeSignal.price;
            
            // Simulate calling accounting service to check funds
            // In a real implementation: await axios.post(`${ACCOUNTING_SERVICE_URL}/accounts/${accountId}/reserve-funds`, { amount: totalCost, orderId: tradeSignal.tradeSignalId })
            
            // For demo purposes, we'll assume reservation succeeds
            return { success: true, reservedAmount: totalCost };
        } 
        // For SELL orders, check if there are sufficient securities
        else if (tradeSignal.side === 'SELL') {
            // Simulate calling accounting service to check securities
            // In a real implementation: await axios.post(`${ACCOUNTING_SERVICE_URL}/accounts/${accountId}/reserve-securities`, { symbol: tradeSignal.symbol, quantity: tradeSignal.quantity, orderId: tradeSignal.tradeSignalId })
            
            // For demo purposes, we'll assume reservation succeeds
            return { success: true, reservedQuantity: tradeSignal.quantity };
        }
        
        return { success: false, error: 'Invalid trade side' };
    } catch (error) {
        console.error('Error reserving funds/securities:', error);
        return { success: false, error: error.message };
    }
}

// Function to reverse reservation (compensation)
async function reverseReservation(accountId, tradeSignal) {
    try {
        // In a real implementation, this would call the accounting service to reverse reservations
        console.log(`Reversing reservation for account: ${accountId}, trade: ${tradeSignal.side} ${tradeSignal.quantity} of ${tradeSignal.symbol}`);
        
        // This would typically involve calling accounting service to release reserved funds/securities
    } catch (error) {
        console.error('Error reversing reservation:', error);
    }
}

// Function to send order to exchange proxy
async function sendOrderToExchange(order) {
    try {
        // Call exchange proxy service to execute the order
        // In a real implementation, this would be an HTTP call to the exchange proxy service
        
        // For demo purposes, we'll simulate sending to exchange
        // In a real implementation: await axios.post(`${EXCHANGE_PROXY_URL}/orders`, orderData)
        
        // Simulate exchange response
        return {
            orderId: order.id,
            status: 'EXECUTED',
            executedQuantity: order.quantity,
            averagePrice: order.price,
            timestamp: new Date().toISOString()
        };
    } catch (error) {
        console.error('Error sending order to exchange:', error);
        throw error;
    }
}

// Kafka Consumer for processing trade execution confirmations
async function setupExecutionConfirmationConsumer() {
    try {
        // Subscribe to trade execution confirmations
        await consumer.subscribe({ topic: 'trade-executions', fromBeginning: true });
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                try {
                    const payload = JSON.parse(message.value.toString());
                    
                    console.log(`Processing trade execution confirmation:`, payload);
                    
                    // Update order status based on execution result
                    await updateOrderStatus(payload);
                    
                    // Notify accounting service to update account balances
                    await notifyAccountingService(payload);
                } catch (error) {
                    console.error('Error processing execution confirmation:', error);
                }
            },
        });
        
        console.log('Execution confirmation consumer started for Copy Engine Service');
    } catch (error) {
        console.error('Error setting up execution confirmation consumer:', error);
    }
}

// Function to update order status based on execution result
async function updateOrderStatus(executionResult) {
    try {
        const order = await OrderModel.findOne({ id: executionResult.orderId });
        if (!order) {
            console.error(`Order not found: ${executionResult.orderId}`);
            return;
        }
        
        order.status = executionResult.status;
        order.executionDetails = executionResult;
        await order.save();
        
        console.log(`Updated order status to: ${executionResult.status}`);
    } catch (error) {
        console.error('Error updating order status:', error);
    }
}

// Function to notify accounting service about trade execution
async function notifyAccountingService(executionResult) {
    try {
        // Send message to accounting service via Kafka
        await producer.connect();
        
        await producer.send({
            topic: 'trade-executions',
            messages: [
                {
                    value: JSON.stringify({
                        eventType: executionResult.status === 'EXECUTED' ? 'TRADE_EXECUTED' : 'TRADE_FAILED',
                        accountId: executionResult.followerAccountId || executionResult.accountId,
                        type: executionResult.side,
                        symbol: executionResult.symbol,
                        quantity: executionResult.executedQuantity,
                        price: executionResult.averagePrice || executionResult.price,
                        orderId: executionResult.orderId,
                        timestamp: executionResult.timestamp || new Date().toISOString()
                    }),
                    key: executionResult.accountId
                }
            ]
        });
        
        await producer.disconnect();
        
        console.log(`Notified accounting service about trade execution: ${executionResult.orderId}`);
    } catch (error) {
        console.error('Error notifying accounting service:', error);
    }
}

// Initialize Kafka consumers
async function initConsumers() {
    await setupKafkaConsumer();
    await setupExecutionConfirmationConsumer();
}

// Start the server
app.listen(PORT, () => {
    console.log(`Copy Engine Service running on port ${PORT}`);
    initConsumers();
});

module.exports = app;