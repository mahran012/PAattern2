// exchange-proxy-service/index.js
require('dotenv').config();
const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const { CircuitBreaker } = require('opossum');
const { v4: uuidv4 } = require('uuid');

const app = express();
const PORT = process.env.PORT || 3003;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// Configuration for the exchange proxy
const CONFIG = {
    minDelay: parseInt(process.env.MIN_DELAY_MS) || 100,  // Minimum delay in milliseconds
    maxDelay: parseInt(process.env.MAX_DELAY_MS) || 1000, // Maximum delay in milliseconds
    errorRate: parseFloat(process.env.ERROR_RATE) || 0.05, // Error rate percentage (5%)
    circuitBreakerOptions: {
        timeout: 3000, // If our function takes longer than 3 seconds, trigger failure
        errorThresholdPercentage: 50, // When 50% of requests fail, trip the circuit
        resetTimeout: 30000 // After 30 seconds, try again.
    }
};

// Simulate network delay with random duration
function simulateDelay() {
    const delay = Math.floor(Math.random() * (CONFIG.maxDelay - CONFIG.minDelay + 1)) + CONFIG.minDelay;
    return new Promise(resolve => setTimeout(resolve, delay));
}

// Simulate exchange order execution
async function executeOrder(order) {
    // Simulate delay
    await simulateDelay();
    
    // Simulate potential failure based on error rate
    const shouldFail = Math.random() < CONFIG.errorRate;
    
    if (shouldFail) {
        throw new Error(`Exchange simulation error: Order ${order.id} failed to execute`);
    }
    
    // Return successful execution result
    return {
        orderId: order.id,
        status: 'EXECUTED',
        executedQuantity: order.quantity,
        averagePrice: order.price,
        timestamp: new Date().toISOString(),
        fees: order.quantity * order.price * 0.001 // 0.1% fee
    };
}

// Create a circuit breaker for the executeOrder function
const orderExecutionBreaker = new CircuitBreaker(executeOrder, CONFIG.circuitBreakerOptions);

// Health check endpoint
app.get('/health', (req, res) => {
    const circuitState = orderExecutionBreaker.status;
    res.json({
        status: 'UP',
        circuitBreaker: circuitState,
        config: {
            minDelay: CONFIG.minDelay,
            maxDelay: CONFIG.maxDelay,
            errorRate: CONFIG.errorRate
        }
    });
});

// Get configuration endpoint
app.get('/config', (req, res) => {
    res.json(CONFIG);
});

// Update configuration endpoint
app.put('/config', (req, res) => {
    const { minDelay, maxDelay, errorRate } = req.body;
    
    if (minDelay !== undefined) CONFIG.minDelay = parseInt(minDelay);
    if (maxDelay !== undefined) CONFIG.maxDelay = parseInt(maxDelay);
    if (errorRate !== undefined) CONFIG.errorRate = parseFloat(errorRate);
    
    res.json({
        message: 'Configuration updated',
        config: CONFIG
    });
});

// Endpoint to submit order to exchange (simulated)
app.post('/orders', async (req, res) => {
    try {
        const order = req.body;
        
        // Validate order
        if (!order.id || !order.symbol || !order.side || !order.quantity || !order.price) {
            return res.status(400).json({ 
                error: 'Missing required fields: id, symbol, side, quantity, price' 
            });
        }
        
        if (!['BUY', 'SELL'].includes(order.side)) {
            return res.status(400).json({ 
                error: 'Side must be either BUY or SELL' 
            });
        }
        
        console.log(`Processing order ${order.id} for ${order.symbol} - ${order.side} ${order.quantity} @ ${order.price}`);
        
        // Execute order through circuit breaker
        const result = await orderExecutionBreaker.fire(order);
        
        console.log(`Order ${order.id} executed successfully:`, result);
        
        res.json(result);
    } catch (error) {
        console.error('Order execution failed:', error);
        
        // Return appropriate error response
        if (error.code === 'ECONNREFUSED') {
            res.status(503).json({ 
                error: 'Exchange service unavailable',
                message: error.message
            });
        } else {
            res.status(500).json({ 
                error: 'Order execution failed',
                message: error.message
            });
        }
    }
});

// Endpoint to get order status (simulated)
app.get('/orders/:orderId', async (req, res) => {
    try {
        const orderId = req.params.orderId;
        
        // Simulate delay to mimic real exchange API call
        await simulateDelay();
        
        // Randomly determine order status
        const statuses = ['PENDING', 'PARTIALLY_FILLED', 'EXECUTED', 'CANCELLED', 'FAILED'];
        const randomStatus = Math.random() < 0.95 ? 'EXECUTED' : statuses[Math.floor(Math.random() * statuses.length)];
        
        const response = {
            orderId,
            status: randomStatus,
            timestamp: new Date().toISOString()
        };
        
        if (randomStatus === 'EXECUTED' || randomStatus === 'PARTIALLY_FILLED') {
            response.filledQuantity = Math.floor(Math.random() * 10) + 1; // Random filled qty
            response.averagePrice = (Math.random() * 100 + 50).toFixed(2); // Random price
        }
        
        res.json(response);
    } catch (error) {
        console.error('Get order status failed:', error);
        res.status(500).json({ 
            error: 'Failed to get order status',
            message: error.message
        });
    }
});

// Bulk order processing endpoint
app.post('/orders/bulk', async (req, res) => {
    try {
        const orders = req.body.orders;
        
        if (!Array.isArray(orders)) {
            return res.status(400).json({ error: 'Orders must be an array' });
        }
        
        // Process orders in parallel with circuit breaker protection
        const results = await Promise.allSettled(
            orders.map(async (order) => {
                try {
                    return await orderExecutionBreaker.fire(order);
                } catch (error) {
                    return {
                        orderId: order.id,
                        status: 'FAILED',
                        error: error.message
                    };
                }
            })
        );
        
        res.json({
            results: results.map((result, index) => ({
                orderIndex: index,
                ...result.value
            }))
        });
    } catch (error) {
        console.error('Bulk order processing failed:', error);
        res.status(500).json({ 
            error: 'Bulk order processing failed',
            message: error.message
        });
    }
});

// Initialize circuit breaker events logging
orderExecutionBreaker.on('success', (result) => {
    console.log('Circuit breaker success:', result);
});

orderExecutionBreaker.on('failure', (error) => {
    console.error('Circuit breaker failure:', error);
});

orderExecutionBreaker.on('timeout', () => {
    console.warn('Circuit breaker timeout');
});

orderExecutionBreaker.on('reject', () => {
    console.warn('Circuit breaker reject - in open state');
});

orderExecutionBreaker.on('halfOpen', () => {
    console.log('Circuit breaker half-open - attempting to close');
});

orderExecutionBreaker.on('open', () => {
    console.warn('Circuit breaker opened');
});

// Start the server
app.listen(PORT, () => {
    console.log(`Exchange Proxy Service running on port ${PORT}`);
    console.log(`Config: Min Delay=${CONFIG.minDelay}ms, Max Delay=${CONFIG.maxDelay}ms, Error Rate=${CONFIG.errorRate * 100}%`);
});

module.exports = app;