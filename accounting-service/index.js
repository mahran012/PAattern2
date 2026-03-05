// accounting-service/index.js
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const helmet = require('helmet');
const { v4: uuidv4 } = require('uuid');

// Import common models and Kafka config
const { Account, Transaction } = require('../common/models');
const { consumer, producer } = require('../common/kafka-config');

const app = express();
const PORT = process.env.PORT || 3004;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// MongoDB Connection
mongoose.connect(process.env.DB_URL || 'mongodb://localhost:27017/accountdb', {
    useNewUrlParser: true,
    useUnifiedTopology: true,
});

const db = mongoose.connection;
db.on('error', console.error.bind(console, 'MongoDB connection error:'));
db.once('open', () => {
    console.log('Connected to MongoDB for Accounting Service');
});

// Account Schema (for CQRS read model)
const accountSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    userId: { type: String, required: true },
    accountNumber: { type: String, required: true, unique: true },
    balance: { type: Number, default: 0 },
    securities: { type: Object, default: {} }, // { symbol: quantity }
    createdAt: { type: Date, default: Date.now }
});

const AccountModel = mongoose.model('Account', accountSchema);

// Transaction Schema (for event sourcing)
const transactionSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    accountId: { type: String, required: true },
    type: { type: String, required: true }, // DEPOSIT, WITHDRAWAL, TRADE_BUY, TRADE_SELL
    amount: { type: Number, required: true },
    symbol: { type: String },
    quantity: { type: Number },
    price: { type: Number },
    timestamp: { type: Date, required: true },
    status: { type: String, default: 'COMPLETED' } // COMPLETED, PENDING, FAILED, REVERSED
}, { timestamps: true });

const TransactionModel = mongoose.model('Transaction', transactionSchema);

// Inbox Pattern Schema for idempotency
const inboxSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true }, // Message ID
    eventType: { type: String, required: true },
    processedAt: { type: Date, default: null },
    payloadHash: { type: String, required: true } // To detect duplicates
}, { timestamps: true });

const Inbox = mongoose.model('Inbox', inboxSchema);

// Helper function to generate hash for idempotency
function generatePayloadHash(payload) {
    const crypto = require('crypto');
    const str = JSON.stringify(payload);
    return crypto.createHash('md5').update(str).digest('hex');
}

// CRUD Routes for Accounts
app.get('/accounts', async (req, res) => {
    try {
        const accounts = await AccountModel.find();
        res.json(accounts);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.get('/accounts/:id', async (req, res) => {
    try {
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        res.json(account);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.get('/accounts/by-number/:accountNumber', async (req, res) => {
    try {
        const account = await AccountModel.findOne({ accountNumber: req.params.accountNumber });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        res.json(account);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.post('/accounts', async (req, res) => {
    try {
        const { userId, accountNumber, initialBalance = 0 } = req.body;
        const id = uuidv4();
        
        const account = new AccountModel({
            id,
            userId,
            accountNumber,
            balance: initialBalance,
            securities: {}
        });
        
        await account.save();
        res.status(201).json(account);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.put('/accounts/:id', async (req, res) => {
    try {
        const { balance, securities } = req.body;
        const account = await AccountModel.findOneAndUpdate(
            { id: req.params.id },
            { balance, securities },
            { new: true }
        );
        
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        res.json(account);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Deposit funds to account
app.post('/accounts/:id/deposit', async (req, res) => {
    try {
        const { amount } = req.body;
        if (amount <= 0) {
            return res.status(400).json({ error: 'Deposit amount must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        account.balance += amount;
        await account.save();
        
        // Record transaction
        const transaction = new TransactionModel({
            id: uuidv4(),
            accountId: account.id,
            type: 'DEPOSIT',
            amount,
            timestamp: new Date().toISOString()
        });
        
        await transaction.save();
        
        res.json({
            message: 'Deposit successful',
            newBalance: account.balance,
            transactionId: transaction.id
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Withdraw funds from account
app.post('/accounts/:id/withdraw', async (req, res) => {
    try {
        const { amount } = req.body;
        if (amount <= 0) {
            return res.status(400).json({ error: 'Withdrawal amount must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        if (account.balance < amount) {
            return res.status(400).json({ error: 'Insufficient funds' });
        }
        
        account.balance -= amount;
        await account.save();
        
        // Record transaction
        const transaction = new TransactionModel({
            id: uuidv4(),
            accountId: account.id,
            type: 'WITHDRAWAL',
            amount: -amount,
            timestamp: new Date().toISOString()
        });
        
        await transaction.save();
        
        res.json({
            message: 'Withdrawal successful',
            newBalance: account.balance,
            transactionId: transaction.id
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get account balance
app.get('/accounts/:id/balance', async (req, res) => {
    try {
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        res.json({
            accountId: account.id,
            balance: account.balance,
            securities: account.securities
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get account transactions
app.get('/accounts/:id/transactions', async (req, res) => {
    try {
        const transactions = await TransactionModel.find({ accountId: req.params.id });
        res.json(transactions);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Reserve funds for purchase (part of the saga pattern)
app.post('/accounts/:id/reserve-funds', async (req, res) => {
    try {
        const { amount, orderId } = req.body;
        
        if (amount <= 0) {
            return res.status(400).json({ error: 'Reservation amount must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        if (account.balance < amount) {
            return res.status(400).json({ error: 'Insufficient funds to reserve' });
        }
        
        // In a real implementation, we would track reserved amounts separately
        // For now, we'll just check availability and assume reservation happens elsewhere
        res.json({
            message: 'Funds reservation check passed',
            available: account.balance >= amount,
            currentBalance: account.balance
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Reserve securities for sale (part of the saga pattern)
app.post('/accounts/:id/reserve-securities', async (req, res) => {
    try {
        const { symbol, quantity, orderId } = req.body;
        
        if (quantity <= 0) {
            return res.status(400).json({ error: 'Reservation quantity must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        const currentQuantity = account.securities[symbol] || 0;
        if (currentQuantity < quantity) {
            return res.status(400).json({ error: `Insufficient securities to reserve (${currentQuantity} available)` });
        }
        
        // In a real implementation, we would track reserved securities separately
        // For now, we'll just check availability
        res.json({
            message: 'Securities reservation check passed',
            available: currentQuantity >= quantity,
            currentQuantity
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Process trade execution (buy/sell) - this is called after exchange confirms execution
app.post('/accounts/:id/process-trade', async (req, res) => {
    try {
        const { type, symbol, quantity, price, orderId } = req.body;
        
        if (!['BUY', 'SELL'].includes(type)) {
            return res.status(400).json({ error: 'Type must be BUY or SELL' });
        }
        
        if (quantity <= 0 || price <= 0) {
            return res.status(400).json({ error: 'Quantity and price must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        const totalAmount = quantity * price;
        
        if (type === 'BUY') {
            if (account.balance < totalAmount) {
                return res.status(400).json({ error: 'Insufficient funds for purchase' });
            }
            
            account.balance -= totalAmount;
            account.securities[symbol] = (account.securities[symbol] || 0) + quantity;
        } else if (type === 'SELL') {
            const currentQuantity = account.securities[symbol] || 0;
            if (currentQuantity < quantity) {
                return res.status(400).json({ error: `Insufficient securities to sell (${currentQuantity} available)` });
            }
            
            account.balance += totalAmount;
            account.securities[symbol] = currentQuantity - quantity;
            
            // Remove symbol if quantity becomes 0
            if (account.securities[symbol] <= 0) {
                delete account.securities[symbol];
            }
        }
        
        await account.save();
        
        // Record transaction
        const transaction = new TransactionModel({
            id: uuidv4(),
            accountId: account.id,
            type: type === 'BUY' ? 'TRADE_BUY' : 'TRADE_SELL',
            amount: type === 'BUY' ? -totalAmount : totalAmount,
            symbol,
            quantity,
            price,
            timestamp: new Date().toISOString()
        });
        
        await transaction.save();
        
        res.json({
            message: `Trade ${type} processed successfully`,
            newBalance: account.balance,
            newSecurities: account.securities,
            transactionId: transaction.id
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Process trade reversal (compensation for failed trades)
app.post('/accounts/:id/reverse-trade', async (req, res) => {
    try {
        const { type, symbol, quantity, price, orderId } = req.body;
        
        if (!['BUY', 'SELL'].includes(type)) {
            return res.status(400).json({ error: 'Type must be BUY or SELL' });
        }
        
        if (quantity <= 0 || price <= 0) {
            return res.status(400).json({ error: 'Quantity and price must be positive' });
        }
        
        const account = await AccountModel.findOne({ id: req.params.id });
        if (!account) {
            return res.status(404).json({ error: 'Account not found' });
        }
        
        const totalAmount = quantity * price;
        
        if (type === 'BUY') {
            // Reverse: add back the money that was deducted
            account.balance += totalAmount;
            // Remove the securities that were added
            account.securities[symbol] = Math.max(0, (account.securities[symbol] || 0) - quantity);
            if (account.securities[symbol] <= 0) {
                delete account.securities[symbol];
            }
        } else if (type === 'SELL') {
            // Reverse: remove the money that was added
            account.balance -= totalAmount;
            // Add back the securities that were removed
            account.securities[symbol] = (account.securities[symbol] || 0) + quantity;
        }
        
        await account.save();
        
        // Record reversal transaction
        const transaction = new TransactionModel({
            id: uuidv4(),
            accountId: account.id,
            type: `REVERSAL_${type}`,
            amount: type === 'BUY' ? totalAmount : -totalAmount,
            symbol,
            quantity,
            price,
            timestamp: new Date().toISOString(),
            status: 'REVERSED'
        });
        
        await transaction.save();
        
        res.json({
            message: `Trade ${type} reversal processed successfully`,
            newBalance: account.balance,
            newSecurities: account.securities,
            transactionId: transaction.id
        });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Kafka Consumer for processing trade execution confirmations
async function setupKafkaConsumer() {
    try {
        await consumer.connect();
        
        // Subscribe to trade execution events
        await consumer.subscribe({ topic: 'trade-executions', fromBeginning: true });
        
        await consumer.run({
            eachMessage: async ({ topic, partition, message }) => {
                try {
                    const payload = JSON.parse(message.value.toString());
                    
                    // Check for duplicate messages using inbox pattern
                    const payloadHash = generatePayloadHash(payload);
                    const existingMessage = await Inbox.findOne({ payloadHash });
                    
                    if (existingMessage) {
                        console.log(`Duplicate message detected and skipped: ${payloadHash}`);
                        return; // Skip processing duplicate
                    }
                    
                    // Store in inbox to prevent duplicates
                    const inboxEntry = new Inbox({
                        id: message.key?.toString() || uuidv4(),
                        eventType: payload.eventType || 'TRADE_EXECUTION',
                        payloadHash,
                        processedAt: new Date()
                    });
                    
                    await inboxEntry.save();
                    
                    console.log(`Processing trade execution:`, payload);
                    
                    // Handle different types of events
                    switch (payload.eventType) {
                        case 'TRADE_EXECUTED':
                            await handleTradeExecuted(payload);
                            break;
                        case 'TRADE_FAILED':
                            await handleTradeFailed(payload);
                            break;
                        default:
                            console.log(`Unknown event type: ${payload.eventType}`);
                    }
                } catch (error) {
                    console.error('Error processing message:', error);
                }
            },
        });
        
        console.log('Kafka consumer started for Accounting Service');
    } catch (error) {
        console.error('Error setting up Kafka consumer:', error);
    }
}

// Handler for successful trade executions
async function handleTradeExecuted(payload) {
    try {
        const { accountId, type, symbol, quantity, price, orderId } = payload;
        
        const account = await AccountModel.findOne({ id: accountId });
        if (!account) {
            console.error(`Account not found: ${accountId}`);
            return;
        }
        
        const totalAmount = quantity * price;
        
        if (type === 'BUY') {
            if (account.balance < totalAmount) {
                console.error(`Insufficient funds for account ${accountId}`);
                return;
            }
            
            account.balance -= totalAmount;
            account.securities[symbol] = (account.securities[symbol] || 0) + quantity;
        } else if (type === 'SELL') {
            const currentQuantity = account.securities[symbol] || 0;
            if (currentQuantity < quantity) {
                console.error(`Insufficient securities for account ${accountId}`);
                return;
            }
            
            account.balance += totalAmount;
            account.securities[symbol] = currentQuantity - quantity;
            
            if (account.securities[symbol] <= 0) {
                delete account.securities[symbol];
            }
        }
        
        await account.save();
        
        // Record transaction
        const transaction = new TransactionModel({
            id: uuidv4(),
            accountId: account.id,
            type: type === 'BUY' ? 'TRADE_BUY' : 'TRADE_SELL',
            amount: type === 'BUY' ? -totalAmount : totalAmount,
            symbol,
            quantity,
            price,
            timestamp: new Date().toISOString()
        });
        
        await transaction.save();
        
        console.log(`Trade executed and recorded for account ${accountId}`);
    } catch (error) {
        console.error('Error handling trade execution:', error);
    }
}

// Handler for failed trade executions (reversals)
async function handleTradeFailed(payload) {
    try {
        const { accountId, type, symbol, quantity, price, orderId } = payload;
        
        // In a real system, we might need to reverse partial fills or reservations
        // For now, we'll log the failure
        console.log(`Trade failed for account ${accountId}, order ${orderId}`);
    } catch (error) {
        console.error('Error handling trade failure:', error);
    }
}

// Initialize Kafka consumer
async function initConsumer() {
    await setupKafkaConsumer();
}

// Start the server
app.listen(PORT, () => {
    console.log(`Accounting Service running on port ${PORT}`);
    initConsumer();
});

module.exports = app;