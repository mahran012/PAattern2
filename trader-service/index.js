// trader-service/index.js
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const helmet = require('helmet');
const { v4: uuidv4 } = require('uuid');

// Import common models and Kafka config
const { TradeSignal } = require('../common/models');
const { producer } = require('../common/kafka-config');

const app = express();
const PORT = process.env.PORT || 3001;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// MongoDB Connection
mongoose.connect(process.env.DB_URL || 'mongodb://localhost:27017/traderdb', {
    useNewUrlParser: true,
    useUnifiedTopology: true,
});

const db = mongoose.connection;
db.on('error', console.error.bind(console, 'MongoDB connection error:'));
db.once('open', () => {
    console.log('Connected to MongoDB for Trader Service');
});

// Trader Schema
const traderSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    name: { type: String, required: true },
    email: { type: String, required: true, unique: true },
    isTrader: { type: Boolean, default: true }, // Always true for traders
    createdAt: { type: Date, default: Date.now }
});

const Trader = mongoose.model('Trader', traderSchema);

// Trade Signal Schema (for event sourcing)
const tradeSignalSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    traderId: { type: String, required: true },
    symbol: { type: String, required: true },
    side: { type: String, required: true }, // BUY or SELL
    quantity: { type: Number, required: true },
    price: { type: Number, required: true },
    timestamp: { type: Date, required: true },
    status: { type: String, default: 'PENDING' }
}, { timestamps: true });

const TradeSignalModel = mongoose.model('TradeSignal', tradeSignalSchema);

// Outbox Pattern Schema for reliable messaging
const outboxSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    eventType: { type: String, required: true },
    payload: { type: Object, required: true },
    occurredAt: { type: Date, required: true },
    processed: { type: Boolean, default: false },
    processedAt: { type: Date, default: null }
}, { timestamps: true });

const Outbox = mongoose.model('Outbox', outboxSchema);

// CRUD Routes for Traders
app.get('/traders', async (req, res) => {
    try {
        const traders = await Trader.find();
        res.json(traders);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.get('/traders/:id', async (req, res) => {
    try {
        const trader = await Trader.findOne({ id: req.params.id });
        if (!trader) {
            return res.status(404).json({ error: 'Trader not found' });
        }
        res.json(trader);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.post('/traders', async (req, res) => {
    try {
        const { name, email } = req.body;
        const id = uuidv4();
        
        const trader = new Trader({
            id,
            name,
            email,
            isTrader: true
        });
        
        await trader.save();
        res.status(201).json(trader);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.put('/traders/:id', async (req, res) => {
    try {
        const { name, email } = req.body;
        const trader = await Trader.findOneAndUpdate(
            { id: req.params.id },
            { name, email },
            { new: true }
        );
        
        if (!trader) {
            return res.status(404).json({ error: 'Trader not found' });
        }
        
        res.json(trader);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.delete('/traders/:id', async (req, res) => {
    try {
        const trader = await Trader.findOneAndDelete({ id: req.params.id });
        if (!trader) {
            return res.status(404).json({ error: 'Trader not found' });
        }
        res.json({ message: 'Trader deleted successfully' });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Route to receive trade signals from traders
app.post('/trade-signal', async (req, res) => {
    try {
        const { traderId, symbol, side, quantity, price, timestamp } = req.body;
        
        // Validate required fields
        if (!traderId || !symbol || !side || !quantity || !price) {
            return res.status(400).json({ 
                error: 'Missing required fields: traderId, symbol, side, quantity, price' 
            });
        }
        
        if (!['BUY', 'SELL'].includes(side)) {
            return res.status(400).json({ 
                error: 'Side must be either BUY or SELL' 
            });
        }
        
        // Create trade signal record
        const tradeSignal = new TradeSignalModel({
            id: uuidv4(),
            traderId,
            symbol,
            side,
            quantity,
            price,
            timestamp: timestamp || new Date().toISOString()
        });
        
        await tradeSignal.save();
        
        // Add to outbox for reliable messaging
        const outboxEntry = new Outbox({
            id: uuidv4(),
            eventType: 'TRADE_SIGNAL_RECEIVED',
            payload: {
                traderId,
                symbol,
                side,
                quantity,
                price,
                tradeSignalId: tradeSignal.id,
                timestamp: tradeSignal.timestamp
            },
            occurredAt: new Date()
        });
        
        await outboxEntry.save();
        
        // Process outbox entries (in a real system, this would be done in a background job)
        await processOutbox();
        
        res.status(201).json({
            message: 'Trade signal received and queued for processing',
            tradeSignalId: tradeSignal.id
        });
    } catch (error) {
        console.error('Error processing trade signal:', error);
        res.status(500).json({ error: error.message });
    }
});

// Get all trade signals for a trader
app.get('/trade-signals/:traderId', async (req, res) => {
    try {
        const { traderId } = req.params;
        const tradeSignals = await TradeSignalModel.find({ traderId });
        res.json(tradeSignals);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Process outbox entries to send messages to Kafka
async function processOutbox() {
    try {
        const unprocessedEntries = await Outbox.find({ processed: false }).limit(100);
        
        for (const entry of unprocessedEntries) {
            try {
                await producer.connect();
                
                await producer.send({
                    topic: 'trade-signals',
                    messages: [
                        {
                            value: JSON.stringify(entry.payload),
                            key: entry.payload.traderId
                        }
                    ]
                });
                
                // Mark as processed
                entry.processed = true;
                entry.processedAt = new Date();
                await entry.save();
                
                await producer.disconnect();
            } catch (err) {
                console.error(`Failed to process outbox entry ${entry.id}:`, err);
                // In a real system, we would implement retry logic here
            }
        }
    } catch (error) {
        console.error('Error processing outbox:', error);
    }
}

// Background job to periodically process outbox
setInterval(async () => {
    await processOutbox();
}, 5000); // Process every 5 seconds

// Initialize Kafka producer
async function initProducer() {
    try {
        await producer.connect();
        console.log('Kafka producer connected for Trader Service');
    } catch (error) {
        console.error('Failed to connect Kafka producer:', error);
    }
}

// Start the server
app.listen(PORT, () => {
    console.log(`Trader Service running on port ${PORT}`);
    initProducer();
});

module.exports = app;