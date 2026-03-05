// subscription-service/index.js
require('dotenv').config();
const express = require('express');
const mongoose = require('mongoose');
const cors = require('cors');
const helmet = require('helmet');
const { v4: uuidv4 } = require('uuid');

// Import common models and Kafka config
const { Subscription } = require('../common/models');
const { producer } = require('../common/kafka-config');

const app = express();
const PORT = process.env.PORT || 3002;

// Middleware
app.use(helmet());
app.use(cors());
app.use(express.json());

// MongoDB Connection
mongoose.connect(process.env.DB_URL || 'mongodb://localhost:27017/subdb', {
    useNewUrlParser: true,
    useUnifiedTopology: true,
});

const db = mongoose.connection;
db.on('error', console.error.bind(console, 'MongoDB connection error:'));
db.once('open', () => {
    console.log('Connected to MongoDB for Subscription Service');
});

// User Schema
const userSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    name: { type: String, required: true },
    email: { type: String, required: true, unique: true },
    isTrader: { type: Boolean, default: false },
    createdAt: { type: Date, default: Date.now }
});

const User = mongoose.model('User', userSchema);

// Subscription Schema
const subscriptionSchema = new mongoose.Schema({
    id: { type: String, required: true, unique: true },
    userId: { type: String, required: true }, // Follower
    userAccountNumber: { type: String, required: true },
    traderId: { type: String, required: true },
    traderAccountNumber: { type: String, required: true },
    timestamp: { type: Date, required: true },
    active: { type: Boolean, default: true }
}, { timestamps: true });

const SubscriptionModel = mongoose.model('Subscription', subscriptionSchema);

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

// CRUD Routes for Users
app.get('/users', async (req, res) => {
    try {
        const users = await User.find();
        res.json(users);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.get('/users/:id', async (req, res) => {
    try {
        const user = await User.findOne({ id: req.params.id });
        if (!user) {
            return res.status(404).json({ error: 'User not found' });
        }
        res.json(user);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.post('/users', async (req, res) => {
    try {
        const { name, email, isTrader = false } = req.body;
        const id = uuidv4();
        
        // Ensure a user cannot be both trader and follower
        if (isTrader) {
            // Check if user already exists as a follower
            const existingUser = await User.findOne({ email, isTrader: { $ne: true } });
            if (existingUser) {
                return res.status(400).json({ 
                    error: 'User already exists as a follower and cannot become a trader' 
                });
            }
        } else {
            // Check if user already exists as a trader
            const existingUser = await User.findOne({ email, isTrader: true });
            if (existingUser) {
                return res.status(400).json({ 
                    error: 'User already exists as a trader and cannot become a follower' 
                });
            }
        }
        
        const user = new User({
            id,
            name,
            email,
            isTrader
        });
        
        await user.save();
        res.status(201).json(user);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.put('/users/:id', async (req, res) => {
    try {
        const { name, email, isTrader } = req.body;
        const user = await User.findOneAndUpdate(
            { id: req.params.id },
            { name, email, isTrader },
            { new: true }
        );
        
        if (!user) {
            return res.status(404).json({ error: 'User not found' });
        }
        
        res.json(user);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

app.delete('/users/:id', async (req, res) => {
    try {
        const user = await User.findOneAndDelete({ id: req.params.id });
        if (!user) {
            return res.status(404).json({ error: 'User not found' });
        }
        res.json({ message: 'User deleted successfully' });
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Create a subscription
app.post('/subscriptions', async (req, res) => {
    try {
        const { userId, userAccountNumber, traderId, traderAccountNumber, timestamp } = req.body;
        
        // Validate required fields
        if (!userId || !userAccountNumber || !traderId || !traderAccountNumber) {
            return res.status(400).json({ 
                error: 'Missing required fields: userId, userAccountNumber, traderId, traderAccountNumber' 
            });
        }
        
        // Check if user is a trader (cannot be a follower)
        const user = await User.findOne({ id: userId });
        if (!user) {
            return res.status(404).json({ error: 'User not found' });
        }
        
        if (user.isTrader) {
            return res.status(400).json({ error: 'Traders cannot subscribe to other traders' });
        }
        
        // Check if trader exists and is indeed a trader
        const trader = await User.findOne({ id: traderId });
        if (!trader) {
            return res.status(404).json({ error: 'Trader not found' });
        }
        
        if (!trader.isTrader) {
            return res.status(400).json({ error: 'User is not a trader' });
        }
        
        // Check if subscription already exists
        const existingSubscription = await SubscriptionModel.findOne({
            userId,
            traderId,
            active: true
        });
        
        if (existingSubscription) {
            return res.status(400).json({ error: 'Subscription already exists' });
        }
        
        // Create subscription record
        const subscription = new SubscriptionModel({
            id: uuidv4(),
            userId,
            userAccountNumber,
            traderId,
            traderAccountNumber,
            timestamp: timestamp || new Date().toISOString()
        });
        
        await subscription.save();
        
        // Add to outbox for reliable messaging
        const outboxEntry = new Outbox({
            id: uuidv4(),
            eventType: 'SUBSCRIPTION_CREATED',
            payload: {
                userId,
                userAccountNumber,
                traderId,
                traderAccountNumber,
                subscriptionId: subscription.id,
                timestamp: subscription.timestamp
            },
            occurredAt: new Date()
        });
        
        await outboxEntry.save();
        
        // Process outbox entries
        await processOutbox();
        
        res.status(201).json({
            message: 'Subscription created successfully',
            subscriptionId: subscription.id
        });
    } catch (error) {
        console.error('Error creating subscription:', error);
        res.status(500).json({ error: error.message });
    }
});

// Get subscriptions for a user (follower)
app.get('/subscriptions/user/:userId', async (req, res) => {
    try {
        const { userId } = req.params;
        const subscriptions = await SubscriptionModel.find({ 
            userId, 
            active: true 
        });
        res.json(subscriptions);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Get subscriptions for a trader
app.get('/subscriptions/trader/:traderId', async (req, res) => {
    try {
        const { traderId } = req.params;
        const subscriptions = await SubscriptionModel.find({ 
            traderId, 
            active: true 
        });
        res.json(subscriptions);
    } catch (error) {
        res.status(500).json({ error: error.message });
    }
});

// Deactivate a subscription
app.delete('/subscriptions/:id', async (req, res) => {
    try {
        const subscription = await SubscriptionModel.findOneAndUpdate(
            { id: req.params.id, active: true },
            { active: false },
            { new: true }
        );
        
        if (!subscription) {
            return res.status(404).json({ error: 'Subscription not found' });
        }
        
        // Add to outbox for reliable messaging
        const outboxEntry = new Outbox({
            id: uuidv4(),
            eventType: 'SUBSCRIPTION_DELETED',
            payload: {
                userId: subscription.userId,
                traderId: subscription.traderId,
                subscriptionId: subscription.id,
                timestamp: new Date().toISOString()
            },
            occurredAt: new Date()
        });
        
        await outboxEntry.save();
        
        // Process outbox entries
        await processOutbox();
        
        res.json({ message: 'Subscription deactivated successfully' });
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
                    topic: 'subscriptions',
                    messages: [
                        {
                            value: JSON.stringify(entry.payload),
                            key: entry.payload.userId || entry.payload.traderId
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
        console.log('Kafka producer connected for Subscription Service');
    } catch (error) {
        console.error('Failed to connect Kafka producer:', error);
    }
}

// Start the server
app.listen(PORT, () => {
    console.log(`Subscription Service running on port ${PORT}`);
    initProducer();
});

module.exports = app;