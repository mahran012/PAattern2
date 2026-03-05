// common/models.js

// Shared models for the copy trading platform
const { v4: uuidv4 } = require('uuid');

class TradeSignal {
    constructor(traderId, symbol, side, quantity, price, timestamp) {
        this.id = uuidv4();
        this.traderId = traderId;
        this.symbol = symbol;
        this.side = side; // BUY or SELL
        this.quantity = quantity;
        this.price = price;
        this.timestamp = timestamp || new Date().toISOString();
        this.status = 'PENDING'; // PENDING, EXECUTED, FAILED
    }
}

class Subscription {
    constructor(userId, userAccountNumber, traderId, traderAccountNumber, timestamp) {
        this.id = uuidv4();
        this.userId = userId; // Follower
        this.userAccountNumber = userAccountNumber;
        this.traderId = traderId;
        this.traderAccountNumber = traderAccountNumber;
        this.timestamp = timestamp || new Date().toISOString();
        this.active = true;
    }
}

class Order {
    constructor(traderId, accountId, symbol, side, quantity, price, timestamp) {
        this.id = uuidv4();
        this.traderId = traderId;
        this.accountId = accountId;
        this.symbol = symbol;
        this.side = side;
        this.quantity = quantity;
        this.price = price;
        this.timestamp = timestamp || new Date().toISOString();
        this.status = 'PENDING';
    }
}

class Transaction {
    constructor(accountId, type, amount, symbol, quantity, price, timestamp) {
        this.id = uuidv4();
        this.accountId = accountId;
        this.type = type; // DEPOSIT, WITHDRAWAL, TRADE_BUY, TRADE_SELL
        this.amount = amount;
        this.symbol = symbol;
        this.quantity = quantity;
        this.price = price;
        this.timestamp = timestamp || new Date().toISOString();
    }
}

class Account {
    constructor(userId, accountNumber, initialBalance = 0) {
        this.id = uuidv4();
        this.userId = userId;
        this.accountNumber = accountNumber;
        this.balance = initialBalance;
        this.securities = {}; // { symbol: quantity }
        this.createdAt = new Date().toISOString();
    }
}

module.exports = {
    TradeSignal,
    Subscription,
    Order,
    Transaction,
    Account
};