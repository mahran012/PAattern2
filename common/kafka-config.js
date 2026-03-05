// common/kafka-config.js
const { Kafka } = require('kafkajs');
const kafkaConfig = {
    clientId: process.env.KAFKA_CLIENT_ID || 'copy-trading-platform',
    brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(',') : ['localhost:9092']
};

const kafka = new Kafka(kafkaConfig);
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || 'copy-trading-group' });

module.exports = {
    kafka,
    producer,
    consumer
};