import { Kafka } from 'kafkajs';

interface Order {
  side: string;
  symbol: string;
  price: number;
  size: number;
}

const kafka = new Kafka({
  clientId: 'trading-app',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'trading-group' });

async function startConsumer() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  console.log('Consumer ready...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      if (!message.value) return;

      const order: Order = JSON.parse(message.value.toString());
      console.log('Received order:', order);
    }
  });
}

startConsumer().catch(console.error);
