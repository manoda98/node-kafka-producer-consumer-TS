import { Kafka } from 'kafkajs';
import readline from 'readline';

interface Order {
  side: 'BUY' | 'SELL';
  symbol: string;
  price: number;
  size: number;
}

const kafka = new Kafka({
  clientId: 'trading-app',
  brokers: ['localhost:9092']
});

const producer = kafka.producer();

async function startProducer() {
  await producer.connect();
  console.log('Producer connected. Enter: SIDE SYMBOL PRICE SIZE');

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout
  });

  rl.on('line', async (input: string) => {
    const [side, symbol, price, size] = input.split(' ');

    if (!side || !symbol || !price || !size) {
      console.log('Invalid input. Format: SIDE SYMBOL PRICE SIZE');
      return;
    }

    const order: Order = {
      side: side.toUpperCase() as 'BUY' | 'SELL',
      symbol: symbol.toUpperCase(),
      price: Number(price),
      size: Number(size)
    };

    await producer.send({
      topic: 'orders',
      messages: [{ value: JSON.stringify(order) }]
    });

    console.log('Order sent:', order);
  });
}

startProducer().catch(console.error);
