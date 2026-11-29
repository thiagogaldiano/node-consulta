import { createApp, parseOrder } from './app.js';
import Redis from 'ioredis';
import { Kafka } from 'kafkajs';
import mysql from 'mysql2/promise';

const { KAFKA_BROKER, MYSQL_HOST, MYSQL_PASSWORD, REDIS_HOST, REDIS_PASSWORD } = process.env;
const db = mysql.createPool({
  host: MYSQL_HOST,
  user: 'app',
  database: 'app',
  password: MYSQL_PASSWORD,
  connectionLimit: 4,
});
const cache = new Redis({
  host: REDIS_HOST,
  password: REDIS_PASSWORD,
  enableOfflineQueue: false,
  commandTimeout: 500,
});
cache.on('error', error => console.error('Redis:', error.message));

const kafka = new Kafka({ clientId: 'demo-node-consulta', brokers: [KAFKA_BROKER] });
const consumer = kafka.consumer({ groupId: 'demo-node-consulta' });
const producer = kafka.producer({ allowAutoTopicCreation: false });
const metrics = { ok: 0, failed: 0 };

async function findOrder(id) {
  const key = `demo:pedido:${id}`;
  const cached = await cache.get(key).catch(() => null);
  if (cached) {
    return { pedido: JSON.parse(cached), origem: 'redis' };
  }

  const [rows] = await db.execute('SELECT id, produto, status FROM demo_pedidos WHERE id = ?', [id]);
  const pedido = rows[0];
  if (!pedido) return null;
  await cache.set(key, JSON.stringify(pedido), 'EX', 60).catch(() => {});
  return { pedido, origem: 'mysql' };
}

await db.execute(`CREATE TABLE IF NOT EXISTS demo_pedidos (
  id CHAR(32) PRIMARY KEY, produto VARCHAR(120) NOT NULL, status VARCHAR(20) NOT NULL
) DEFAULT CHARSET=utf8mb4`);

consumer.on(consumer.events.CRASH, ({ payload }) => {
  if (!payload.restart) process.exit(1);
});
await producer.connect();
await consumer.connect();
await consumer.subscribe({ topic: 'demo.pedidos.processados', fromBeginning: true });
await consumer.run({
  eachMessage: async ({ partition, message }) => {
    const order = parseOrder(message.value);
    if (!order) {
      metrics.failed++;
      console.error(`Mensagem inválida partição=${partition} offset=${message.offset}`);
      return;
    }

    try {
      // O ID é a chave primária. Se o Kafka reenviar o pedido, a mesma linha é preservada.
      await db.execute(
        'INSERT INTO demo_pedidos (id, produto, status) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE id = id',
        [order.id, order.produto, order.status],
      );
      metrics.ok++;
      console.log(`pedido persistido id=${order.id}`);
    } catch (error) {
      metrics.failed++;
      console.error('Falha ao persistir:', error.message);
      throw error;
    }

    await producer.send({
      topic: 'demo.pedidos.persistidos',
      acks: -1,
      messages: [{ key: order.id, value: JSON.stringify({ id: order.id, status: 'persistido' }) }],
    });
    console.log(`confirmação de persistência publicada id=${order.id}`);
  },
});
const server = createApp(findOrder, metrics).listen(8080, '0.0.0.0');

for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    server.close();
    await consumer.disconnect();
    await producer.disconnect();
    cache.disconnect();
    await db.end();
  });
}
