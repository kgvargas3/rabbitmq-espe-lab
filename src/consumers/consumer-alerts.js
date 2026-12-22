/**
 * -------------------------------------------------------------
 * consumer-alerts.js
 * -------------------------------------------------------------
 * Consumidor especializado para alertas (patrón campus.*.alerts).
 * Todas las sedes producen alertas y esta cola las centraliza.
 */
import amqp from 'amqplib';
import 'dotenv/config';


const RABBIT_URL = process.env.RABBIT_URL;
const QUEUE = 'campus.alerts.q';

(async () => {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  // Aseguramos la cola (debe existir por setup.js)
  await ch.assertQueue(QUEUE, { durable: true });
  console.log('Escuchando ALERTAS en', QUEUE);

  await ch.consume(QUEUE, (msg) => {
    if (!msg) return;
    const content = JSON.parse(msg.content.toString());
    console.log('ALERT:', content);
    ch.ack(msg); // confirmamos
  }, { noAck: false });
})().catch(err => {
  console.error('Alerts consumer error:', err);
  process.exit(1);
});
