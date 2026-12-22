/**
 * -------------------------------------------------------------
 * Plantilla base de consumidor para colas de sede.
 * -------------------------------------------------------------
 * Lee mensajes de una cola, valida si deben fallar (payload.fail)
 * y en caso afirmativo los RECHAZA -> van a DLQ gracias a la topología.
 * Si no fallan, procesa y hace ACK.
 */
import amqp from 'amqplib';
import 'dotenv/config';


// URL de conexión (usa las credenciales del docker-compose)
const RABBIT_URL = process.env.RABBIT_URL;

// Nombre de la cola inyectado en build (replace)
const QUEUE = 'campus.santo-domingo.q';

(async () => {
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  // Aseguramos que la cola exista y sea durable (debería existir por setup.js)
  await ch.checkQueue(QUEUE, { durable: true });
  console.log('Escuchando en', QUEUE);

  // Consumimos con ACK manual (noAck: false)
  await ch.consume(QUEUE, async (msg) => {
    if (!msg) return;

    // Parse del JSON que envía el publisher o la API
    const content = JSON.parse(msg.content.toString());
    console.log('Recibido:', content);

    // Regla de simulación: si "fail" es true, rechazamos (sin requeue)
    if (content.fail) {
      console.log('Rechazado (irá a DLQ):', content);
      ch.reject(msg, false); // false -> NO requeue -> pasa al DLX/DLQ
      return;
    }

    // Simulamos trabajo asíncrono
    await new Promise(r => setTimeout(r, 5000));
    ch.ack(msg); // confirmamos procesamiento
    console.log('ACK:', content);
  }, { noAck: false });
})().catch(err => {
  console.error('Consumer error:', err);
  process.exit(1);
});
