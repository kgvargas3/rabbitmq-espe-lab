/**
 * -------------------------------------------------------------
 * consumer-dlq.js
 * -------------------------------------------------------------
 * Lector de Dead-Letter Queues por sede.
 * Útil para monitorear y decidir reintentos o persistencia en BD.
 */
import amqp from 'amqplib';
import 'dotenv/config';


const RABBIT_URL = process.env.RABBIT_URL;

// Lista de colas DLQ a monitorear
const DLQS = ['dlq.matriz', 'dlq.latacunga', 'dlq.santo-domingo'];

(async () => {
  const conn = await amqp.connect(RABBIT_URL);

  // Creamos un canal por DLQ para simplificar logs independientes
  for (const q of DLQS) {
    const ch = await conn.createChannel();
    await ch.assertQueue(q, { durable: true });
    console.log('Escuchando DLQ:', q);

    ch.consume(q, (msg) => {
      if (!msg) return;
      const content = JSON.parse(msg.content.toString());
      console.log(`Mensaje en DLQ (${q}):`, content);

      // Aquí podríamos:
      // - Guardar en una base de datos para auditoría
      // - Notificar a un sistema externo (email/Slack)
      // - Re-publicar al exchange original tras aplicar backoff
      ch.ack(msg);
    }, { noAck: false });
  }
})().catch(err => {
  console.error('DLQ consumer error:', err);
  process.exit(1);
});
