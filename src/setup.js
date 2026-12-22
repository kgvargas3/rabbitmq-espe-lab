/**
 * -------------------------------------------------------------
 * setup.js
 * -------------------------------------------------------------
 * Crea toda la topología de RabbitMQ para el laboratorio ESPE:
 * - Exchange de tópicos "espe.events" para enrutar por sede y tipo de evento.
 * - Dead-Letter Exchange "espe.dlx" para manejar mensajes fallidos.
 * - Colas por sede (matriz, latacunga, santo-domingo) con DLQ asociada.
 * - Cola transversal de "alerts" (suscrita a campus.*.alerts).
 *
 * Conceptos:
 * - durable: true -> la definición sobrevive reinicios.
 * - mensajes persistentes (los publica el emisor con delivery_mode 2).
 * - DLQ: una cola especial donde caen mensajes rechazados o expirados.
 */
import amqp from 'amqplib';
import 'dotenv/config';


// URL de conexión AMQP. Se corresponde con lo que expone Docker Compose.
const RABBIT_URL = process.env.RABBIT_URL;

// Exchange principal para eventos de ESPE (topic = enruta por patrón).
const EVENTS_EXCHANGE = 'espe.events';

// Exchange para Dead Letters (mensajes rechazados/expirados).
const DLX_EXCHANGE = 'espe.dlx';

// Definición de colas por sede, cada una con su routing key de DLQ.
const campusQueues = [
  // campus.matriz.q recibirá todo lo que sea campus.matriz.#
  { name: 'campus.matriz.q', binding: 'campus.matriz.#', dlq: 'dlq.matriz' },
  { name: 'campus.latacunga.q', binding: 'campus.latacunga.#', dlq: 'dlq.latacunga' },
  { name: 'campus.santo-domingo.q', binding: 'campus.santo-domingo.#', dlq: 'dlq.santo-domingo' }
];

// Cola transversal para alertas: campus.*.alerts (todas las sedes).
const auxQueues = [
  { name: 'campus.alerts.q', binding: 'campus.*.alerts' }
];

// Definición de las colas DLQ (una por sede) enlazadas al DLX.
const dlqQueues = [
  { name: 'dlq.matriz', binding: 'dlq.matriz' },
  { name: 'dlq.latacunga', binding: 'dlq.latacunga' },
  { name: 'dlq.santo-domingo', binding: 'dlq.santo-domingo' }
];

(async () => {
  // 1) Conexión y canal
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createChannel();

  // 2) Declaración de exchanges (durables -> sobreviven reinicios)
  await ch.assertExchange(EVENTS_EXCHANGE, 'topic', { durable: true });
  await ch.assertExchange(DLX_EXCHANGE, 'topic', { durable: true });

  // 3) Colas por sede con DLX configurado
  for (const q of campusQueues) {
    await ch.assertQueue(q.name, {
      durable: true, // la cola es persistente
      arguments: {
        // Configuramos la DLX: hacia dónde irán los mensajes rechazados
        'x-dead-letter-exchange': DLX_EXCHANGE,
        // routing key que usaremos cuando el mensaje vaya a DLX
        'x-dead-letter-routing-key': q.dlq
        // (Opcional) x-message-ttl: TTL para expiración automática
      }
    });
    // Binding de la cola con el exchange por patrón de routing
    await ch.bindQueue(q.name, EVENTS_EXCHANGE, q.binding);
  }

  // 4) Cola transversal de alertas
  for (const q of auxQueues) {
    await ch.assertQueue(q.name, { durable: true });
    await ch.bindQueue(q.name, EVENTS_EXCHANGE, q.binding);
  }

  // 5) Colas DLQ (una por sede) enlazadas al DLX
  for (const q of dlqQueues) {
    await ch.assertQueue(q.name, { durable: true });
    await ch.bindQueue(q.name, DLX_EXCHANGE, q.binding);
  }

  console.log('Setup completo: exchanges, colas, bindings y DLQs creadas.');
  await ch.close();
  await conn.close();
})().catch(err => {
  console.error('Setup error:', err);
  process.exit(1);
});
