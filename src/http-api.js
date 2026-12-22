/**
 * -------------------------------------------------------------
 * http-api.js
 * -------------------------------------------------------------
 * Microservicio HTTP (Express) para publicar mensajes en RabbitMQ.
 * Permite probar todo el flujo con Postman sin tocar el publisher CLI.
 *
 * Endpoints:
 *  - GET  /health                  -> simple healthcheck
 *  - POST /publicar                -> publica a campus.<sede>.<type>
 *  - POST /broadcast-alert         -> publica a campus.*.alerts
 *  - POST /fail                    -> publica a una sede con fail=true (va a DLQ)
 */
import express from 'express';
import amqp from 'amqplib';
import 'dotenv/config';


const app = express();
app.use(express.json());

const RABBIT_URL = process.env.RABBIT_URL;
const EXCHANGE = 'espe.events';

let conn; // conexión compartida
let ch;   // canal compartido para reutilizar recursos

// Devuelve un canal válido (lo crea si no existe)
async function getChannel() {
  if (ch) return ch;
  conn = await amqp.connect(RABBIT_URL);
  ch = await conn.createChannel();
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });
  return ch;
}

// Construye routing key de tópico
function buildRoutingKey(campus, type) {
  if (campus === '*') return `campus.*.${type}`; // broadcast
  return `campus.${campus}.${type}`;             // sede específica
}

// Publica un payload JSON de forma persistente
async function publishMessage(routingKey, payload) {
  const channel = await getChannel();
  channel.publish(EXCHANGE, routingKey, Buffer.from(JSON.stringify(payload)), {
    persistent: true,
    contentType: 'application/json'
  });
  // Si en el futuro usas ConfirmChannel: await channel.waitForConfirms();
}

// Healthcheck simple
app.get('/health', (req, res) => res.json({ status: 'ok' }));

/**
 * POST /publicar
 * Body:
 *  {
 *    "campus": "matriz" | "latacunga" | "santo-domingo" | "*",
 *    "type": "matricula" | "pago" | "alerts" | "...",
 *    "message": "texto...",
 *    "fail": false,
 *    "extra": { ... }   // opcional
 *  }
 */
app.post('/publicar', async (req, res) => {
  try {
    const { campus, type, message, fail = false, extra = {} } = req.body || {};
    if (!campus || !type) return res.status(400).json({ error: "Faltan 'campus' y/o 'type'." });

    const routingKey = buildRoutingKey(campus, type);
    const payload = { campus, type, message, fail, ...extra, ts: new Date().toISOString() };

    await publishMessage(routingKey, payload);
    res.json({ status: 'ok', routingKey, payload });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

/**
 * POST /broadcast-alert
 * Body: { "message": "texto..." }
 * Publica alerta para todas las sedes: campus.*.alerts
 */
app.post('/broadcast-alert', async (req, res) => {
  try {
    const message = req.body?.message ?? 'Alerta general';
    const payload = { campus: '*', type: 'alerts', message, fail: false, ts: new Date().toISOString() };

    await publishMessage('campus.*.alerts', payload);
    res.json({ status: 'ok', routingKey: 'campus.*.alerts', payload });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

/**
 * POST /fail
 * Body: { "campus": "latacunga", "type": "pago", "message": "algo" }
 * Publica un mensaje con fail=true para demostrar el flujo hacia DLQ.
 */
app.post('/fail', async (req, res) => {
  try {
    const { campus, type = 'pago', message = 'Forzado al DLQ' } = req.body || {};
    if (!campus) return res.status(400).json({ error: "Falta 'campus'." });

    const routingKey = buildRoutingKey(campus, type);
    const payload = { campus, type, message, fail: true, ts: new Date().toISOString() };

    await publishMessage(routingKey, payload);
    res.json({ status: 'ok', routingKey, payload });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: e.message });
  }
});

// Puerto por defecto 3000 (configurable vía env PORT)
const PORT = process.env.PORT;
app.listen(PORT, () => console.log(`HTTP API lista en http://localhost:${PORT}`));

// Cierre ordenado cuando mate el proceso (Ctrl+C)
process.on('SIGINT', async () => {
  try { await ch?.close(); await conn?.close(); } catch {}
  process.exit(0);
});
