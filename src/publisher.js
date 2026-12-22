/**
 * -------------------------------------------------------------
 * publisher.js
 * -------------------------------------------------------------
 * Emisor de mensajes hacia el exchange "espe.events".
 * Soporta flags:
 *  -c/--campus: matriz | latacunga | santo-domingo | *
 *  -t/--type  : tipo de evento (alerts, pago, matricula, etc.)
 *  --fail     : forzar fallo para testear DLQ (el consumidor lo rechazará)
 *  -m/--msg   : mensaje textual
 *
 * Persistencia:
 * - Publicamos con "persistent: true" para que el broker persista el mensaje.
 * - Usamos "ConfirmChannel" y "waitForConfirms" para confirmar publicación.
 */
import amqp from 'amqplib';
import yargs from 'yargs';
import { hideBin } from 'yargs/helpers';
import 'dotenv/config';


// Parseo de argumentos desde CLI con yargs
const argv = yargs(hideBin(process.argv))
  .option('campus', { alias: 'c', type: 'string', demandOption: true, choices: ['matriz','latacunga','santo-domingo','*'], describe: 'Destino del mensaje' })
  .option('type', { alias: 't', type: 'string', default: 'evento', describe: 'Tipo de mensaje (alerts, pago, matricula, etc.)' })
  .option('fail', { type: 'boolean', default: false, describe: 'Forzar fallo para DLQ' })
  .option('msg', { alias: 'm', type: 'string', default: 'Hola ESPE', describe: 'Contenido' })
  .help()
  .argv;

// Conexión a RabbitMQ
const RABBIT_URL = process.env.RABBIT_URL;
const EXCHANGE = 'espe.events';

// Helper para construir la routing key de tópico
function rk(campus, type) {
  // Broadcast: campus.*.<type>
  if (campus === '*') return `campus.*.${type}`;
  // Por sede: campus.<sede>.<type>
  return `campus.${campus}.${type}`;
}

(async () => {
  // Canal con confirmaciones de publicación (publisher confirms)
  const conn = await amqp.connect(RABBIT_URL);
  const ch = await conn.createConfirmChannel();
  await ch.assertExchange(EXCHANGE, 'topic', { durable: true });

  // Cuerpo del mensaje
  const payload = {
    campus: argv.campus,
    type: argv.type,
    message: argv.msg,
    fail: argv.fail,        // si es true, el consumidor rechazará y caerá a DLQ
    ts: new Date().toISOString()
  };

  const routingKey = rk(argv.campus, argv.type);

  // Publicación persistente
  ch.publish(EXCHANGE, routingKey, Buffer.from(JSON.stringify(payload)), {
    persistent: true, // modo persistente (delivery_mode 2)
    contentType: 'application/json'
  });

  // Esperamos confirmación del broker
  await ch.waitForConfirms();
  console.log(`Enviado a ${routingKey}:`, payload);

  await ch.close();
  await conn.close();
})().catch(err => {
  console.error('Publish error:', err);
  process.exit(1);
});
