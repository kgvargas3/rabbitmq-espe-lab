# Laboratorio de Servidor de Colas con RabbitMQ (ESPE)

**Contexto:** Universidad de las Fuerzas Armadas ESPE con sedes: **matriz**, **latacunga** y **santo-domingo**.  
Aplicamos **emisor (publisher)**, **consumidores (subscribers)**, **colas vs. tópicos**, **persistencia** y **Dead-Letter Queues (DLQ)**.

---

## Objetivos
1. Configurar un **servidor de colas** con RabbitMQ y su UI de administración.
2. Implementar un **intercambio de tópicos** para enrutar mensajes por sede y tipo de evento.
3. Garantizar **persistencia** (exchanges/queues durables y mensajes persistentes + publisher confirms).
4. Implementar **Dead-Letter Queues** para mensajes fallidos y practicar su monitoreo/recuperación.

## Arquitectura
- **Exchange** `espe.events` (tipo `topic`)
- **Colas por sede** (suscriptores):
  - `campus.matriz.q` ← `campus.matriz.#`
  - `campus.latacunga.q` ← `campus.latacunga.#`
  - `campus.santo-domingo.q` ← `campus.santo-domingo.#`
- **Cola transversal de alertas**: `campus.alerts.q` ← `campus.*.alerts`
- **Dead-Letter Exchange**: `espe.dlx` con DLQs:
  - `dlq.matriz`, `dlq.latacunga`, `dlq.santo-domingo`

## Requisitos
- Docker + Docker Compose
- Node.js 18+

## 1) Levantar RabbitMQ
```bash
docker compose up -d
# UI: http://localhost:15672  (user: espe / pass: espe123)
```

## 2) Instalar dependencias
```bash
npm i
```

## 3) Crear topología (exchanges, colas, bindings y DLQ)
```bash
npm run setup
```

## 4) Ejecutar consumidores (en terminales separadas)
```bash
npm run consume:matriz
npm run consume:latacunga
npm run consume:santo
npm run consume:alerts
npm run consume:dlq
```

## 5) Publicar mensajes (emisor)
Ejemplos de enrutamiento por **tópico** (`campus.<sede>.<tipo>`):

```bash
# Evento general por sede
npm run publish -- -c matriz -t matricula -m "Nueva matrícula en Matriz"
npm run publish -- -c latacunga -t pago -m "Pago de aranceles en Latacunga"
npm run publish -- -c santo-domingo -t biblioteca -m "Reserva de sala en Santo Domingo"

# Broadcast de ALERTA a todas las sedes (suscriptor comodín campus.*.alerts)
npm run publish -- -c * -t alerts -m "Corte de energía programado"

# Forzar un fallo para demostrar DLQ (fail=true)
npm run publish -- -c matriz -t pago -m "Transacción inválida" --fail
```

Verás en consola:
- Consumidores de sede mostrando `Received` y luego `ACK`.
- Si `--fail`, el consumidor **rechaza** y el mensaje cae en su **DLQ** correspondiente (ver en `consume:dlq`).

## 6) Persistencia: prueba rápida
- Publica varios mensajes.
- **Reinicia** RabbitMQ: `docker compose restart rabbitmq`
- Observa que las colas y mensajes pendientes se conservan gracias a `durable:true` y `persistent:true`.

## 7) UI de Administración
- Pestañas **Exchanges** y **Queues**: verifica `espe.events`, `espe.dlx` y las colas creadas.
- En una cola, usa **Get messages** para inspeccionar manualmente.
- Observa los **bindings** y el flujo hacia **DLQ** cuando hay rechazo.

## 8) Retos / Extensiones
- Añade **TTL** a colas (argumento `x-message-ttl`) para enviar expirados a DLQ.
- Implementa **reintentos**: un consumidor de DLQ que re-publica a `espe.events` con un encabezado `x-retry`.
- Agrega **publisher confirms** (ya incluidos) + **idempotencia** en consumidores.
- Exporta métricas con el plugin **prometheus** de RabbitMQ.

---

## Probar con Postman (HTTP API)

1) Levanta la API:
```bash
npm run start:api
# http://localhost:3000/health → {"status":"ok"}
```

2) **POST** `http://localhost:3000/publicar`
```json
{
  "campus": "matriz",
  "type": "matricula",
  "message": "Matricula vía Postman",
  "fail": false,
  "extra": { "estudianteId": 12345 }
}
```

3) **POST** `http://localhost:3000/broadcast-alert`
```json
{ "message": "Corte de energía programado" }
```

4) **POST** `http://localhost:3000/fail`
```json
{ "campus": "latacunga", "type": "pago", "message": "Pago inválido" }
```

> Observa los consumidores en consola. Los mensajes con `fail: true` irán a su **DLQ**.

**Alternativa sin API** (management HTTP):
`POST http://localhost:15672/api/exchanges/%2f/espe.events/publish` (Basic Auth: `espe` / `espe123`).

---

## Notas para estudiantes
- `package.json` no tiene comentarios porque **JSON no los soporta**; revisa los scripts ahí y la explicación detallada en los comentarios del código y en este README.
- Asegúrate de ejecutar `npm run setup` **una sola vez** por entorno (o cuando cambie la topología).
- Si cambias credenciales o puertos, actualiza `RABBIT_URL` en los archivos `.js` o define la variable de entorno `RABBIT_URL`.
