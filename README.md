# Pedidos y puntos de fidelidad

Un laboratorio de Java 21, Spring Boot, Kafka y PostgreSQL. **Pedidos** registra compras con un outbox transaccional. **Fidelidad** consume los eventos y suma un punto por cada euro completo mediante un inbox transaccional. Reprocesar el evento de un pedido de 12,50 € conserva sus 12 puntos.

## Arranque local

Con Docker y Compose activos, ejecuta desde la raíz:

```bash
docker compose up --build -d
```

Crea un pedido y consulta el saldo del mismo cliente:

```bash
curl -i http://localhost:8081/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"f31650b7-7789-4638-95b2-0ae69adbcace","totalCents":1250}'

curl http://localhost:8082/customers/f31650b7-7789-4638-95b2-0ae69adbcace/points
```

El POST devuelve HTTP `201` con `orderId`. La consulta puede devolver 0 hasta que Fidelidad procese el evento. Al completarse devuelve 12 puntos. Repetir el POST crea un segundo pedido. Para reproducir la entrega de **un mismo evento**, ejecuta [el test de duplicados](#tests-de-integración).

`docker compose down` detiene el laboratorio y conserva los datos en volúmenes.

## Arquitectura y contrato de eventos

Pedidos y Fidelidad son dos servicios Spring Boot que comparten una base de datos PostgreSQL. Pedidos escribe en el esquema `sales` y Fidelidad en `loyalty`. Cada servicio ejecuta sus propias migraciones Flyway. La arquitectura hexagonal sitúa las reglas de negocio en `domain`, los casos de uso y sus puertos en `application` y los adaptadores HTTP, JDBC y Kafka en `infrastructure`.

El módulo `event-contracts` contiene [OrderCreatedV1.avsc](event-contracts/src/main/avro/OrderCreatedV1.avsc). Maven genera en `com.kafkalab.events` el DTO Java que usan ambos adaptadores. Pedidos publica el evento como Avro binario en formato *single-object encoding* en `orders.created.v1`. Fidelidad también puede leer mensajes Avro publicados antes del cambio de namespace. Si conviven ambas versiones, actualiza Fidelidad antes que Pedidos.

## Patrones implementados

### Transactional Outbox

Al aceptar un pedido, Pedidos genera un `eventId` y guarda la compra en `sales.orders` y los bytes del evento en `sales.outbox` dentro de la misma transacción de PostgreSQL. El POST devuelve `201 Created` después del commit. Si falla la escritura del outbox, también se revierte la compra.

Un publicador programado toma una fila pendiente con `FOR UPDATE SKIP LOCKED`. El bloqueo evita que dos publicadores tomen la misma fila al mismo tiempo. Tras recibir la confirmación de Kafka, el publicador rellena `published_at`. Si Kafka acepta el mensaje y el proceso falla antes de guardar esa marca, la fila sigue pendiente. El siguiente intento vuelve a publicar los mismos bytes con el mismo `eventId`. El flujo admite entrega **al menos una vez**.

### Transactional Inbox

Fidelidad lee el evento desde Kafka e intenta registrar su `eventId` en `loyalty.inbox`. Si la inserción es nueva, suma los puntos en `loyalty.customer_points` mediante un `UPSERT`. El registro del inbox y la actualización del saldo se confirman juntos en PostgreSQL. Si falla la suma, la transacción revierte también el registro del inbox y el siguiente intento puede aplicar el evento.

El consumidor confirma el offset de Kafka después del commit en PostgreSQL. Si el proceso cae entre ambos pasos, Kafka puede volver a entregar el evento. Ante un fallo de procesamiento, el consumidor reintenta cada segundo. Un registro inválido detiene el avance de su partición y deja la causa en el log.

### Consumidor idempotente por clave de evento

El `eventId` es un UUID que identifica un evento concreto. Se guarda como clave primaria en `sales.outbox`, viaja en el cuerpo Avro y se usa también como clave del mensaje Kafka. Fidelidad comprueba que la clave Kafka coincide con el `eventId` del cuerpo.

La clave primaria de `loyalty.inbox` y el `INSERT … ON CONFLICT DO NOTHING` garantizan que solo una entrega pueda registrar el evento. Si la inserción afecta a cero filas, el consumidor omite la suma y confirma el offset de esa entrega. Así, un pedido de 12,50 € suma 12 puntos aunque su evento llegue varias veces. Otro pedido del mismo importe genera otro `eventId` y eleva el saldo a 24 puntos.

## Tests de integración

Con JDK 21, Maven y acceso a Docker, ejecuta desde la raíz:

```bash
mvn verify
```

Maven Failsafe y Testcontainers arrancan ambos servicios en puertos libres contra un PostgreSQL y un Kafka desechables. La suite se ejecuta de forma independiente de Docker Compose y cubre estos escenarios.

| Escenario | Resultado esperado |
| --- | --- |
| Publicación Avro y entrega duplicada | El evento se decodifica con el DTO generado. El saldo pasa de 0 a 12 y sigue en 12 tras confirmar el offset del duplicado. Un segundo pedido lo eleva a 24. |
| Evento Avro con la huella anterior | Fidelidad reconoce el evento histórico y suma los puntos. |
| Fallo al insertar en el outbox | La transacción revierte la compra y el evento. |
| Fallo al marcar el outbox tras publicar | El reenvío conserva la clave y los bytes originales. Fidelidad suma los puntos una sola vez. |
| Fallo al actualizar el saldo | El inbox se revierte y el offset queda pendiente. El reintento aplica los puntos una vez y confirma el offset. |

Para ejecutar solo el test de duplicados:

```bash
mvn -pl integration-tests -am '-Dit.test=OrdersLoyaltyIT#decodesAvroAndCreditsEachEventOnlyOnce' verify
```
