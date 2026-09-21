# Protocolo de tiempo real de `chat`

> Complementa a [`openapi.yaml`](../openapi.yaml), que define el handshake
> (`GET /api/v1/ws`) y la forma de cada frame como `components/schemas`.
> Acá va la semántica: cuándo va cada frame, la máquina de estados y los
> códigos de error. Decisión de fondo (por qué el proxy pasa por el gateway
> y no es una excepción al asíncrono-por-defecto): ADR-0008 en
> `discordia-docs/adr/`.

## Camino del mensaje

```
cliente --(frame message.send)--> gateway --> chat[A]
                                              |  valida (miembro? vacío? largo?)
                                              |  persiste en Mongo
                                              |  ack al emisor
                                              |  publica chat.message.sent
                                              v
                                             bus
                                    /         |         \
                                chat[A]    chat[B]    chat[C]
                                   |          |          |
                              sus clientes conectados a cada instancia
                        (el emisor recibe el message.created acá, no antes)
```

El gateway termina el JWT y reenvía frames sin interpretarlos (es un caño,
sigue haciendo rate limiting). La instancia de `chat` que tiene el socket
del emisor es la única que valida, persiste y hace de origen del evento;
las demás instancias se enteran por el bus, igual que la propia instancia
emisora en su rol de suscriptora.

## Los cuatro frames

| Frame | Dirección | Cuándo |
| --- | --- | --- |
| `MessageSendFrame` | cliente → servidor | El usuario manda un mensaje. |
| `MessageAckFrame` | servidor → emisor | Justo después de persistir en Mongo, antes del round-trip por el bus. Confirma `clientMessageId` → `messageId`. |
| `MessageCreatedFrame` | servidor → todos los suscriptos al canal, incluido el emisor | Cuando la instancia recibe `chat.message.sent` del bus (para el emisor, es el mismo camino que para cualquier otro cliente — sin eco local). |
| `ErrorFrame` | servidor → emisor | Si `MessageSendFrame` no pasa validación. Siempre síncrono, nunca pasa por el bus. |

**Por qué existen dos confirmaciones distintas para el emisor** (`ack` y
`created`, en vez de una sola): separar "ya lo guardé" de "ya es visible
para todos" evita que la UI necesite esperar el round-trip completo del
fan-out multiinstancia solo para sacar el estado de "enviando". La regla de
que el emisor no tiene un camino especial para verse a sí mismo (sección de
fan-out, no hay eco local) sigue intacta: `MessageAckFrame` no pinta el
mensaje en la lista, solo resuelve el estado de envío; lo único que lo pinta
es `MessageCreatedFrame`, y ese sí viaja igual para todos.

## Máquina de estados de la conexión

```
                 handshake OK (101)
   ┌──────────┐ ─────────────────────► ┌──────┐
   │CONNECTING│                        │ OPEN │
   └──────────┘ ◄───────────────────── └──────┘
        │           401/403, no hay socket   │  ▲
        │                                    │  │ pong recibido
        │           reconexión con backoff   │  │ antes del deadline
        ▼                                    ▼  │
   ┌───────────┐                        ┌─────────────┐
   │RECONNECTING│ ◄───────────────────  │ esperando   │
   └───────────┘   deadline de pong      │ pong (ping) │
        │           vencido / socket     └─────────────┘
        │           cerrado por el otro lado
        ▼
   (vuelve a CONNECTING)
```

- **Heartbeat:** ping/pong a nivel WebSocket (no son frames de la tabla de
  arriba). Si no llega `pong` antes del deadline, la conexión se considera
  muerta y se cierra del lado servidor.
- **Reconexión:** backoff exponencial, resuscripción a los canales que el
  cliente tenía abiertos. **No recupera mensajes perdidos durante la
  desconexión** — eso es SCRUM-46 (historial y reconexión, CP2). El cliente
  vuelve a `OPEN` sin garantía de continuidad de los mensajes que se hayan
  emitido mientras estaba caído.
- **Cierre ordenado:** al recibir señal de shutdown, el servidor manda
  cierre WebSocket normal (código 1001, "going away") a todas las
  conexiones abiertas antes de terminar el proceso.

## Ciclo de vida de un `MessageSendFrame`

1. Llega por el socket del emisor.
2. Validación local, en orden, todo síncrono sobre el mismo socket. Primero
   van las validaciones del contenido, que no hacen I/O, y después la
   autorización, que lee la proyección en Mongo:
   - `content` no vacío (CA2) → si no, `EMPTY_MESSAGE`.
   - `content` no excede `MAX_MESSAGE_LENGTH` (CA4) → si no,
     `MESSAGE_TOO_LONG` con `details.maxLength`.
   - `channelId` existe y no está borrado en la proyección local →
     si no, `CHANNEL_NOT_FOUND`.
   - El emisor es miembro activo del servidor dueño del canal (proyección
     local de autorización, CA3) → si no, `FORBIDDEN`.
3. Si todo pasa: persiste en Mongo (índice único
   `{channelId, clientMessageId}` — un reenvío con el mismo
   `clientMessageId` no duplica, ver idempotencia más abajo).
4. Envía `MessageAckFrame` al emisor.
5. Publica `chat.message.sent` al bus.
6. Cada instancia (incluida la emisora) recibe el evento por su cola
   *por instancia* (fan-out, no cola compartida — ver
   `discordia-docs/arquitectura/eventos.md`) y manda `MessageCreatedFrame`
   a sus clientes conectados y suscriptos a ese canal.

Si Mongo falla en el paso 3, el mensaje se rechaza con `INTERNAL_ERROR` y no
se publica nada al bus. Si el publish del paso 5 falla, el emisor ya tiene
su ack: el mensaje queda persistido pero nadie recibe `MessageCreatedFrame`
(es el mismo costo que acepta el "sin eco local" si el bus se cae). Se
loguea con su `correlationId`, y el historial de SCRUM-46 lo recupera.

## Idempotencia del reenvío

Si el cliente reintenta un `MessageSendFrame` con el mismo `clientMessageId`
(por ejemplo, no vio el `ack` a tiempo y reenvía por las dudas), el índice
único de Mongo rechaza el insert duplicado. El servidor responde con el
`MessageAckFrame` del mensaje ya existente (mismo `messageId`, mismo
`createdAt`), no con un error — desde la perspectiva del cliente, reenviar
es seguro.

El reenvío **no vuelve a publicar** `chat.message.sent`: el envío original
ya lo publicó, y un segundo evento para el mismo mensaje llevaría otro
`eventId`, así que ningún consumer lo deduplicaría.

`createdAt` va en UTC con precisión de milisegundos, que es con la que Mongo
guarda las fechas. Así el `createdAt` de un ack nuevo y el de un reenvío,
que se lee de Mongo, son iguales.

## Códigos de error

| `code` | Cuándo | ¿Bloquea el envío para siempre o es reintentable? |
| --- | --- | --- |
| `CHANNEL_NOT_FOUND` | El canal no existe o está borrado en la proyección local. | No reintentable con el mismo `channelId`. |
| `FORBIDDEN` | El emisor no es miembro activo del servidor dueño del canal (CA3). | No reintentable hasta que cambie la membresía. |
| `EMPTY_MESSAGE` | `content` vacío o solo espacios (CA2). | Reintentable con contenido no vacío. |
| `MESSAGE_TOO_LONG` | `content` excede `MAX_MESSAGE_LENGTH` (CA4). | Reintentable recortando a `details.maxLength`. |
| `INTERNAL_ERROR` | Falla leyendo la proyección o persistiendo en Mongo. | Reintentable (mismo `clientMessageId`, ver idempotencia). |

## Fuera de alcance del CP1

- Recuperar mensajes emitidos durante una desconexión (SCRUM-46, CP2).
- Roles y permisos por canal (CA3 de CP1 es "miembro del servidor puede
  escribir en todos sus canales"; permisos granulares son CP2).
- AsyncAPI para unificar este documento con el catálogo de eventos —
  mejora de CP2, no lo pide la consigna.
