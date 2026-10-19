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
| `MessageCreatedFrame` | servidor → todas las conexiones de los miembros del servidor del canal, incluido el emisor (ver "Quién recibe qué") | Cuando la instancia recibe `chat.message.sent` del bus (para el emisor, es el mismo camino que para cualquier otro cliente — sin eco local). |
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
- **Reconexión:** backoff exponencial. El cliente no tiene que
  resuscribirse a nada: al reconectar, el servidor vuelve a suscribir la
  conexión a todos sus servidores (ver "Quién recibe qué"). **No recupera
  mensajes perdidos durante la desconexión** — eso es SCRUM-46 (historial y
  reconexión, CP2). El cliente vuelve a `OPEN` sin garantía de continuidad
  de los mensajes que se hayan emitido mientras estaba caído.
- **Cierre ordenado:** al recibir señal de shutdown, el servidor manda
  cierre WebSocket normal (código 1001, "going away") a todas las
  conexiones abiertas antes de terminar el proceso.

## Quién recibe qué

Una conexión se suscribe a **servidores**, no a canales, y no hay ningún
frame de suscripción: lo resuelve el servidor.

- **Al conectar**, `chat` suscribe la conexión a todos los servidores de los
  que el usuario es miembro activo **y que puede ver** (`VIEW_CHANNEL`), según
  su proyección local. Así recibe los mensajes (y puede mostrar no leídos) de
  todos sus servidores desde el primer momento.

  El permiso se aplica acá y no solo en el relevo: el relevo desuscribe en vivo
  a quien lo pierde, pero cualquier reconexión vuelve a tomar esta foto, y
  reconectar es lo más común. Una membresía sin bitmask queda afuera, que es el
  lado correcto al que fallar.
- **Cuando cambia el acceso** después de conectarse, la instancia que aplica
  `community.member.joined`, `.left` o `.permissions-changed` a la proyección
  publica el relevo interno `chat.membership.changed`. Todas las instancias lo
  reciben por su cola por instancia, y la que tiene al usuario conectado relee
  la proyección y lo suscribe o desuscribe de ese servidor.
- **Estar suscrito pide membresía activa y `VIEW_CHANNEL`** (ADR-0011). A
  quien le quitan ese permiso se lo desuscribe aunque siga siendo miembro, y
  si lo recupera se lo vuelve a suscribir, sin reconectar.
- **Un `MessageCreatedFrame`** le llega a todas las conexiones de los
  miembros del servidor del canal. El cliente filtra por `channelId`. Un
  canal creado después de conectarse no necesita nada: el usuario ya está
  suscripto a su servidor.

La conexión se registra antes de tomar la foto de servidores. Por eso un
relevo que llega mientras la conexión se abre nunca se pierde: o lo ve la
foto (la proyección ya estaba aplicada) o lo recibe la conexión ya
registrada.

Si la foto no se puede leer (Mongo caído), el servidor cierra el socket con
1011 para que el cliente reconecte, en vez de dejarlo abierto sin recibir
nada.

**Limitaciones aceptadas para CP1:**

- Una baja que decide otro (el dueño borra el servidor, o un ban de `mod`
  en CP2) desuscribe en vivo solo si llega un `member.left` a la proyección.
  Los bans van a entrar por el mismo relevo.
- Con **permisos por canal** (SCRUM-66, ADR-0012, diferido al CP3), un miembro
  puede no ver todos los canales de su servidor: ahí el broadcast tiene que
  filtrar por canal, o la suscripción bajar a ese nivel. Con los permisos por
  servidor del ADR-0011 no hace falta, porque la unidad del permiso y la de la
  suscripción coinciden: o se ven todos los canales del servidor o ninguno.
- **Ventana entre el cambio de permisos y el relevo.** Mientras el relevo
  viaja, alguien que acaba de perder `VIEW_CHANNEL` puede recibir un mensaje
  más. Es el mismo costo que ya se acepta cuando un miembro se va.
- **Una membresía proyectada antes de que existieran los permisos no tiene
  bitmask**, y sin bitmask no hay acceso: el usuario no se suscribe ni puede
  escribir hasta que llegue cualquier `permissions-changed` de ese servidor.

  `community` trae una migración que les crea el rol por defecto a los
  servidores viejos, pero una migración no tiene bus: no publica el evento. Así
  que al desplegar esto sobre una proyección vieja sigue habiendo un paso
  manual —reeditar un rol en cada servidor, que sí lo publica, o borrar el
  volumen de Mongo de `chat`—. Documentado también del lado de `community`.

- **Irse de un servidor borra el bitmask.** Quien vuelve a entrar no recupera
  los permisos que tenía: hacen falta los nuevos. Es a propósito, porque el
  rol por defecto pudo haber cambiado mientras no estaba.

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
   - El emisor tiene `SEND_MESSAGES` en ese servidor según el bitmask que
     publicó `community` (ADR-0011) → si no, `FORBIDDEN`. Se chequea acá y
     no solo en la interfaz: esconder la caja de mensaje evita el error, no
     la acción.
3. Si todo pasa: persiste en Mongo (índice único
   `{channelId, clientMessageId}` — un reenvío con el mismo
   `clientMessageId` no duplica, ver idempotencia más abajo).
4. Envía `MessageAckFrame` al emisor.
5. Publica `chat.message.sent` al bus.
6. Cada instancia (incluida la emisora) recibe el evento por su cola
   *por instancia* (fan-out, no cola compartida — ver
   `discordia-docs/arquitectura/eventos.md`) y manda `MessageCreatedFrame`
   a las conexiones suscriptas al servidor del canal.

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
| `FORBIDDEN` | El emisor no es miembro activo del servidor dueño del canal, o no tiene `SEND_MESSAGES` ahí (CA3, ADR-0011). | No reintentable hasta que cambie la membresía o el permiso. |
| `EMPTY_MESSAGE` | `content` vacío o solo espacios (CA2). | Reintentable con contenido no vacío. |
| `MESSAGE_TOO_LONG` | `content` excede `MAX_MESSAGE_LENGTH` (CA4). | Reintentable recortando a `details.maxLength`. |
| `INTERNAL_ERROR` | Falla leyendo la proyección o persistiendo en Mongo. | Reintentable (mismo `clientMessageId`, ver idempotencia). |

## Voz

El canal de voz no usa este WebSocket (SCRUM-51, ADR-0005). El cliente pide un
token con `POST /channels/{channelId}/voice-tokens` (ver `openapi.yaml`) y se
conecta directo a LiveKit; el audio no pasa por `chat`.

### Motivo de una salida forzada

Cuando `chat` saca a alguien de una sala, primero escribe el motivo en el
atributo `disconnectReason` del participante en LiveKit y después lo saca. Al
recibir la desconexión, el cliente lee ese atributo de su participante local y
le muestra al usuario por qué salió.

| `disconnectReason` | Cuándo lo escribe `chat` |
| --- | --- |
| `other_device` | El usuario se unió a otro canal de voz, o al mismo desde otro dispositivo. |
| `left_server` | Dejó el servidor (`community.member.left` sin `reason`, con `left` o con un valor desconocido). |
| `kicked` | Lo expulsaron (`community.member.left` con `reason: kicked`). |
| `banned` | Lo banearon (`community.member.left` con `reason: banned`). |
| `suspended` | El staff suspendió su cuenta (`identity.user.suspended`). |
| `permissions_revoked` | Perdió `VIEW_CHANNEL` o `CONNECT` en el canal (con los permisos de SCRUM-61). |
| `channel_deleted` | El canal se borró. **No se escribe**: `chat` borra la sala y el cliente lo deduce porque LiveKit informa `ROOM_DELETED`. |

**Respaldo.** Si el atributo no está (por ejemplo, porque la escritura falló
o porque el participante ya se había ido), el cliente usa la causa de
desconexión de LiveKit (`DisconnectReason`): `DUPLICATE_IDENTITY` equivale a
`other_device`, `ROOM_DELETED` a `channel_deleted`, y
`PARTICIPANT_REMOVED` sin atributo muestra un texto genérico de salida.

### Motivos que pone el cliente

Estos no los escribe `chat`; los usa el cliente para cortes propios:

| Motivo | Cuándo |
| --- | --- |
| `connection_lost` | Se perdió la conexión y la reconexión del SDK no la recuperó. |
| `app_backgrounded` | Mobile: la app pasó a segundo plano y cortó la llamada. |

## Fuera de alcance del CP1

- Recuperar mensajes emitidos durante una desconexión (SCRUM-46, CP2).
- Roles y permisos por canal (CA3 de CP1 es "miembro del servidor puede
  escribir en todos sus canales"; permisos granulares son CP2).
- AsyncAPI para unificar este documento con el catálogo de eventos —
  mejora de CP2, no lo pide la consigna.
