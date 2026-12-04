# Protocolo de tiempo real de `chat`

> Complementa a [`openapi.yaml`](../openapi.yaml), que define el handshake
> (`GET /api/v1/ws`) y la forma de cada frame como `components/schemas`.
> Acá va la semántica: cuándo va cada frame, la máquina de estados y los
> códigos de error y de cierre. Decisión de fondo (por qué el proxy pasa por el gateway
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

## Los frames

| Frame | Dirección | Cuándo |
| --- | --- | --- |
| `MessageSendFrame` | cliente → servidor | El usuario manda un mensaje. Incluye `attachments?: AttachmentFrame[]` con los archivos adjuntos (SCRUM-48): cada objeto lleva `url` (devuelta por `POST /api/v1/files/upload`), `filename` y `contentType`. |
| `MessageAckFrame` | servidor → emisor | Justo después de persistir en Mongo, antes del round-trip por el bus. Confirma `clientMessageId` → `messageId`. |
| `MessageCreatedFrame` | servidor → todas las conexiones de los miembros del servidor del canal, incluido el emisor (ver "Quién recibe qué") | Cuando la instancia recibe `chat.message.sent` del bus (para el emisor, es el mismo camino que para cualquier otro cliente — sin eco local). Incluye `attachments?: AttachmentFrame[]` si el mensaje tenía adjuntos. |
| `InvalidateFrame` | servidor → los suscriptos a un servidor, o todas las conexiones de un usuario (ver "Avisos de UI") | Cuando cambió algo de `community` o `identity` que el cliente tiene cargado. No lleva el dato: el cliente lo vuelve a pedir por HTTP. |
| `ReadStateUpdatedFrame` | servidor → todas las conexiones del usuario (ver "Estado de lectura") | Cuando el usuario marcó algo como leído desde cualquiera de sus sesiones. Lleva el dato. |
| `NotificationSettingsUpdatedFrame` | servidor → todas las conexiones del usuario (ver "Preferencias de notificación") | Cuando el usuario cambió o borró un ajuste de notificación desde cualquiera de sus sesiones. Lleva el dato. |
| `MessageReactionsFrame` | servidor → todas las conexiones de los miembros del servidor del canal, incluido quien reaccionó (ver "Reacciones") | Cuando cambian las reacciones de un mensaje. Lleva la lista completa. |
| `MentionFrame` | servidor → cada usuario mencionado, o los miembros del servidor con `@everyone` (ver "Menciones") | Cuando se guarda un mensaje que menciona al usuario. Sale después del `message.created`. No lleva contenido. |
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

Hay una salida que no vuelve: el servidor puede cerrar el socket con un
código terminal (4400–4499, hoy solo 4403) y el cliente no reconecta.

```
   ┌──────┐   close frame 4403        ┌────────────────────┐
   │ OPEN │ ────────────────────────► │ CLOSED (terminal)  │
   └──────┘   cuenta suspendida       └────────────────────┘
                                       sin reconexión
```

- **Heartbeat:** ping/pong a nivel WebSocket (no son frames de la tabla de
  arriba). Si no llega `pong` antes del deadline, la conexión se considera
  muerta y se cierra del lado servidor.
- **Reconexión:** backoff exponencial. El cliente no tiene que
  resuscribirse a nada: al reconectar, el servidor vuelve a suscribir la
  conexión a todos sus servidores (ver "Quién recibe qué"). Al volver a
  `OPEN`, el cliente recupera los mensajes perdidos durante la desconexión
  via HTTP (ver "Historial y reconexión sin pérdida de mensajes").
- **Cierre ordenado:** al recibir señal de shutdown, el servidor manda
  cierre WebSocket normal (código 1001, "going away") a todas las
  conexiones abiertas antes de terminar el proceso.
- **Cierre terminal:** si el staff suspende la cuenta, el servidor cierra
  los sockets del usuario con 4403 (ver "Códigos de cierre"). El cliente no
  reconecta: el gateway ya rechaza el token en el handshake.

## Quién recibe qué

Una conexión se suscribe a **servidores**, no a canales, y no hay ningún
frame de suscripción: lo resuelve el servidor. Tiene dos suscripciones por
servidor (ADR-0019):

| Suscripción | Quién está | Qué recibe |
| --- | --- | --- |
| De mensajes | Miembros activos con `VIEW_CHANNEL` | Frames con datos: mensajes y participantes de voz |
| De avisos | Todos los miembros activos | Los `invalidate` con alcance de servidor |

- **Al conectar**, `chat` suscribe la conexión a todos los servidores de los
  que el usuario es miembro activo **y que puede ver** (`VIEW_CHANNEL`), según
  su proyección local. Así recibe los mensajes (y puede mostrar no leídos) de
  todos sus servidores desde el primer momento. A los avisos la suscribe en
  todos los servidores donde es miembro activo, tenga o no `VIEW_CHANNEL`.

  El permiso se aplica acá y no solo en el relevo: el relevo desuscribe en vivo
  a quien lo pierde, pero cualquier reconexión vuelve a tomar esta foto, y
  reconectar es lo más común. Una membresía sin bitmask queda afuera, que es el
  lado correcto al que fallar.
- **Cuando cambia el acceso** después de conectarse, la instancia que aplica
  `community.member.joined`, `.left` o `.permissions-changed` a la proyección
  publica el relevo interno `chat.membership.changed`. Todas las instancias lo
  reciben por su cola por instancia, y la que tiene al usuario conectado relee
  la proyección y actualiza las dos suscripciones de ese servidor: los avisos
  según si es miembro activo, y los mensajes según si además tiene
  `VIEW_CHANNEL`.
- **Recibir los mensajes pide membresía activa y `VIEW_CHANNEL`** (ADR-0011). A
  quien le quitan ese permiso se lo desuscribe de los mensajes aunque siga
  siendo miembro, y sigue recibiendo los avisos. Si lo recupera se lo vuelve a
  suscribir, sin reconectar.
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

## Avisos de UI

Decisión en el [ADR-0017](https://github.com/Discordia-Grupo-16/discordia-docs/blob/develop/adr/0017-eventos-de-ui-por-el-websocket.md)
(`discordia-docs`). Reemplaza el polling de 5 s del front: cuando cambia algo
que el cliente tiene cargado, `chat` le manda un `InvalidateFrame` y el
cliente vuelve a pedirlo por HTTP.

```json
{ "type": "invalidate", "serverId": "0f4e…", "resources": ["members", "bans"] }
```

- **Qué los genera.** Un consumer propio (`internal/bus/ui_events.go`) traduce
  los eventos del bus, con una cola por instancia, a avisos. La tabla de qué
  evento produce qué aviso está en el ADR-0017, y cada caso del archivo
  explica por qué va por el servidor o por el usuario. Un evento que no existe todavía no produce nada.
  Por ejemplo, eliminar un rol (`community.role.deleted`) y reordenar la
  jerarquía (`community.server.roles-reordered`) avisan `roles` y `members` a
  todo el servidor.
- **El frame no lleva el dato.** Si el dato es de `community` o `identity`,
  esos servicios siguen siendo la única fuente y por el bus no viaja nada
  personal. Los frames con datos (mensajes, lectura, voz) son los que tienen
  a `chat` como fuente, y los define cada historia.
- **Dos formas de entregarlo.** A los suscriptos a los avisos de un servidor
  (`Hub.BroadcastNotice`), para los cambios del servidor, o a todas las
  conexiones de un usuario (`Hub.SendToUser`), para los que lo afectan a él.
  Los avisos de servidor les llegan a todos los miembros activos, tengan o no
  `VIEW_CHANNEL` (ADR-0019): no salen por `Hub.Broadcast`, que es la
  suscripción de los mensajes. La segunda existe porque
  hay avisos que no pueden depender de las suscripciones: a quien expulsan, el
  relevo `chat.membership.changed` lo desuscribe de forma asincrónica y un
  `Broadcast` puede llegarle o no.
- **`resources` es un conjunto abierto.** El cliente ignora los valores que no
  conoce, igual que ignora un `type` de frame que no conoce. Hoy: `servers`,
  `server`, `channels`, `permissions`, `members`, `bans`, `roles`, `profile` y
  `ownershipTransfers`. `servers` y `profile` van sin `serverId`.
- **Silencio de moderación (SCRUM-71).** `community.member.muted` y
  `community.member.unmuted` producen dos avisos: `members` a todo el servidor
  (los moderadores ven quién está silenciado) y `permissions` al afectado, que
  relee `GET /servers/{serverId}` y recibe `my_muted_until`. El vencimiento
  natural no publica nada ni produce aviso.
- **`userId` es opcional** y solo está cuando un perfil es la causa: sirve
  para que el cliente descarte el perfil guardado de esa persona.
- **Idempotente por construcción.** Un aviso repetido o fuera de orden solo
  provoca una relectura.
- **Los avisos no se reponen.** Una conexión cortada se pierde los que pasaron
  mientras tanto, y el bus no tiene replay. Por eso el cliente, al reconectar
  y al volver a la pestaña, vuelve a pedir todo lo que tiene cargado, y deja
  un polling de respaldo cada 60 s.
- **Quién recibe los avisos de un servidor:** todos sus miembros activos,
  también los que no tienen `VIEW_CHANNEL` y por eso no reciben los mensajes
  (ADR-0019). Quien ya no es miembro no los recibe, pero sí los que le llegan
  por `SendToUser`.

## Estado de lectura

Los no leídos se piden por HTTP (`GET /users/me/unread`, ver `openapi.yaml`).
Este frame mantiene al día a las **otras sesiones** del mismo usuario cuando
marca algo como leído (SCRUM-76).

```json
{
  "type": "read-state.updated",
  "userId": "a1b2…",
  "states": [
    { "channelId": "c3d4…", "serverId": "0f4e…", "lastReadMessageId": "e5f6…", "lastReadAt": "2026-11-05T12:00:00.000Z" }
  ]
}
```

- **Lleva el dato.** El estado de lectura es de `chat`, así que no hay otra
  fuente a la que volver a pedirlo: no es un `invalidate` (ADR-0017).
- **Pasa por el bus.** `Hub.SendToUser` solo llega a las conexiones de la
  instancia, y la otra sesión del usuario puede estar en otra. La instancia que
  atendió el `PUT` publica `chat.read-state.updated` y cada una, con su cola por
  instancia, se lo entrega a las conexiones que tiene del usuario. También le
  llega a la sesión que hizo el `PUT`.
- **Solo si cambió algo.** Un `PUT` viejo o repetido no publica. "Marcar todo"
  manda todos los canales que avanzaron en un solo frame.
- **El autor no lo recibe por escribir.** Enviar un mensaje deja leído el canal
  para su autor, pero no publica: sus otras sesiones ya reciben el
  `message.created` con su propio `authorId` y lo deducen.
- **El cliente aplica solo lo que avanza**, comparando `(lastReadAt,
  lastReadMessageId)`, la misma tupla que usa el servidor. Por eso un frame
  repetido o fuera de orden no hace retroceder nada.
- **No se repone.** Si el publish falla, el `PUT` responde igual, porque el
  estado ya está guardado. Una sesión que no recibió el frame se pone al día al
  volver a pedir los no leídos cuando reconecta.

## Preferencias de notificación

Los ajustes se leen y se guardan por HTTP (`GET`, `PUT` y `DELETE` de
`/users/me/notification-settings`, ver `openapi.yaml`). Este frame mantiene al
día a las **otras sesiones** del mismo usuario cuando cambia uno (SCRUM-77 y
SCRUM-78):

```json
{
  "type": "notification-settings.updated",
  "setting": {
    "scopeType": "channel",
    "scopeId": "c3d4…",
    "serverId": "0f4e…",
    "level": "all",
    "muted": true,
    "updatedAt": "2026-11-25T12:00:00.000Z"
  }
}
```

- **Lleva el dato.** Los ajustes son de `chat`, así que no hay otra fuente a la
  que volver a pedirlos: no es un `invalidate` (ADR-0017). No repite el
  `userId`: el cliente ya sabe quién es.
- **Pasa por el bus**, igual que el estado de lectura. La instancia que atendió
  el `PUT` o el `DELETE` publica `chat.notification-settings.updated` y cada una,
  con su cola por instancia, se lo entrega a las conexiones que tiene del
  usuario. También le llega a la sesión que hizo el pedido.
- **Solo si cambió algo.** Un `PUT` igual a lo guardado o un `DELETE` sin nada
  guardado responden bien y no publican.
- **Un `DELETE` llega como un ajuste con `level: null` y `muted: false`**, que
  equivale al valor por defecto. El cliente aplica los dos casos igual.
- **El cliente aplica un ajuste solo si su `updatedAt` es más nuevo** que el que
  tiene para ese alcance (`scopeType` y `scopeId`), así un frame repetido o dos
  cambios desde dos dispositivos que llegan al revés no dejan fijo el viejo.
- **Después de aplicarlo, vuelve a pedir `GET /users/me/unread`**, que trae el
  `notificationLevel` de cada canal ya resuelto. La regla entre canal, servidor
  y silencio vive solo en `chat`.
- **No hay frame cuando los ajustes se borran solos**: al dejar un servidor y al
  borrarse un servidor o un canal, `chat` borra los ajustes sin avisar. El
  cliente los descarta cuando saca el servidor o el canal de su lista.
- **No se repone.** Si el publish falla, el pedido responde igual, porque el
  ajuste ya está guardado. Una sesión que no recibió el frame se pone al día al
  volver a pedir los ajustes y los no leídos cuando reconecta.

## Reacciones

Reaccionar y quitar la reacción propia van por HTTP (`PUT` y `DELETE` de
`/channels/{channelId}/messages/{messageId}/reactions/{emoji}`, ver
`openapi.yaml`). Este frame les muestra el cambio en vivo a los demás (CA1 de
SCRUM-49):

```json
{
  "type": "message.reactions",
  "messageId": "e5f6…",
  "channelId": "c3d4…",
  "serverId": "0f4e…",
  "reactions": [{ "emoji": "👍", "userIds": ["a1b2…", "b2c3…"] }],
  "reactionsVersion": 7
}
```

- **Lleva el dato, y completo.** El mensaje es de `chat`, así que no es un
  `invalidate` (ADR-0017). Trae todas las reacciones del mensaje después del
  cambio, no el cambio: el cliente reemplaza las que tiene, sin calcular nada.
- **Pasa por el bus, con cola por instancia.** La instancia que atendió el
  pedido publica `chat.message.reactions-updated` y cada una hace
  `Broadcast(serverId)`, como con `message.updated`. También le llega a quien
  reaccionó, que además ya tiene el estado en la respuesta del `PUT` o el
  `DELETE`.
- **Lo ordena `reactionsVersion`, no la fecha.** Sube en 1 con cada cambio, en
  la misma escritura de Mongo. El cliente aplica el frame solo si trae una
  versión mayor que la que tiene para ese mensaje, así un frame repetido o que
  llega cruzado con otro no deja una lista vieja. Dos reacciones en el mismo
  milisegundo empatarían por fecha.
- **Solo si cambió algo.** Reaccionar con un emoji que el usuario ya puso, o
  quitar uno que no tenía, responde 200 y no publica.
- **El toggle es del cliente.** Manda `PUT` si el usuario no reaccionó con ese
  emoji y `DELETE` si ya lo hizo (CA2). El servidor no adivina la intención, y
  un doble click no duplica nada.
- **No se repone.** Si el publish falla, el pedido responde igual. Quien no
  recibió el frame ve las reacciones al volver a pedir el historial, que trae
  `reactions` y `reactionsVersion` en cada mensaje.

## Menciones

El cliente escribe las marcas dentro del `content` y `chat` las resuelve al
guardar el mensaje (SCRUM-47):

- `<@userId>`: un usuario. Cuenta si es miembro activo con `VIEW_CHANNEL`.
- `<@&roleId>`: un rol. Cuenta solo si el autor tiene `MENTION_EVERYONE`.
- `@everyone`: todo el canal. Cuenta solo si el autor tiene `MENTION_EVERYONE` y
  no lo sigue una letra, un número o `_`.

El resultado va en `mentions` (`{ userIds, roleIds, everyone }`), en el `message.ack`
del emisor, en el `message.created` y en el historial. Las listas son `[]` y
nunca `null`.

```json
{
  "type": "mention",
  "messageId": "e5f6…",
  "channelId": "c3d4…",
  "serverId": "0f4e…",
  "authorId": "a1b2…",
  "createdAt": "2026-11-22T15:04:05.123Z"
}
```

- **Sin permiso no es un error (CA4).** `@everyone` y las menciones a roles de
  quien no tiene `MENTION_EVERYONE` quedan como texto: el mensaje se envía, el
  `content` queda como se escribió y no aparecen en `mentions`. Mencionar a
  alguien que no ve el canal tampoco es un error.
- **Topes.** Más de 20 usuarios o 5 roles distintos rechazan el envío con
  `TOO_MANY_MENTIONS`. Se cuenta sobre el texto, antes de resolver nada: el
  mismo mensaje da siempre el mismo resultado. Repetir una marca no suma.
- **Quién resuelve.** La instancia que guarda el mensaje, una sola vez: resolver
  un rol es una consulta a la proyección. Publica `chat.message.sent` con
  `mentions` y `mentionedUserIds` (los usuarios a avisar, sin el autor), y cada
  instancia solo los reparte.
- **Quién recibe el `mention`.** Con mención directa o por un rol, cada usuario
  de `mentionedUserIds` por `SendToUser`. Con `@everyone`, `Broadcast` del
  servidor, para que el evento no crezca con el tamaño del servidor; el cliente
  descarta el suyo si es el autor.
- **Va después del `message.created`.** Los dos salen del mismo consumer, en ese
  orden: cuando le llega el aviso, el cliente ya tiene el mensaje.
- **Editar recalcula, pero no avisa.** `message.updated` trae `mentions` nuevos
  para que los clientes vuelvan a resaltar, y no hay `mention`. Los permisos son
  los que el autor tiene al editar.
- **Idempotencia.** El cliente cuenta `messageId` distintos, así que un `mention`
  repetido no suma dos veces.
- **No se repone.** Una sesión desconectada no recibe el `mention`. Al reconectar,
  `GET /users/me/unread` trae el `mentionCount` de cada canal.

## Ciclo de vida de un `MessageSendFrame`

1. Llega por el socket del emisor.
2. Validación local, en orden, todo síncrono sobre el mismo socket. Primero
   van las validaciones del contenido, que no hacen I/O, y después la
   autorización, que lee la proyección en Mongo:
   - `content` no vacío (CA2) → si no, `EMPTY_MESSAGE`.
   - `content` no excede `MAX_MESSAGE_LENGTH` (CA4) → si no,
     `MESSAGE_TOO_LONG` con `details.maxLength`.
   - Cada adjunto en `attachments` tiene `contentType` en la lista permitida
     (`image/jpeg`, `image/png`, `image/gif`, `image/webp`, `application/pdf`,
     `text/plain`) → si no, `UNSUPPORTED_ATTACHMENT_FORMAT` (CA2 de SCRUM-48).
     El tamaño se rechaza antes de llegar acá: lo valida `POST /api/v1/files/upload`.
   - `channelId` existe y no está borrado en la proyección local →
     si no, `CHANNEL_NOT_FOUND`.
   - El emisor es miembro activo del servidor dueño del canal (proyección
     local de autorización, CA3) → si no, `FORBIDDEN`.
   - El emisor tiene `SEND_MESSAGES` en ese servidor según el bitmask que
     publicó `community` (ADR-0011) → si no, `FORBIDDEN`. Se chequea acá y
     no solo en la interfaz: esconder la caja de mensaje evita el error, no
     la acción.
   - El servidor no está suspendido → si no, `FORBIDDEN`.
   - El emisor no está silenciado por un moderador (SCRUM-71): `now <
     mutedUntil` en la proyección → si no, `MUTED`. Va al final, así que a
     quien además no puede escribir se le contesta `FORBIDDEN`. No hay job
     que levante el silencio: al vencer, la misma comparación da otro
     resultado.
   - El contenido no contiene una palabra prohibida de ese servidor
     (`community.banned-word.created` / `.deleted`) → si no,
     `BANNED_WORD`. La comparación no distingue mayúsculas y requiere límites
     de palabra.
   - La proyección consume ambos eventos con `data` formado por `serverId`,
     `wordId` y `word`. `wordId` identifica la palabra dentro del servidor y
     debe conservarse al borrarla para que `.deleted` quite la entrada
     correspondiente creada por `.created`.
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
| `MUTED` | El emisor tiene `SEND_MESSAGES` pero un moderador lo silenció y todavía no venció (SCRUM-71). El permiso no cambió, por eso no es `FORBIDDEN`. | No reintentable hasta que venza el silencio o lo levanten. |
| `BANNED_WORD` | El contenido contiene una palabra prohibida por la moderación del servidor. No se guarda ni se publica. | Reintentable al cambiar el contenido o al quitar la palabra de la lista. |
| `EMPTY_MESSAGE` | `content` vacío o solo espacios (CA2). | Reintentable con contenido no vacío. |
| `MESSAGE_TOO_LONG` | `content` excede `MAX_MESSAGE_LENGTH` (CA4). | Reintentable recortando a `details.maxLength`. |
| `UNSUPPORTED_ATTACHMENT_FORMAT` | Algún adjunto tiene `contentType` fuera de la lista permitida (CA2 de SCRUM-48). | Reintentable subiendo el archivo con un formato soportado. |
| `TOO_MANY_MENTIONS` | El `content` menciona a más de 20 usuarios o 5 roles distintos (SCRUM-47). No se guarda nada. | Reintentable con menos menciones. |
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
| `permissions_revoked` | Perdió `VIEW_CHANNEL` o `CONNECT` en el servidor (`community.member.permissions-changed`). |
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

### Silencio de moderación

Un moderador puede silenciar a un miembro por un tiempo (SCRUM-71). El
silenciado sigue en la llamada y escucha, pero no puede publicar audio. El
permiso de publicar vive en LiveKit, no en `chat` (el audio no pasa por acá),
así que `chat` se lo cambia al participante en caliente.

**Flujo.**

1. `community` publica `community.member.muted` con `mutedUntil`
   (o `community.member.unmuted` al levantarlo antes).
2. La cola compartida `chat.voice-access` lo recibe en una sola instancia,
   aplica el evento a la proyección y **después** relee el silencio de ahí. Si
   el miembro tiene una sesión de voz en ese servidor, llama a
   `UpdateParticipant` con el permiso de publicar y el atributo `mutedUntil`.
   Sin sesión de voz, no hace nada. No corta la llamada.
3. LiveKit le avisa al cliente (`ParticipantPermissionsChanged`) y despublica
   sus tracks. El cliente no puede volver a publicar: lo rechaza el servidor
   de LiveKit, no la interfaz.
4. Al vencer el silencio no se publica ningún evento y `chat` no tiene un
   temporizador: el cliente llama a `PUT /channels/{channelId}/voice-permissions`
   y `chat` vuelve a evaluar. Si el cliente no está en la sala, no hay nada que
   devolver, y el próximo token se firma con el estado de ese momento.

**Por qué se aplica el evento en la cola de voz (N7).** `chat.voice-access` y
`chat.community-projection` reciben el mismo evento y no hay orden entre las
dos: la de voz podría leer la proyección antes de que la otra la actualice y
quitarle o devolverle el permiso con el estado viejo. Por eso la de voz aplica
el evento ella también, con la misma función idempotente (la marca de agua
`muteEventAt` descarta lo repetido o atrasado), y recién después relee. Así el
resultado no depende de cuál llegó primero, ni de si el evento era `muted` o
`unmuted`.

**Respuesta de `voice-permissions` (N8).** `{ canPublish, mutedUntil,
remainingSeconds }`. `remainingSeconds` es el techo de lo que falta, calculado
por el servidor: el cliente arma su temporizador con eso y no compara
`mutedUntil` con su reloj, que puede estar adelantado. Si llama antes de
tiempo, recibe `canPublish: false` con `remainingSeconds > 0` y reintenta
cuando se cumple.

**Atributo `mutedUntil`.** Junto con el permiso, `chat` escribe el atributo
`mutedUntil` del participante (ISO-8601 en UTC, vacío si puede publicar).
Silenciar de nuevo a alguien ya silenciado no cambia el permiso (`false` a
`false`) pero sí el atributo, y eso es lo que le avisa al cliente.

**Token de un silenciado (N9).** Entra a la llamada con `CanPublish` en `false`
y la lista de fuentes publicables **vacía**: en LiveKit, la lista reemplaza a
`CanPublish` cuando está presente. Al devolver el permiso en caliente, la lista
sale del mismo lugar del código que firma el token, así el silenciado no
pierde ninguna fuente al recuperar la voz.

### Participantes de cada canal

Para pintar quién está conectado a cada canal de voz sin estar adentro
(SCRUM-54), `chat` guarda una foto de cada sala y empuja un frame cuando cambia.
Es un camino aparte del `message.send`: lo dispara LiveKit, no un cliente.

```
Cliente de A ──se une a la sala (token de SCRUM-51)──▶ LiveKit
LiveKit ──POST /api/v1/webhooks/livekit (participant_joined, firmado)──▶ api-gateway
api-gateway ──POST /webhooks/livekit (Authorization y body intactos)──▶ chat, instancia 1

chat, instancia 1
  1. valida la firma y el sha256 del body            (401 si no cierra)
  2. syncedAt = ahora (UTC, en ms)                   (antes de llamar a LiveKit)
  3. ListParticipants(sala) ──▶ LiveKit
  4. guarda la foto en Mongo si syncedAt es más nuevo (si no, la descarta y corta)
  5. publica chat.voice.participants-changed ──▶ RabbitMQ
  6. responde 200                                    (5xx si falla 3, 4 o 5: LiveKit reintenta)

RabbitMQ ──cola por instancia──▶ chat, instancia 1  ┐
RabbitMQ ──cola por instancia──▶ chat, instancia 2  ┴─▶ Broadcast(serverId) del frame
                                                         voice-participants.updated
                                                         ──▶ clientes conectados (Cliente de B)

Cliente de B, al abrir el servidor o al reconectar:
  GET /servers/{serverId}/voice-participants
```

El mismo evento llega por la cola de cada instancia, incluida la que recibió el
webhook: la instancia 1 también empuja el frame a sus propios clientes.

**El webhook solo dispara (W1).** LiveKit no garantiza la entrega: reintenta,
después abandona, y puede repetir. Por eso `chat` no aplica el delta del evento
(`+userId` / `-userId`): ante cada `participant_joined`, `participant_left`,
`participant_connection_aborted` o `room_finished` relee la sala entera con
`ListParticipants` y guarda esa foto. Un `left` perdido no deja un fantasma
para siempre, porque cualquier evento posterior repara la lista; un evento
repetido escribe lo mismo. Si guardar o publicar falla, `chat` responde `5xx` y
LiveKit reintenta. El evento y el frame llevan la lista completa por la misma
razón.

**La marca de agua `syncedAt` (W7).** Dos instancias pueden procesar dos avisos
de la misma sala a la vez. Cada una toma `syncedAt` (en UTC, truncado a
milisegundos) **antes** de llamar a LiveKit y solo guarda su foto si ese valor
es mayor que el de la que ya está en Mongo; si no, la descarta y no publica. Una
sala vacía queda guardada con `participants: []` y no se borra (se borra solo
con el canal): borrarla perdería la marca y una foto atrasada volvería a
crearla con gente que ya se fue.

**Carrera residual.** `syncedAt` ordena por cuándo empezó cada lectura, no por
qué estado vio. Si dos lecturas se solapan, la que empezó después puede llegar a
LiveKit antes y ver un estado más viejo; la que empezó antes lo ve más nuevo
pero, como su `syncedAt` es menor, se descarta. Entonces una foto apenas más
vieja gana. La ventana es lo que dura un `ListParticipants` y se corrige sola
con el próximo aviso de esa sala, que relee todo. Se acepta.

**Qué hace el cliente con el frame (W13).** `voice-participants.updated` llega
con `Broadcast(serverId)`, o sea a las conexiones de los miembros activos del
servidor (ver "Quién recibe qué"), y cada cliente filtra por `channelId`. El
bus no garantiza el orden entre instancias, así que el cliente aplica un frame
solo si su `syncedAt` es **mayor** que el que ya tiene para ese canal; uno
atrasado o repetido no pisa a uno más nuevo. El snapshot HTTP respeta la misma
regla por canal. Un `participants` vacío es un frame válido: el canal quedó
vacío.

## Códigos de cierre

Cuando el servidor cierra el socket manda un close frame con un código y un
`reason`. El cliente decide si reconecta según el código:

| Código | `reason` | Quién lo manda | Cuándo | ¿Reconecta? |
| --- | --- | --- | --- | --- |
| 1000 | — | cliente | Cierre normal que inicia el cliente. | No aplica: lo pidió él. |
| 1001 | vacío | servidor | La instancia se apaga (shutdown, "going away"). | Sí, con backoff. |
| 1011 | `subscriptions unavailable` | servidor | No se pudo leer la foto de servidores al conectar (Mongo caído). | Sí, con backoff. |
| **4403** | `account_suspended` | servidor | El staff suspendió la cuenta (`identity.user.suspended`). | **No.** |

**Los códigos 4400–4499 son terminales:** el cliente no reconecta. Es una
regla de este protocolo, no de WebSocket (4000–4999 es el rango privado de la
aplicación). El 403 del nombre imita al HTTP: reconectar solo recibiría un 401
del gateway, que valida el token únicamente en el handshake.

Al recibir `identity.user.suspended`, cada instancia cierra con 4403 las
conexiones del usuario que tiene abiertas **antes** del `occurredAt` del
evento. Una conexión más nueva (el usuario ya fue reactivado y volvió a
entrar) no se toca, así un evento atrasado o duplicado no corta la sesión
vigente. Detalle y contrato: nota ⁵ de
[`discordia-docs/arquitectura/eventos.md`](https://github.com/Discordia-Grupo-16/docs/blob/develop/arquitectura/eventos.md)
y [`discordia-docs/arquitectura/contratos/chat.yaml`](https://github.com/Discordia-Grupo-16/docs/blob/develop/arquitectura/contratos/chat.yaml)
(regla 4400–4499, contrato D4 de INF-20).

## Historial y reconexión sin pérdida de mensajes

Implementado en CP2 (SCRUM-46). El canal de tiempo real entrega mensajes
en vivo; el historial y la recuperación tras desconexión viajan por HTTP.

### Endpoint

```
GET /api/v1/channels/{channelId}/messages
```

Requiere `X-User-Id` (propagado por el gateway). El usuario debe ser
miembro activo del servidor dueño del canal **y tener `VIEW_CHANNEL`** en él
(ADR-0011). Si no, `403`, con el mismo mensaje en los dos casos: distinguirlos
le diría a quien no puede ver si el canal existe y si está en el servidor.

Es el mismo permiso que pide estar suscrito por el socket. Chequearlo en un
lado y no en el otro dejaría leer por HTTP lo que el tiempo real no entrega.

| Query param | Efecto |
| --- | --- |
| sin params | Devuelve los últimos `limit` mensajes (default 50, máx 100). Carga inicial al abrir el canal. |
| `?before=<messageId>` | Mensajes anteriores a ese id (cursor). Scroll infinito hacia arriba. |
| `?after=<messageId>` | Mensajes posteriores a ese id. Recuperación tras desconexión. |
| `?limit=N` | Sobreescribe el límite (solo aplica a `before` y carga inicial). |

Respuesta:

```json
{ "data": [ { "messageId": "...", "channelId": "...", "serverId": "...", "authorId": "...", "content": "...", "createdAt": "...", "clientMessageId": "..." } ], "hasMore": true }
```

`hasMore: true` para carga inicial/`?before` indica que hay mensajes más
viejos disponibles. Para `?after`, `hasMore: true` indica que la desconexión
fue larga y hay más mensajes por recuperar: el cliente debe seguir paginando
con `?after=<último messageId recibido>` hasta que `hasMore` sea `false`.

### Carga inicial del canal

Al abrir un canal el cliente llama al endpoint sin params. Si `hasMore`
es `true`, el usuario puede scrollear hacia arriba para cargar páginas
anteriores usando `?before=<messageId>` del mensaje más viejo visible.

### Reconexión sin pérdida

En cada transición a `OPEN` (no solo desde `RECONNECTING`: cubre también el
resume en mobile y la brecha entre la carga HTTP inicial y la apertura del
socket), por cada canal con historial ya cargado el cliente pide
`?after=<último messageId>`. Si el canal tenía historial cargado pero sin
mensajes, recarga la carga inicial (llamada sin params).

Si `?after` devuelve `hasMore: true` el cliente sigue paginando hasta
agotarlo (máximo 20 páginas por resync para evitar loops). Un
`AbortController` por ciclo de `open` cancela el resync si el socket se
cierra de nuevo antes de completarlo.

El cliente deduplica por `messageId` antes de insertar, por lo que si un
`MessageCreatedFrame` llega por WebSocket al mismo tiempo que la respuesta
HTTP no aparece dos veces. Los mensajes se ordenan por `(createdAt, messageId)`
al insertar para mantener el orden correcto cuando un mensaje en vivo llega
antes que la respuesta del resync.

Si el servidor devuelve 404 (anchor obsoleto o de otro canal) el cliente
descarta el historial local del canal y recarga desde cero con una llamada
sin params.

## Fuera de alcance del CP2

- Permisos granulares por canal (VIEW_CHANNEL bitmask): deuda conocida,
  pendiente de integración con community (SCRUM-61). Hoy la autorización
  comprueba únicamente que el usuario sea miembro activo del servidor.
- Desfase de relojes entre instancias: si dos instancias tienen relojes
  desfasados, un mensaje persistido en la instancia con el reloj atrasado
  puede tener `createdAt` anterior al ancla `?after` del cliente y no
  aparecer en el resync. La ventana es de milisegundos. Para el empate
  exacto de milisegundo el cliente deduplica por `messageId`; el desfase
  real requeriría asignar el timestamp con el reloj de Mongo en lugar del
  de la instancia.
