# discordia-chat

Servicio de mensajería en tiempo real de Discordia (Go + MongoDB + RabbitMQ +
WebSocket).

## Stack

- Go 1.26.9, `testify` para tests.
- MongoDB para persistencia (`internal/repository`).
- RabbitMQ como bus de eventos (`internal/bus`) — ver
  [`discordia-docs/arquitectura/eventos.md`](https://github.com/Discordia-Grupo-16/docs/blob/develop/arquitectura/eventos.md).
- Hub de WebSocket para tiempo real (`internal/realtime`) — contrato en
  [`openapi.yaml`](openapi.yaml), semántica de los frames en
  [`arquitectura/protocolo-tiempo-real.md`](arquitectura/protocolo-tiempo-real.md).
- Config 100% por variables de entorno (`internal/config`, ver
  `.env.example`).
- Logging con `slog` (JSON).

## Cómo correrlo

```bash
cp .env.example .env
go run ./cmd/server
```

| Variable | Default | Para qué |
|---|---|---|
| `APP_ENV` | `development` | Entorno del proceso |
| `PORT` | `8080` | Puerto HTTP/WS |
| `MONGO_URI` | `mongodb://localhost:27017` | Conexión a MongoDB |
| `MONGO_DB_NAME` | `discordia_chat` | Base de Mongo |
| `LOG_LEVEL` | `info` | Nivel de `slog` |
| `MONGO_MIN_POOL_SIZE` | `0` | Conexiones mínimas que el driver mantiene abiertas |
| `MONGO_MAX_POOL_SIZE` | `100` | Tope del pool de conexiones a Mongo |
| `MONGO_CONNECT_TIMEOUT` | `5s` | Timeout de la conexión TCP inicial |
| `MONGO_SERVER_SELECTION_TIMEOUT` | `5s` | Timeout para que el driver encuentre un servidor apto |
| `MONGO_OPERATION_TIMEOUT` | `10s` | Timeout por defecto de cada operación (CSOT) |
| `SERVICE_NAME` | *(obligatoria)* | Nombre del servicio ante el bus (`chat`): nombra la conexión en la management UI de RabbitMQ y la cola compartida de la proyección (`<SERVICE_NAME>.community-projection`). Todas las instancias tienen que usar el mismo valor |
| `RABBITMQ_URL` | `amqp://localhost:5672/` | Conexión a RabbitMQ, credenciales incluidas |
| `MAX_MESSAGE_LENGTH` | `2000` | CA4: largo máximo de un mensaje, en caracteres. Única autoridad; el front lo usa solo como referencia para el contador |
| `LIVEKIT_URL` | *(vacía)* | URL de LiveKit para la voz (ADR-0005): la recibe el cliente y `chat` la usa para la API de salas, así que los dos tienen que alcanzarla. Sin ella, sin key o sin secret, la voz queda deshabilitada y el token responde 503 |
| `LIVEKIT_API_KEY` | *(vacía)* | Clave de la API de LiveKit. En local, `devkey` del modo dev; en la nube, secreto (ADR-0007) |
| `LIVEKIT_API_SECRET` | *(vacía)* | Secreto de la API de LiveKit. En local, `secret` del modo dev; en la nube, secreto (ADR-0007) |
| `VOICE_TOKEN_TTL` | `10m` | Vida del token de voz. Solo limita la conexión inicial; una llamada conectada no se corta al vencer |
| `LIVEKIT_API_TIMEOUT` | `3s` | Timeout de cada llamada de `chat` a la API de salas |

El resto de la configuración del bus (`RABBITMQ_EXCHANGE`, `PUBSUB_PREFETCH`,
`PUBSUB_MAX_RETRIES`, backoffs y timeouts) la lee el cliente compartido
[`pubsub`](https://github.com/Discordia-Grupo-16/pubsub#configuración) con
sus propios defaults; un valor mal escrito hace fallar el arranque.

Para correrlo hace falta un RabbitMQ: `docker compose up -d rabbitmq mongo`.

```bash
make test         # go test ./...
make test-cover   # cobertura; umbral 70% validado en CI
make test-integration  # tests contra un RabbitMQ real (docker compose up -d rabbitmq)
make test-race    # -race dentro de un container Linux (necesita Docker)
make lint         # golangci-lint dentro de un container (necesita Docker)
```

## Bus de eventos

`internal/bus` es el puente con RabbitMQ, sobre el cliente compartido
`pubsub` (INF-06):

- **Publisher:** `Publisher.PublishMessageSent` publica `chat.message.sent`
  una vez que el mensaje está persistido.
- **Consumer:** cada instancia consume `chat.message.sent` de una cola
  **por instancia** (`exclusive` + `auto-delete`), no compartida: cada
  réplica tiene clientes WebSocket distintos y necesita enterarse de *todos*
  los mensajes. Con una cola compartida el mensaje le llegaría a una sola
  instancia, sin error ni log. Reenvía cada evento como `MessageCreatedFrame`
  a las conexiones suscriptas al servidor del mensaje.
- El emisor no recibe eco local: espera la vuelta del bus como todos.
- **Proyección de autorización (CA3):** los eventos de `community`
  (`channel.created`, `channel.deleted`, `member.joined`, `member.left`,
  `server.deleted`)
  llegan por una cola **compartida** (`chat.community-projection`): cada
  evento lo aplica una sola instancia sobre las colecciones `channels` y
  `memberships`. `server.deleted` deja una marca permanente con los miembros
  activos al momento del borrado y elimina canales, membresías y mensajes; así
  se rechazan nuevos envíos, los eventos atrasados no reviven el servidor y la
  UI puede avisar a los miembros aunque un relevo ya los haya desuscripto. Un
  payload inválido va directo a la DLQ
  (`chat.community-projection.dlq`); un error de Mongo se reintenta.
  `channel.updated` no se consume: nombre y tipo no cambian quién puede
  escribir.
- **Suscripciones:** una conexión se suscribe a **servidores**, no a canales,
  sin ningún frame del cliente, y tiene dos suscripciones por servidor
  (ADR-0019): a los **mensajes**, en los servidores donde el usuario es miembro
  activo con `VIEW_CHANNEL`, y a los **avisos de UI**, en todos los servidores
  donde es miembro activo. Al conectar, `chat` arma las dos con la proyección.
  Cuando se aplica un `member.joined`, `.left` o `.permissions-changed`, la
  instancia que lo aplicó publica el relevo `chat.membership.changed`. Cada
  instancia lo consume de su propia cola **por instancia**, y la que tiene al
  usuario conectado relee la proyección y actualiza las dos suscripciones. `MessageCreatedFrame` va a
  todos los miembros conectados del servidor y el cliente filtra por
  `channelId`.
- **Suspensión de cuentas:** `identity.user.suspended` también llega por una
  cola **por instancia**, porque los sockets del usuario pueden estar en
  cualquier réplica y todas tienen que cerrar los suyos. Cada una cierra con el
  código `4403` (`account_suspended`) las conexiones del usuario abiertas
  antes del `occurredAt` del evento; una más nueva se deja, así un evento
  atrasado o duplicado no corta una sesión vigente. No tener sockets del
  usuario no es un error: es lo normal en N−1 instancias.
- **Avisos de UI:** los eventos de `community` que cambian lo que el front tiene
  cargado (servidores, canales, miembros, roles eliminados o reordenados, permisos) y `identity.user.profile-updated`
  se traducen a un `InvalidateFrame` que se empuja a los clientes conectados
  (ADR-0017, tabla en `internal/bus/ui_events.go`). Los avisos de un servidor
  les llegan a todos sus miembros activos, tengan o no `VIEW_CHANNEL`
  (ADR-0019). También en una cola **por
  instancia** y propia: cada réplica tiene sus propias conexiones. No escribe en
  Mongo; solo el de perfil lee la proyección, para saber a qué servidores avisar.
  `community.report.created` y `.reviewed` avisan `reports` solo a los
  moderadores del servidor (miembros activos con `MODERATE_MEMBERS`), uno por
  uno con `SendToUser`: los demás miembros no se enteran (ADR-0021).
  `community.audit-entry.recorded` avisa `auditLog` solo a los miembros activos
  con `VIEW_AUDIT_LOG`, también uno por uno: el afectado y los demás miembros
  no se enteran de que la sanción quedó registrada.
- **Copias de los mensajes reportados:** `community.report.created` llega
  también por una cola **compartida** (`chat.report-snapshots`), porque escribe
  en el Mongo de `chat`, que es uno solo: la copia la guarda una sola
  instancia. Para un reporte de mensaje, busca el mensaje en ese canal, también
  si está borrado, y guarda la copia en `reportSnapshots`: válida, con el autor
  y el contenido, o inválida si el mensaje no existe, es de otro canal o es de
  quien reporta. Un evento duplicado conserva la primera copia; un error de
  Mongo se reintenta. Los moderadores las leen con
  `GET /servers/{serverId}/report-snapshots`.
- **Estado de lectura:** un `PUT` de lectura que cambió algo publica
  `chat.read-state.updated`, y cada instancia le entrega un frame
  `read-state.updated` con el dato a las conexiones que tiene del usuario. Cola
  **por instancia**: la otra sesión del usuario puede estar en otra réplica.

`internal/realtime` valida cada `MessageSendFrame` antes de que llegue a
ningún handler: CA2 (contenido vacío o solo espacios) y CA4 (más de
`MAX_MESSAGE_LENGTH` caracteres, contados en runes, no en bytes). Un
mensaje que no pasa se contesta con `ErrorFrame` por el mismo socket,
síncrono, nunca por el bus. Uno que sí pasa llega a
`transport.MessageSendHandler`, que:

1. **Autoriza** contra la proyección: canal inexistente o borrado →
   `CHANNEL_NOT_FOUND`; el emisor no es miembro activo del servidor del
   canal → `FORBIDDEN`. Regla del CP1: ser miembro del servidor habilita a
   escribir en todos sus canales. El `serverId` del mensaje sale de acá.
2. **Persiste** en la colección `messages` (`internal/repository`). El índice
   único `{channelId, clientMessageId}` hace idempotente el reenvío: si el
   cliente reintenta con el mismo `clientMessageId`, no se inserta nada y se
   usa el mensaje original.
3. **Ackea** al emisor con `MessageAckFrame` (`messageId` y `createdAt` del
   mensaje guardado; en un reenvío, los del original).
4. **Publica** `chat.message.sent`. Un reenvío no vuelve a publicar.

Si Mongo falla (leyendo la proyección o guardando), el emisor recibe
`ErrorFrame` con `INTERNAL_ERROR` y no se publica nada. Si el publish falla
después del ack, el mensaje queda guardado y el error se loguea con su
`correlationId`; recuperarlo es SCRUM-46.

### Desarrollo con `community`

Los canales y las membresías llegan a la proyección solo por los eventos de
`community`; sin ellos todo envío se rechaza con `CHANNEL_NOT_FOUND`. En
local, `chat` y `community` tienen que compartir el broker:

```bash
docker compose up -d rabbitmq chat-mongo
go run ./cmd/server          # declara la cola chat.community-projection
```

`community` se levanta según su README, sin su `rabbitmq` (también publica
el 5672) y con `RABBITMQ_URL=amqp://guest:guest@localhost:5672/`. Después se
crea un servidor:

```bash
curl -X POST localhost:8000/servers/ -F name=demo \
  -H "X-User-Id: <uuid del usuario>" -H "X-Correlation-Id: <uuid v4>"
```

La respuesta trae el id de `#general` (`channels[0].id`): con ese
`X-User-Id` ya se puede conectar a `/ws` y escribir en el canal. Dos cosas
que muerden:

- **`chat` tiene que haber arrancado antes** contra ese broker, al menos
  una vez: si la cola todavía no existe, el exchange descarta el evento y
  no hay forma de recuperarlo. Como la cola es durable, reiniciar `chat`
  después no pierde nada.
- **Hay que mandar `X-Correlation-Id`**, como hace el gateway. Sin ese
  header `community` publica `correlationId: ""`, `pubsub` rechaza el
  envelope y el evento termina en `chat.community-projection.dlq`.

## Canal de voz

`POST /channels/{channelId}/voice-tokens` autoriza al usuario de `X-User-Id`
en el canal y le devuelve un token para la sala de LiveKit del canal
(SCRUM-51, [ADR-0005](https://github.com/Discordia-Grupo-16/discordia-docs/blob/develop/adr/0005-tecnologia-del-canal-de-voz.md)).
El audio no pasa por `chat`: el cliente se conecta directo a LiveKit con ese
token. El contrato está en `discordia-docs/arquitectura/contratos/chat.yaml`.

Para unirse hace falta ser miembro activo del servidor con `VIEW_CHANNEL` y
`CONNECT` (si no, `403`). La cola compartida `chat.voice-access` corta la
llamada de quien pierde el acceso: escucha `community.member.left`,
`community.channel.deleted`, `community.server.deleted`,
`community.member.permissions-changed` e `identity.user.suspended`. Los
silencios de moderación (`community.member.muted` y `.unmuted`, SCRUM-71) no
cortan la llamada: el silenciado sigue en ella sin poder publicar, y
`PUT /channels/{channelId}/voice-permissions` le vuelve a evaluar el permiso
cuando vence (ver [Silencio de moderación](arquitectura/protocolo-tiempo-real.md#silencio-de-moderación)).
Al borrar un
servidor elimina sus salas de LiveKit y sesiones de voz. Los cortes por
baja de miembro, permisos o suspensión solo afectan sesiones anteriores al
`occurredAt` del evento (ver [eventos.md](https://github.com/Discordia-Grupo-16/discordia-docs/blob/develop/arquitectura/eventos.md)).

| Variable | Secreta | Para qué |
|---|---|---|
| `LIVEKIT_URL` | No | URL de LiveKit: la recibe el cliente y `chat` la usa para la API de salas |
| `LIVEKIT_API_KEY` | Sí en la nube | Clave de la API. En local, `devkey` del modo dev |
| `LIVEKIT_API_SECRET` | Sí en la nube | Firma los tokens. En local, `secret` del modo dev |
| `VOICE_TOKEN_TTL` | No | Vida del token (default `10m`) |
| `LIVEKIT_API_TIMEOUT` | No | Timeout de cada llamada a la API de salas (default `3s`) |

En la nube, la clave y el secreto van como secretos del entorno
([ADR-0007](https://github.com/Discordia-Grupo-16/discordia-docs/blob/develop/adr/0007-gestion-de-secretos.md)),
nunca en el repo.

**Sin configuración:** si falta `LIVEKIT_URL`, `LIVEKIT_API_KEY` o
`LIVEKIT_API_SECRET`, `chat` arranca igual, loguea un warning y el endpoint
responde `503` ("La voz no está disponible"). Así el CI y quien no trabaja en
voz no necesitan LiveKit.

La sesión de voz de cada usuario se guarda en la colección `voiceSessions`
(una por usuario): unirse a otro canal saca al usuario del anterior.

### Participantes de cada canal

Para ver quién está en un canal de voz sin estar adentro (SCRUM-54), `chat`
guarda una foto de cada sala en la colección `voiceRooms` (un documento por
canal) y la mantiene al día con los avisos de LiveKit:

- `POST /webhooks/livekit` lo llama LiveKit, no un cliente. Se autentica por
  la firma del header `Authorization` (el mismo secret que firma los tokens),
  así que en el gateway va como ruta pública. Con `participant_joined`,
  `participant_left`, `participant_connection_aborted` o `room_finished`
  relee la sala entera y guarda esa foto; cualquier otro evento responde `200`
  sin hacer nada. Si algo falla responde `500` y LiveKit reintenta. Solo
  existe si la voz está configurada.
- Después de guardar publica `chat.voice.participants-changed`; cada
  instancia lo recibe y empuja el frame `voice-participants.updated` a sus
  clientes conectados al servidor.
- `GET /servers/{serverId}/voice-participants` devuelve la foto actual (solo
  las salas con gente) a quien sea miembro activo del servidor con
  `VIEW_CHANNEL`; si no, `403`. Sin voz configurada responde `200` con
  `data: []`.

El diseño completo (por qué se relee la sala, la marca de agua `syncedAt` y
qué hace el cliente con cada frame) está en
[`arquitectura/protocolo-tiempo-real.md`](arquitectura/protocolo-tiempo-real.md).

**Cómo se ve en los logs.** La instancia que atiende el webhook deja una línea
en `info` cuando termina de procesarlo, y solo ella:

```json
{"time":"…","level":"INFO","msg":"livekit webhook processed","correlationId":"…","eventId":"EV_…","event":"participant_joined","roomName":"<channelId>"}
```

Con varias instancias (`docker-compose.multichat`), el prefijo de
`docker compose logs` dice cuál fue (`chat-service` o `chat-service-2`).
Después, **todas** las instancias loguean el reparto del evento a sus propios
clientes, con el mismo `correlationId`, así que ése es el hilo para seguirlo
entre instancias; pero no distingue a la que atendió el webhook:

```json
{"level":"INFO","msg":"voice participants fanned out","eventId":"…","correlationId":"…","channelId":"…","participants":1}
```

Los avisos que no cambian la lista (`track_published`, `room_started`, etc.)
se responden `200` y solo dejan `livekit webhook ignored` con
`LOG_LEVEL=debug`. Un aviso con firma inválida deja `livekit webhook rejected`
(warn) y uno que falló al procesarse, `sync voice room failed` (error), los
dos con `correlationId`. Que la sala no sea un canal de voz conocido también
termina en `livekit webhook processed`, porque la respuesta es `200`; el
motivo (`voice room sync skipped`) solo se ve con `LOG_LEVEL=debug`. Del lado
de LiveKit, cada aviso queda como `sent webhook` con el `event` y el
`statusCode` que contestó `chat`:

```bash
docker compose logs -f livekit chat-service
```

**Cómo probarlo con dos navegadores.** Con el compose levantado:

1. En el navegador A, iniciá sesión con un usuario y unite a un canal de voz.
2. En los logs de `livekit` tiene que aparecer `sent webhook` con
   `"event": "participant_joined"` y `"statusCode": 200`; en los de `chat`,
   `livekit webhook processed` (la instancia que lo atendió) y
   `voice participants fanned out` con `"participants": 1` (todas).
3. En el navegador B (otro usuario, miembro del mismo servidor), abrí el
   servidor: tiene que ver al usuario A en el canal, sin haberse unido.
4. Si el cliente todavía no pinta la lista, pedí la foto a mano. El `X-User-Id`
   es el del usuario B; en el compose de este repo no hay gateway, así que se
   le pasa directo a `chat`:

   ```bash
   curl -H "X-User-Id: <uuid del usuario B>"      http://localhost:8080/servers/<serverId>/voice-participants
   ```

5. Cerrá la pestaña de A: `participant_left` y un frame nuevo con la lista
   vacía. La sala queda guardada con `participants: []`, no se borra.

## Estado de actividad

SCRUM-27. Cada instancia genera un
`instanceId` al arrancar (sale en el log de inicio) y mantiene en
`presenceInstances` un documento por usuario conectado, con su cantidad de
conexiones y `lastSeen`. Lo renueva cada 15 s y lo borra al cerrarse la última
conexión del usuario en la instancia. El índice TTL de 10 minutos solo limpia lo
que deja una instancia caída. No suma variables de entorno.

El estado (`online`, `idle`, `dnd`, `offline`) se deriva de los latidos de menos
de 45 s y se guarda en `presence`. Se publica `chat.presence.changed` solo cuando
cambia (compare-and-set), y cada instancia lo entrega como frame `presence` a los
miembros que comparten un servidor. Cada 30 s, un barrido pasa a `offline` a
quien quedó sin latido, por ejemplo porque su instancia se cayó.

El cliente avisa inactividad con el frame `presence.activity { "idle": true }`:
el usuario pasa a `idle` solo si todas sus conexiones lo están. El estado manual
se fija con `PUT /users/me/presence` (`dnd`, `invisible` o `null`) y no se pisa
con lo automático. `GET /servers/{serverId}/presence` devuelve los miembros que
no están desconectados:

```bash
curl -X PUT -H "X-User-Id: <uuid>" -d '{"manual":"dnd"}' http://localhost:8080/users/me/presence
curl -H "X-User-Id: <uuid>" http://localhost:8080/servers/<serverId>/presence
```

## Docker

```bash
make docker-build   # o: docker build -t discordia-chat:local .
```

Imagen multi-stage (`golang:1.26-alpine` para compilar, `alpine:3.20` para
correr), binario estático (`CGO_ENABLED=0`), usuario no root y `HEALTHCHECK`
contra `/livez`.

## docker-compose

Antes de levantarlo, armá el `.env` con la configuración de la voz. Sin ella
el compose no arranca (`required variable LIVEKIT_... is missing a value`):

```bash
cp .env.example .env   # y completá LIVEKIT_NODE_IP y LIVEKIT_URL
make compose-up        # o: docker compose up --build
```

Levanta `chat` + `mongo` (con volumen persistente y healthcheck propio) +
`livekit`; el servicio espera a que Mongo esté healthy antes de arrancar. Es
el fragmento de compose de este repo: el compose compartido del grupo
(`discordia-docs/infra`) toma de acá el servicio `chat`, su `mongo` y `livekit`,
y también este `.env`: no hace falta otro en `discordia-docs/infra`.

```bash
make compose-down   # baja los contenedores (no borra el volumen de Mongo)
```

### Voz: LiveKit local

`livekit` es un LiveKit OSS en modo dev (claves públicas `devkey`/`secret`)
que publica 7880/tcp (señalización y API de salas), 7881/tcp y 7882/udp
(audio y video). Completá `LIVEKIT_NODE_IP` con la IP de esta máquina en la red y
usala también en `LIVEKIT_URL`. **No uses `127.0.0.1` ni `localhost`:** los
navegadores descartan esa dirección para el audio, y la unión termina en "La
voz no está disponible en este momento". Si la IP cambia (otra red, DHCP),
actualizá el `.env` y volvé a levantar.

Con la IP de la red también se conecta un teléfono en el mismo Wi-Fi (dejá
pasar 7880, 7881 y 7882/udp en el firewall); un navegador de otra máquina
necesita HTTPS para usar el micrófono y la cámara.

**Webhook hacia `chat`.** El `livekit` local manda sus avisos de sala a la URL
de `LIVEKIT_WEBHOOK_URL` (en el `.env`; ver `.env.example`). El compose se la
pasa a LiveKit en la variable `LIVEKIT_CONFIG`, que lleva la sección `webhook`
del config en YAML, así no hace falta montar un archivo y `--dev` sigue
poniendo las claves `devkey`/`secret`. Tiene que ser una URL que alcance el
contenedor de `livekit`, no `localhost`:

| Cómo se levanta | `LIVEKIT_WEBHOOK_URL` |
|---|---|
| Compose de este repo, sin gateway (default si no la definís) | `http://chat-service:8080/webhooks/livekit` |
| Stack completo de `discordia-docs/infra`, por el gateway | `http://api-gateway:8080/api/v1/webhooks/livekit` |

Con LiveKit Cloud no se usa: el webhook se configura en el panel del proyecto
apuntando a una URL pública del gateway.

Para probar contra **LiveKit Cloud**, poné en `LIVEKIT_URL`, `LIVEKIT_API_KEY`
y `LIVEKIT_API_SECRET` la URL `wss://` y las claves del proyecto (son
secretos, [ADR-0007](https://github.com/Discordia-Grupo-16/discordia-docs/blob/develop/adr/0007-gestion-de-secretos.md)).
`LIVEKIT_NODE_IP` sigue siendo obligatoria: el `livekit` local se levanta igual,
aunque no se use. El uso cuenta para el free tier.

## Herramientas de Generación de código con IA (CLAUDE)

### Plugins de la comunidad


```bash
claude plugin marketplace add samber/cc
claude plugin install cc-skills-golang@samber
```

```bash
claude plugin marketplace add netresearch/claude-code-marketplace
claude plugin install git-workflow@netresearch-claude-code-marketplace
```

- **`cc-skills-golang`** ([samber/cc-skills-golang](https://github.com/samber/cc-skills-golang)):
  ~46 skills de Go idiomático. Se instala como un solo plugin — no hay forma
  de instalar solo un subconjunto por CLI — pero cada skill dispara sola
  según su propia descripción (`Apply when...`), así que instalar el paquete
  completo no significa que las 46 se usen todo el tiempo. Las que
  efectivamente van a disparar en este código, por lo que ya usa o por lo que
  pide la [Definition of Done](https://github.com/Discordia-Grupo-16/docs/blob/develop/procesos/definition-of-done.md)
  del equipo:

  | Skill | Por qué aplica acá |
  |---|---|
  | `golang-stretchr-testify` | El repo ya usa `testify` (`internal/config/config_test.go`) |
  | `golang-testing` | Tests table-driven, cobertura, `t.Setenv` |
  | `golang-error-handling` | Manejo de errores en las cuatro capas de `internal/` |
  | `golang-safety` | Nil/maps concurrentes — relevante para el estado del hub de `internal/realtime` |
  | `golang-concurrency` | Hub de WebSocket + consumers de RabbitMQ, ambos con goroutines propias |
  | `golang-observability` | El logger de `cmd/server/main.go` ya es `slog` |
  | `golang-security` | Secretos, PII en logs — la red line del [ADR-0007](https://github.com/Discordia-Grupo-16/docs/blob/develop/adr/0007-gestion-de-secretos.md) |
  | `golang-code-style`, `golang-naming`, `golang-documentation`, `golang-structs-interfaces` | Calidad de código general |
  | `golang-context` | Propagación de `context` entre `transport` → `domain`/`repository`/`bus` |
  | `golang-lint` | Legibilidad de código |
  | `golang-continuous-integration` | CI/Dockerfile |
  | `golang-dependency-management` | `go.mod`/`go.sum`, `govulncheck` |
  | `golang-project-layout` | Refuerza el layout `cmd/internal` ya adoptado |
  | `golang-swagger` | La DoD exige contrato OpenAPI para los endpoints que expone el servicio |
  | `golang-design-patterns` | Graceful shutdown de Mongo/RabbitMQ/WS al cerrar el proceso |


- **`git-workflow`** ([netresearch/git-workflow-skill](https://github.com/netresearch/git-workflow-skill)):
  conventional commits, estrategias de branching, PR/review. Útil para
  mantener consistencia con
  [`discordia-docs/procesos/git-workflow.md`](https://github.com/Discordia-Grupo-16/docs/blob/develop/procesos/git-workflow.md)
  entre los distintos repos de servicio.

### Skills propias de este repo

En `.claude/skills/`, cargadas automáticamente para cualquiera que trabaje en
este repo con Claude Code:

| Skill | Uso / propósito |
|---|---|
| [`discordia-rabbitmq-topology`](.claude/skills/discordia-rabbitmq-topology/SKILL.md) | Al declarar una cola o consumer en `internal/bus`: cuándo usar cola compartida (proyecciones que escriben en Mongo) vs. cola exclusive/auto-delete por instancia (`chat.message.sent`, fan-out a los clientes WebSocket de cada instancia). |
| [`discordia-event-idempotency`](.claude/skills/discordia-event-idempotency/SKILL.md) | Al escribir un handler de evento: idempotencia por `eventId` en inserts, patrón `lastEventAt` en proyecciones locales, ack manual post-proceso, backoff y dead-letter queue. |
| [`discordia-dod-checklist`](.claude/skills/discordia-dod-checklist/SKILL.md) | Antes de pedir review o cerrar una historia: cobertura que no baje, sin secretos, evento nuevo agregado a `eventos.md`, contrato OpenAPI, README con env vars. |
| [`discordia-adr-routing`](.claude/skills/discordia-adr-routing/SKILL.md) | Al evaluar una decisión de diseño: si hace falta un ADR, y si va en `discordia-docs/adr` (transversal) o en el `adr/` de este servicio, con qué numeración. |
| [`discordia-api-event-conventions`](.claude/skills/discordia-api-event-conventions/SKILL.md) | Al agregar un endpoint HTTP o un evento nuevo: recursos en plural, `camelCase`, forma de error estándar, naming `<servicio>.<agregado>.<evento-en-pasado>`, UUID v4, fechas UTC con `Z`. |
