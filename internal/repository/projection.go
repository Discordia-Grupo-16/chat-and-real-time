package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// Colecciones de la proyección local de autorización (SCRUM-137,
// PLAN-SPRINT-1 §3.3). channels se consulta solo por _id; memberships
// además por usuario, para la foto de servidores al conectar (ver
// MembershipsIndexes).
const (
	ChannelsCollection         = "channels"
	MembershipsCollection      = "memberships"
	DeletedServersCollection   = "deletedServers"
	SuspendedServersCollection = "suspendedServers"
)

// Marcas de agua de idempotencia. Un documento de membresía lo escriben tres
// flujos de eventos independientes —member.joined/.left,
// permissions-changed y member.muted/.unmuted— y cada uno necesita la suya:
// con una sola, un permissions-changed nuevo haría ignorar un member.left más
// viejo que todavía no se había aplicado, y al revés.
// muteWatermark es la del silencio (SCRUM-71): un member.joined nuevo no tiene
// que hacer ignorar un muted más viejo que todavía no llegó.
const (
	eventWatermark       = "lastEventAt"
	permissionsWatermark = "permissionsEventAt"
	muteWatermark        = "muteEventAt"
)

// MembershipsIndexes es el índice que usa ActiveServers: todas las
// membresías activas de un usuario, sin recorrer la colección.
func MembershipsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "userId", Value: 1}, {Key: "status", Value: 1}}},
		// Los miembros de un servidor con alguno de estos roles, para resolver
		// una mención a un rol (SCRUM-47). roleIds es multikey.
		{Keys: bson.D{{Key: "serverId", Value: 1}, {Key: "roleIds", Value: 1}}},
		// Los moderadores de un servidor, a quienes se avisa de los reportes
		// (ADR-0021).
		{Keys: bson.D{{Key: "serverId", Value: 1}, {Key: "status", Value: 1}}},
	}
}

// ChannelsIndexes es el índice que usa TextChannels: los canales de un conjunto
// de servidores, sin recorrer la colección. Hasta SCRUM-75 channels se
// consultaba solo por _id.
func ChannelsIndexes() []mongo.IndexModel {
	return []mongo.IndexModel{
		{Keys: bson.D{{Key: "serverId", Value: 1}}},
	}
}

// ProjectionStore es la proyección local de autorización: la copia de
// canales y membresías que chat arma con los eventos de community.
//
// Cada documento guarda un lastEventAt, y un evento se aplica solo si su
// occurredAt es estrictamente más nuevo (discordia-docs/arquitectura/eventos.md,
// "Idempotencia"). Así un evento repetido no cambia nada, y uno que llega
// fuera de orden no pisa un estado más reciente.
type ProjectionStore struct {
	channels         *mongo.Collection
	memberships      *mongo.Collection
	messages         *mongo.Collection
	deletedServers   *mongo.Collection
	suspendedServers *mongo.Collection
	// notificationSettings son las preferencias de notificación (SCRUM-78).
	// No son proyección de community: son de chat. Se tienen acá porque borrarlas
	// depende de lo que dicen los eventos de community, y de la membresía.
	notificationSettings *mongo.Collection
	// reportSnapshots son las copias de los mensajes reportados (ADR-0021).
	// Se borran con el servidor, como sus mensajes.
	reportSnapshots *mongo.Collection
}

// NewProjectionStore arma la proyección sobre db.
func NewProjectionStore(db *mongo.Database) *ProjectionStore {
	return &ProjectionStore{
		channels:         db.Collection(ChannelsCollection),
		memberships:      db.Collection(MembershipsCollection),
		messages:         db.Collection(MessagesCollection),
		deletedServers:   db.Collection(DeletedServersCollection),
		suspendedServers: db.Collection(SuspendedServersCollection),

		notificationSettings: db.Collection(NotificationSettingsCollection),
		reportSnapshots:      db.Collection(ReportSnapshotsCollection),
	}
}

type channelDoc struct {
	ID          string     `bson:"_id"`
	ServerID    string     `bson:"serverId"`
	Name        string     `bson:"name"`
	Type        string     `bson:"type"`
	DeletedAt   *time.Time `bson:"deletedAt"`
	LastEventAt time.Time  `bson:"lastEventAt"`
}

type deletedServerDoc struct {
	UserIDs []string `bson:"userIds"`
}

type serverSuspensionDoc struct {
	Suspended   *bool      `bson:"suspended"`
	SuspendedAt *time.Time `bson:"suspendedAt"`
}

// ApplyServerSuspended registra la suspensión sin eliminar datos del servidor.
func (s *ProjectionStore) ApplyServerSuspended(ctx context.Context, serverID string, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.suspendedServers, serverID, eventWatermark, occurredAt, bson.D{
		{Key: "suspended", Value: true},
		{Key: "suspendedAt", Value: occurredAt},
	})
}

// ApplyServerReactivated registra la reactivación sin eliminar la marca de
// tiempo, así eventos de suspensión atrasados no vuelven a bloquear el server.
func (s *ProjectionStore) ApplyServerReactivated(ctx context.Context, serverID string, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.suspendedServers, serverID, eventWatermark, occurredAt, bson.D{
		{Key: "suspended", Value: false},
		{Key: "reactivatedAt", Value: occurredAt},
	})
}

// IsServerSuspended indica si community suspendió serverID.
func (s *ProjectionStore) IsServerSuspended(ctx context.Context, serverID string) (bool, error) {
	var doc serverSuspensionDoc
	err := s.suspendedServers.FindOne(ctx, bson.D{{Key: "_id", Value: serverID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find suspended server %s: %w", serverID, err)
	}
	if doc.Suspended != nil {
		return *doc.Suspended, nil
	}
	// Older suspension records predate the explicit state field.
	return doc.SuspendedAt != nil, nil
}

// ApplyChannelCreated aplica community.channel.created. Devuelve
// applied=false si el canal ya tenía un evento igual o más nuevo.
func (s *ProjectionStore) ApplyChannelCreated(ctx context.Context, ch domain.Channel, occurredAt time.Time) (bool, error) {
	deleted, err := s.serverDeleted(ctx, ch.ServerID)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	return applyIfNewer(ctx, s.channels, ch.ID, eventWatermark, occurredAt, bson.D{
		{Key: "serverId", Value: ch.ServerID},
		{Key: "name", Value: ch.Name},
		{Key: "type", Value: ch.Type},
		{Key: "deletedAt", Value: nil},
	})
}

// ApplyChannelDeleted aplica community.channel.deleted: el canal queda con
// deletedAt en vez de borrarse, por la misma razón que una membresía queda
// left. Si el deleted llega antes que su created, se crea el documento ya
// borrado y el created, más viejo, se ignora.
func (s *ProjectionStore) ApplyChannelDeleted(ctx context.Context, channelID string, occurredAt time.Time) (bool, error) {
	return applyIfNewer(ctx, s.channels, channelID, eventWatermark, occurredAt, bson.D{
		{Key: "deletedAt", Value: occurredAt},
	})
}

// ApplyServerDeleted registra el borrado permanente de serverID y elimina sus
// canales, membresías y mensajes. La marca impide que eventos atrasados vuelvan
// a habilitar el servidor.
func (s *ProjectionStore) ApplyServerDeleted(ctx context.Context, serverID string, occurredAt time.Time) (bool, error) {
	var deleted deletedServerDoc
	err := s.deletedServers.FindOne(ctx, bson.D{{Key: "_id", Value: serverID}}).Decode(&deleted)
	tombstoneCreated := false
	if errors.Is(err, mongo.ErrNoDocuments) {
		userIDs, err := s.activeMemberIDs(ctx, serverID)
		if err != nil {
			return false, err
		}
		tombstone, err := s.deletedServers.UpdateOne(ctx,
			bson.D{{Key: "_id", Value: serverID}},
			bson.D{{Key: "$setOnInsert", Value: bson.D{
				{Key: "deletedAt", Value: occurredAt},
				{Key: "userIds", Value: userIDs},
			}}},
			options.UpdateOne().SetUpsert(true),
		)
		if err != nil && !mongo.IsDuplicateKeyError(err) {
			return false, fmt.Errorf("mark server %s deleted: %w", serverID, err)
		}
		tombstoneCreated = tombstone != nil && tombstone.UpsertedCount > 0
	} else if err != nil {
		return false, fmt.Errorf("find deleted server %s: %w", serverID, err)
	}
	resChannels, err := s.channels.DeleteMany(ctx, bson.D{{Key: "serverId", Value: serverID}})
	if err != nil {
		return false, fmt.Errorf("delete channels for server %s: %w", serverID, err)
	}
	resMemberships, err := s.memberships.DeleteMany(ctx, bson.D{{Key: "serverId", Value: serverID}})
	if err != nil {
		return false, fmt.Errorf("delete memberships for server %s: %w", serverID, err)
	}
	resMessages, err := s.messages.DeleteMany(ctx, bson.D{{Key: "serverId", Value: serverID}})
	if err != nil {
		return false, fmt.Errorf("delete messages for server %s: %w", serverID, err)
	}
	if _, err := s.reportSnapshots.DeleteMany(ctx, bson.D{{Key: "serverId", Value: serverID}}); err != nil {
		return false, fmt.Errorf("delete report snapshots for server %s: %w", serverID, err)
	}
	return tombstoneCreated ||
		resChannels.DeletedCount > 0 ||
		resMemberships.DeletedCount > 0 ||
		resMessages.DeletedCount > 0, nil
}

// ServerMembers devuelve los miembros activos capturados al borrar serverID.
// Se conserva en el tombstone para que los avisos UI no dependan del orden
// entre este evento y los relevos de membresía.
func (s *ProjectionStore) ServerMembers(ctx context.Context, serverID string) ([]string, error) {
	var doc deletedServerDoc
	err := s.deletedServers.FindOne(ctx, bson.D{{Key: "_id", Value: serverID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return s.activeMemberIDs(ctx, serverID)
	}
	if err != nil {
		return nil, fmt.Errorf("find deleted server members: %w", err)
	}
	return doc.UserIDs, nil
}

func (s *ProjectionStore) activeMemberIDs(ctx context.Context, serverID string) ([]string, error) {
	cur, err := s.memberships.Find(ctx, bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "status", Value: string(domain.MembershipActive)},
	}, options.Find().SetProjection(bson.D{{Key: "userId", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find active members of server %s: %w", serverID, err)
	}
	defer cur.Close(ctx)
	var docs []struct {
		UserID string `bson:"userId"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode active members of server %s: %w", serverID, err)
	}
	userIDs := make([]string, len(docs))
	for i, doc := range docs {
		userIDs[i] = doc.UserID
	}
	return userIDs, nil
}

// ApplyMembership aplica community.member.joined (status active) y
// community.member.left (status left).
//
// Irse pone los permisos en cero. Si no, el bitmask sobrevivía al abandono: un
// member.joined posterior dejaba al usuario activo con los permisos de antes
// hasta que llegara el permissions-changed nuevo, y si ese se perdía —el
// publish de community no corta la operación si falla— quedaban para siempre.
// Eso contradice que cero sea "sin permisos": quien vuelve no tiene por qué
// conservar lo que le habían dado.
//
// La marca de agua sigue siendo la de la membresía, no la de los permisos: el
// cero es una consecuencia del left, no un permissions-changed. Un
// permissions-changed más viejo que el left tampoco lo revive, porque su propia
// marca quedó atrás.
//
// No toca mutedUntil (SCRUM-71): el silencio sobrevive a irse y volver. Si el
// left lo borrara, salir y volver a entrar con una invitación levantaría el
// silencio.
func (s *ProjectionStore) ApplyMembership(ctx context.Context, m domain.Membership, occurredAt time.Time) (bool, error) {
	deleted, err := s.serverDeleted(ctx, m.ServerID)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	fields := bson.D{
		{Key: "serverId", Value: m.ServerID},
		{Key: "userId", Value: m.UserID},
		{Key: "status", Value: string(m.Status)},
	}
	if m.Status == domain.MembershipLeft {
		fields = append(fields, bson.E{Key: "permissions", Value: int64(0)})
	}
	if m.Status == domain.MembershipActive {
		// Desde cuándo es miembro: el mentionCount no cuenta lo anterior, así
		// un @everyone viejo no le llega al que acaba de entrar (SCRUM-47).
		// Volver a entrar lo pisa, y es lo correcto.
		fields = append(fields, bson.E{Key: "joinedAt", Value: occurredAt})
	}
	return applyIfNewer(
		ctx, s.memberships, membershipID(m.ServerID, m.UserID), eventWatermark, occurredAt, fields,
	)
}

// ApplyMemberPermissions aplica community.member.permissions-changed para un
// miembro: guarda el bitmask ya resuelto por community (ADR-0011).
//
// No toca el status: un permissions-changed no dice nada sobre si el usuario
// sigue siendo miembro, y usa su propia marca de agua para no competir con
// los member.joined/.left.
//
// Si llega antes del member.joined, crea el documento con los permisos y sin
// status. Eso deja al usuario como no miembro hasta que llegue el joined, que
// es lo correcto: todavía no sabemos que lo sea.
func (s *ProjectionStore) ApplyMemberPermissions(
	ctx context.Context, serverID, userID string, permissions int64, occurredAt time.Time,
) (bool, error) {
	return s.ApplyMemberAccess(ctx, serverID, userID, permissions, nil, occurredAt)
}

// ApplyMemberAccess es ApplyMemberPermissions con los roles del miembro
// (SCRUM-47). roleIDs se guarda en la misma escritura y con la misma marca de
// agua que los permisos: llegan juntos en el evento y un evento viejo no
// puede pisar a uno nuevo con la mitad.
//
// roleIDs nil quiere decir que el evento no traía el campo (uno publicado
// antes de SCRUM-47) y no toca los que había guardados. Una lista vacía es un
// miembro sin roles, y sí los reemplaza.
func (s *ProjectionStore) ApplyMemberAccess(
	ctx context.Context, serverID, userID string, permissions int64, roleIDs *[]string, occurredAt time.Time,
) (bool, error) {
	deleted, err := s.serverDeleted(ctx, serverID)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	fields := bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "userId", Value: userID},
		{Key: "permissions", Value: permissions},
	}
	if roleIDs != nil {
		stored := *roleIDs
		if stored == nil {
			stored = []string{}
		}
		fields = append(fields, bson.E{Key: "roleIds", Value: stored})
	}
	return applyIfNewer(ctx, s.memberships, membershipID(serverID, userID), permissionsWatermark, occurredAt, fields)
}

// ApplyMemberMute aplica community.member.muted (mutedUntil con valor) y
// community.member.unmuted (mutedUntil nil) para un miembro (SCRUM-71).
//
// Usa su propia marca de agua, muteEventAt, para no competir con los
// member.joined/.left ni con los permisos. unmuted no borra el campo: lo deja
// en null con su marca, que es lo que frena a un muted más viejo que llega
// tarde. Un muted que llega antes del member.joined crea el documento sin
// status, y el joined posterior conserva mutedUntil.
func (s *ProjectionStore) ApplyMemberMute(
	ctx context.Context, serverID, userID string, mutedUntil *time.Time, occurredAt time.Time,
) (bool, error) {
	deleted, err := s.serverDeleted(ctx, serverID)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	var until any // nil se guarda como null, no como campo ausente
	if mutedUntil != nil {
		until = mutedUntil.UTC()
	}
	return applyIfNewer(ctx, s.memberships, membershipID(serverID, userID), muteWatermark, occurredAt, bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "userId", Value: userID},
		{Key: "mutedUntil", Value: until},
	})
}

// membershipDoc es lo que se lee de una membresía para decidir el acceso.
// permissions ausente es 0: sin permisos. Ver el comentario de CanViewServer.
// mutedUntil ausente o null es "sin silencio".
type membershipDoc struct {
	Status      string     `bson:"status"`
	Permissions int64      `bson:"permissions"`
	MutedUntil  *time.Time `bson:"mutedUntil"`
}

func (s *ProjectionStore) membership(ctx context.Context, serverID, userID string) (membershipDoc, error) {
	deleted, err := s.serverDeleted(ctx, serverID)
	if err != nil {
		return membershipDoc{}, err
	}
	if deleted {
		return membershipDoc{}, nil
	}
	var doc membershipDoc
	err = s.memberships.FindOne(ctx, bson.D{
		{Key: "_id", Value: membershipID(serverID, userID)},
	}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return membershipDoc{}, nil
	}
	if err != nil {
		return membershipDoc{}, fmt.Errorf("find membership: %w", err)
	}
	return doc, nil
}

// MemberPermissions devuelve el bitmask de userID en serverID, o 0 si no hay
// membresía proyectada o si todavía no llegó ningún permissions-changed para
// ese miembro.
//
// Cero es "sin permisos", no "sin opinión": quien pregunta corta el acceso.
// community publica permissions-changed en todos los caminos que crean una
// membresía (aceptar invitación, crear servidor, asignar rol, editar un rol),
// así que la ventana sin permisos dura lo que tarda ese evento.
func (s *ProjectionStore) MemberPermissions(ctx context.Context, serverID, userID string) (int64, error) {
	doc, err := s.membership(ctx, serverID, userID)
	if err != nil {
		return 0, err
	}
	return doc.Permissions, nil
}

// MemberAccess devuelve el estado y el bitmask de una membresía en una sola
// lectura, para que el envío de un mensaje no pregunte dos veces por el mismo
// documento.
func (s *ProjectionStore) MemberAccess(
	ctx context.Context, serverID, userID string,
) (domain.MemberAccess, error) {
	doc, err := s.membership(ctx, serverID, userID)
	if err != nil {
		return domain.MemberAccess{}, err
	}
	access := domain.MemberAccess{
		Active:      doc.Status == string(domain.MembershipActive),
		Permissions: doc.Permissions,
	}
	if doc.MutedUntil != nil {
		until := doc.MutedUntil.UTC()
		access.MutedUntil = &until
	}
	return access, nil
}

// CanViewServer indica si userID tiene que recibir los mensajes de serverID:
// ser miembro activo y tener VIEW_CHANNEL.
//
// Es la pregunta que hace el relevo de suscripciones, y está acá y no en el
// hub porque es una regla sobre la proyección, no sobre las conexiones.
//
// Con los permisos por servidor del ADR-0011 alcanza una respuesta por
// servidor: o se ven todos sus canales o ninguno. Los permisos por canal
// (ADR-0012, SCRUM-66) obligarían a decidir por canal, y es el cambio que ese
// ADR anota como el más caro.
func (s *ProjectionStore) CanViewServer(ctx context.Context, serverID, userID string) (bool, error) {
	doc, err := s.membership(ctx, serverID, userID)
	if err != nil {
		return false, err
	}
	if doc.Status != string(domain.MembershipActive) {
		return false, nil
	}
	return domain.HasPermission(doc.Permissions, domain.PermissionViewChannel), nil
}

// Channel devuelve el canal channelID, o domain.ErrChannelNotFound si no
// está en la proyección o está borrado. Un documento sin serverId es un
// canal del que solo llegó el deleted, así que también cuenta como no
// encontrado.
func (s *ProjectionStore) Channel(ctx context.Context, channelID string) (domain.Channel, error) {
	var doc channelDoc
	err := s.channels.FindOne(ctx, bson.D{{Key: "_id", Value: channelID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	if err != nil {
		return domain.Channel{}, fmt.Errorf("find channel: %w", err)
	}
	if doc.DeletedAt != nil || doc.ServerID == "" {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	deleted, err := s.serverDeleted(ctx, doc.ServerID)
	if err != nil {
		return domain.Channel{}, err
	}
	if deleted {
		return domain.Channel{}, domain.ErrChannelNotFound
	}
	return domain.Channel{ID: doc.ID, ServerID: doc.ServerID, Name: doc.Name, Type: doc.Type}, nil
}

// TextChannels devuelve los canales de texto no borrados de serverIDs. Son los
// que pueden tener mensajes sin leer: un canal de voz no tiene historial.
//
// Quien llama pasa los servidores que el usuario puede ver (ActiveServers), así
// que esta consulta no autoriza nada.
func (s *ProjectionStore) TextChannels(ctx context.Context, serverIDs []string) ([]domain.Channel, error) {
	if len(serverIDs) == 0 {
		return nil, nil
	}

	cur, err := s.channels.Find(ctx, bson.D{
		{Key: "serverId", Value: bson.D{{Key: "$in", Value: serverIDs}}},
		{Key: "type", Value: domain.ChannelTypeText},
		{Key: "deletedAt", Value: nil},
	})
	if err != nil {
		return nil, fmt.Errorf("find text channels: %w", err)
	}
	defer cur.Close(ctx)

	var docs []channelDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode text channels: %w", err)
	}

	channels := make([]domain.Channel, len(docs))
	for i, d := range docs {
		channels[i] = domain.Channel{ID: d.ID, ServerID: d.ServerID, Name: d.Name, Type: d.Type}
	}
	return s.withoutDeletedServerChannels(ctx, channels)
}

// IsActiveMember indica si userID es miembro activo de serverID.
func (s *ProjectionStore) IsActiveMember(ctx context.Context, serverID, userID string) (bool, error) {
	deleted, err := s.serverDeleted(ctx, serverID)
	if err != nil {
		return false, err
	}
	if deleted {
		return false, nil
	}
	n, err := s.memberships.CountDocuments(ctx, bson.D{
		{Key: "_id", Value: membershipID(serverID, userID)},
		{Key: "status", Value: string(domain.MembershipActive)},
	}, options.Count().SetLimit(1))
	if err != nil {
		return false, fmt.Errorf("find membership: %w", err)
	}
	return n > 0, nil
}

// ActiveServers devuelve los servidores cuyos mensajes tiene que recibir
// userID: los que es miembro activo y además puede ver. Es la foto con la que
// se suscribe una conexión al abrirse.
//
// El filtro por VIEW_CHANNEL no es decorativo: el relevo desuscribe en vivo a
// quien pierde el permiso, pero cualquier reconexión volvía a suscribirlo acá,
// y reconectar es lo más común. Es la misma regla que `CanViewServer`, escrita
// como consulta porque acá se piden todos los servidores de un usuario.
//
// `$bitsAllSet` deja afuera además a las membresías sin bitmask —las que se
// proyectaron antes de que existieran los permisos—, que es el lado correcto
// al que fallar: sin permiso conocido, no se recibe.
func (s *ProjectionStore) ActiveServers(ctx context.Context, userID string) ([]string, error) {
	return s.serversOf(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "status", Value: string(domain.MembershipActive)},
		{Key: "permissions", Value: bson.D{
			{Key: "$bitsAllSet", Value: domain.PermissionViewChannel},
		}},
	})
}

// MemberServers devuelve los servidores donde userID es miembro activo, sin
// mirar permisos. Es la foto de la suscripción a avisos (ADR-0019): un aviso
// no lleva datos, así que le llega también a quien no tiene VIEW_CHANNEL. Usa
// el mismo índice {userId, status} que ActiveServers.
func (s *ProjectionStore) MemberServers(ctx context.Context, userID string) ([]string, error) {
	return s.serversOf(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "status", Value: string(domain.MembershipActive)},
	})
}

// MembersWithPermission devuelve los miembros activos de serverID cuyo
// bitmask tiene todos los bits de permission. Los avisos que no son para todo
// el servidor salen de acá: los reportes van a MODERATE_MEMBERS (ADR-0021) y
// el registro de auditoría a VIEW_AUDIT_LOG. community ya manda resueltos los
// bits para el owner y para ADMINISTRATOR.
func (s *ProjectionStore) MembersWithPermission(ctx context.Context, serverID string, permission int64) ([]string, error) {
	cursor, err := s.memberships.Find(ctx, bson.D{
		{Key: "serverId", Value: serverID},
		{Key: "status", Value: string(domain.MembershipActive)},
		{Key: "permissions", Value: bson.D{
			{Key: "$bitsAllSet", Value: permission},
		}},
	}, options.Find().SetProjection(bson.D{{Key: "userId", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find members of server %s with permission %d: %w", serverID, permission, err)
	}
	var docs []struct {
		UserID string `bson:"userId"`
	}
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode members of server %s with permission %d: %w", serverID, permission, err)
	}
	userIDs := make([]string, 0, len(docs))
	for _, doc := range docs {
		userIDs = append(userIDs, doc.UserID)
	}
	return userIDs, nil
}

// serversOf devuelve el serverId de las membresías que cumplen filter.
func (s *ProjectionStore) serversOf(ctx context.Context, filter bson.D) ([]string, error) {
	cursor, err := s.memberships.Find(ctx, filter, options.Find().SetProjection(bson.D{{Key: "serverId", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find servers of the user: %w", err)
	}

	var docs []struct {
		ServerID string `bson:"serverId"`
	}
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("read servers of the user: %w", err)
	}

	servers := make([]string, 0, len(docs))
	for _, d := range docs {
		servers = append(servers, d.ServerID)
	}
	return s.withoutDeletedServers(ctx, servers)
}

func (s *ProjectionStore) serverDeleted(ctx context.Context, serverID string) (bool, error) {
	err := s.deletedServers.FindOne(ctx, bson.D{{Key: "_id", Value: serverID}}).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("find deleted server %s: %w", serverID, err)
	}
	return true, nil
}

func (s *ProjectionStore) withoutDeletedServers(ctx context.Context, serverIDs []string) ([]string, error) {
	if len(serverIDs) == 0 {
		return serverIDs, nil
	}
	cur, err := s.deletedServers.Find(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: serverIDs}}}})
	if err != nil {
		return nil, fmt.Errorf("find deleted servers: %w", err)
	}
	defer cur.Close(ctx)
	var deleted []struct {
		ID string `bson:"_id"`
	}
	if err := cur.All(ctx, &deleted); err != nil {
		return nil, fmt.Errorf("decode deleted servers: %w", err)
	}
	deletedSet := make(map[string]struct{}, len(deleted))
	for _, server := range deleted {
		deletedSet[server.ID] = struct{}{}
	}
	active := make([]string, 0, len(serverIDs))
	for _, serverID := range serverIDs {
		if _, isDeleted := deletedSet[serverID]; !isDeleted {
			active = append(active, serverID)
		}
	}
	return active, nil
}

func (s *ProjectionStore) withoutDeletedServerChannels(ctx context.Context, channels []domain.Channel) ([]domain.Channel, error) {
	serverIDs := make([]string, 0, len(channels))
	for _, channel := range channels {
		serverIDs = append(serverIDs, channel.ServerID)
	}
	activeServers, err := s.withoutDeletedServers(ctx, serverIDs)
	if err != nil {
		return nil, err
	}
	activeSet := make(map[string]struct{}, len(activeServers))
	for _, serverID := range activeServers {
		activeSet[serverID] = struct{}{}
	}
	activeChannels := make([]domain.Channel, 0, len(channels))
	for _, channel := range channels {
		if _, ok := activeSet[channel.ServerID]; ok {
			activeChannels = append(activeChannels, channel)
		}
	}
	return activeChannels, nil
}

// MentionTargets resuelve las menciones de un mensaje contra la proyección con
// una sola consulta (SCRUM-47).
//
// visible tiene, de los userIDs pedidos, los que son miembros activos con
// VIEW_CHANNEL: a los demás no se los menciona. roleMembers son los miembros
// activos con VIEW_CHANNEL que tienen alguno de roleIDs, sin repetidos. Un
// miembro sin VIEW_CHANNEL no se avisa porque no vería el mensaje.
//
// Un servidor borrado no tiene a nadie.
func (s *ProjectionStore) MentionTargets(
	ctx context.Context, serverID string, userIDs, roleIDs []string,
) (visible map[string]bool, roleMembers []string, err error) {
	visible = map[string]bool{}
	roleMembers = []string{}
	if len(userIDs) == 0 && len(roleIDs) == 0 {
		return visible, roleMembers, nil
	}
	deleted, err := s.serverDeleted(ctx, serverID)
	if err != nil {
		return nil, nil, err
	}
	if deleted {
		return visible, roleMembers, nil
	}

	// Los usuarios se buscan por _id, que es "serverId:userId": no recorre
	// nada. Los roles, por el índice {serverId, roleIds}.
	var branches bson.A
	if len(userIDs) > 0 {
		ids := make([]string, len(userIDs))
		for i, id := range userIDs {
			ids[i] = membershipID(serverID, id)
		}
		branches = append(branches, bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}})
	}
	if len(roleIDs) > 0 {
		branches = append(branches, bson.D{
			{Key: "serverId", Value: serverID},
			{Key: "roleIds", Value: bson.D{{Key: "$in", Value: roleIDs}}},
		})
	}
	cur, err := s.memberships.Find(ctx, bson.D{
		{Key: "status", Value: string(domain.MembershipActive)},
		{Key: "$or", Value: branches},
	}, options.Find().SetProjection(bson.D{{Key: "userId", Value: 1}, {Key: "permissions", Value: 1}, {Key: "roleIds", Value: 1}}))
	if err != nil {
		return nil, nil, fmt.Errorf("find mention targets of server %s: %w", serverID, err)
	}
	defer cur.Close(ctx)

	var docs []struct {
		UserID      string   `bson:"userId"`
		Permissions int64    `bson:"permissions"`
		RoleIDs     []string `bson:"roleIds"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		return nil, nil, fmt.Errorf("decode mention targets of server %s: %w", serverID, err)
	}

	asked := make(map[string]bool, len(userIDs))
	for _, id := range userIDs {
		asked[id] = true
	}
	wanted := make(map[string]bool, len(roleIDs))
	for _, id := range roleIDs {
		wanted[id] = true
	}
	for _, d := range docs {
		if !domain.HasPermission(d.Permissions, domain.PermissionViewChannel) {
			continue
		}
		if asked[d.UserID] {
			visible[d.UserID] = true
		}
		for _, r := range d.RoleIDs {
			if wanted[r] {
				roleMembers = append(roleMembers, d.UserID)
				break
			}
		}
	}
	return visible, roleMembers, nil
}

// MentionContext devuelve, por servidor, los roles y la fecha de ingreso de
// userID en los servidores que ve (los mismos que ActiveServers), para contar
// sus menciones al leer los no leídos (SCRUM-47).
func (s *ProjectionStore) MentionContext(ctx context.Context, userID string) (map[string]domain.MentionContext, error) {
	cur, err := s.memberships.Find(ctx, bson.D{
		{Key: "userId", Value: userID},
		{Key: "status", Value: string(domain.MembershipActive)},
		{Key: "permissions", Value: bson.D{{Key: "$bitsAllSet", Value: domain.PermissionViewChannel}}},
	}, options.Find().SetProjection(bson.D{{Key: "serverId", Value: 1}, {Key: "roleIds", Value: 1}, {Key: "joinedAt", Value: 1}}))
	if err != nil {
		return nil, fmt.Errorf("find mention context of the user: %w", err)
	}
	defer cur.Close(ctx)

	var docs []struct {
		ServerID string     `bson:"serverId"`
		RoleIDs  []string   `bson:"roleIds"`
		JoinedAt *time.Time `bson:"joinedAt"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("decode mention context of the user: %w", err)
	}

	servers := make([]string, len(docs))
	for i, d := range docs {
		servers[i] = d.ServerID
	}
	live, err := s.withoutDeletedServers(ctx, servers)
	if err != nil {
		return nil, err
	}
	alive := make(map[string]bool, len(live))
	for _, id := range live {
		alive[id] = true
	}

	out := make(map[string]domain.MentionContext, len(live))
	for _, d := range docs {
		if !alive[d.ServerID] {
			continue
		}
		mc := domain.MentionContext{RoleIDs: d.RoleIDs}
		if mc.RoleIDs == nil {
			mc.RoleIDs = []string{}
		}
		if d.JoinedAt != nil {
			at := d.JoinedAt.UTC()
			mc.JoinedAt = &at
		}
		out[d.ServerID] = mc
	}
	return out, nil
}

func membershipID(serverID, userID string) string {
	return serverID + ":" + userID
}

// applyIfNewer hace $set de fields (más la marca de agua watermark) sobre el
// documento id, solo si no existe, si todavía no tiene esa marca, o si su
// marca es anterior a occurredAt. Devuelve applied=false cuando el evento es
// más viejo o igual que el último aplicado, que no es un error: es un evento
// repetido o fuera de orden.
//
// La marca es un parámetro porque un mismo documento lo escriben flujos de
// eventos independientes, cada uno con la suya (ver eventWatermark,
// permissionsWatermark y muteWatermark).
//
// El filtro acepta la marca ausente, y eso no es un detalle: un documento
// creado por un flujo no tiene la marca del otro, así que sin esa rama el
// primer evento del segundo flujo no matchearía, el upsert chocaría por
// clave duplicada y el evento se perdería en silencio.
//
// Con el documento ya existente y el filtro sin match, el upsert intenta
// insertar otro con el mismo _id y falla por clave duplicada: esa es la
// señal de evento viejo. Pero la clave duplicada también sale si dos
// instancias hacen upsert del mismo documento nuevo a la vez, y ahí el
// perdedor puede ser el evento más nuevo. Por eso se reintenta una vez sin
// upsert: si el documento que ganó es más viejo, el filtro ahora matchea.
func applyIfNewer(
	ctx context.Context, coll *mongo.Collection, id, watermark string, occurredAt time.Time, fields bson.D,
) (bool, error) {
	filter := bson.D{
		{Key: "_id", Value: id},
		{Key: "$or", Value: bson.A{
			bson.D{{Key: watermark, Value: bson.D{{Key: "$lt", Value: occurredAt}}}},
			bson.D{{Key: watermark, Value: bson.D{{Key: "$exists", Value: false}}}},
		}},
	}
	update := bson.D{{Key: "$set", Value: append(fields, bson.E{Key: watermark, Value: occurredAt})}}

	_, err := coll.UpdateOne(ctx, filter, update, options.UpdateOne().SetUpsert(true))
	if err == nil {
		return true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return false, fmt.Errorf("apply event to %s %s: %w", coll.Name(), id, err)
	}

	res, err := coll.UpdateOne(ctx, filter, update)
	if err != nil {
		return false, fmt.Errorf("apply event to %s %s: %w", coll.Name(), id, err)
	}
	return res.MatchedCount > 0, nil
}
