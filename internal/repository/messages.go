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

// MessageStore persiste mensajes en la colección messages. Alcance mínimo
// del CP1 (PLAN-SPRINT-1 §3.4): insertar y nada más. Leer el historial,
// paginar y editar es SCRUM-46.
type MessageStore struct {
	coll *mongo.Collection
}

// NewMessageStore arma un MessageStore sobre db. Los índices de la colección
// los crea EnsureIndexes al arranque (ver MessagesIndexes).
func NewMessageStore(db *mongo.Database) *MessageStore {
	return &MessageStore{coll: db.Collection(MessagesCollection)}
}

// messageDoc es la forma de un mensaje en Mongo. Va separado de
// domain.Message para que las tags bson no se filtren al dominio.
type messageDoc struct {
	ID              string    `bson:"_id"`
	ChannelID       string    `bson:"channelId"`
	ServerID        string    `bson:"serverId"`
	AuthorID        string    `bson:"authorId"`
	AuthorName      string    `bson:"authorName,omitempty"`
	Content         string    `bson:"content"`
	CreatedAt       time.Time `bson:"createdAt"`
	ClientMessageID string    `bson:"clientMessageId"`
	// EditedAt falta del documento hasta la primera edición.
	EditedAt *time.Time `bson:"editedAt,omitempty"`
	// DeletedAt marca el borrado lógico (SCRUM-45). El documento queda, con su
	// contenido, pero la API no lo devuelve.
	DeletedAt *time.Time `bson:"deletedAt,omitempty"`
	// DeletedBy es quién lo borró: el autor o un moderador.
	DeletedBy string `bson:"deletedBy,omitempty"`
}

// Create inserta msg y devuelve created=true. Si ya había un mensaje con el
// mismo {channelId, clientMessageId} —un reenvío del cliente—, no inserta
// nada y devuelve el que ya estaba, con created=false: el índice único es
// cómo se implementa la idempotencia del reenvío, y el caller le contesta
// al cliente con el ack del original en vez de con un error.
func (s *MessageStore) Create(ctx context.Context, msg domain.Message) (stored domain.Message, created bool, err error) {
	_, err = s.coll.InsertOne(ctx, messageDoc{
		ID:              msg.ID,
		ChannelID:       msg.ChannelID,
		ServerID:        msg.ServerID,
		AuthorID:        msg.AuthorID,
		AuthorName:      msg.AuthorName,
		Content:         msg.Content,
		CreatedAt:       msg.CreatedAt,
		ClientMessageID: msg.ClientMessageID,
	})
	if err == nil {
		return msg, true, nil
	}
	if !mongo.IsDuplicateKeyError(err) {
		return domain.Message{}, false, fmt.Errorf("insert message: %w", err)
	}

	// Un choque de _id (UUID v4) también entra por acá. Es prácticamente
	// imposible, pero si pasa el FindOne no encuentra nada, el envío se
	// rechaza con error y el reintento del cliente sale con otro _id.
	var existing messageDoc
	filter := bson.D{
		{Key: "channelId", Value: msg.ChannelID},
		{Key: "clientMessageId", Value: msg.ClientMessageID},
	}
	if err := s.coll.FindOne(ctx, filter).Decode(&existing); err != nil {
		return domain.Message{}, false, fmt.Errorf("find duplicated message: %w", err)
	}

	return toMessage(existing), false, nil
}

// Edit reemplaza el contenido de un mensaje del autor y le pone editedAt.
// changed=false significa que no se escribió nada porque el contenido ya era
// ese: el mensaje vigente vuelve igual, sin tocar editedAt, y el llamador no
// publica.
//
// Es un solo FindOneAndUpdate condicionado por autor, canal, que no esté
// borrado y que el contenido cambie. Así no hay carrera entre leer y escribir:
// una edición no pisa un borrado ni el mensaje de otro autor aunque ocurran a
// la vez. Solo si no matchea se lee el mensaje, para decir por qué.
//
// Devuelve domain.ErrMessageNotFound si no existe en el canal o está borrado, y
// domain.ErrNotMessageAuthor si existe pero es de otro.
func (s *MessageStore) Edit(ctx context.Context, channelID, messageID, authorID, content string, now time.Time) (msg domain.Message, changed bool, err error) {
	filter := bson.D{
		{Key: "_id", Value: messageID},
		{Key: "channelId", Value: channelID},
		{Key: "authorId", Value: authorID},
		{Key: "deletedAt", Value: bson.D{{Key: "$exists", Value: false}}},
		{Key: "content", Value: bson.D{{Key: "$ne", Value: content}}},
	}
	// Mongo guarda milisegundos. Se trunca acá para que lo que se escribe sea
	// exactamente lo que después lee el historial, y no depender de cómo redondea
	// el driver.
	editedAt := now.UTC().Truncate(time.Millisecond)
	update := bson.D{{Key: "$set", Value: bson.D{
		{Key: "content", Value: content},
		{Key: "editedAt", Value: editedAt},
	}}}

	var doc messageDoc
	err = s.coll.FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc)
	if err == nil {
		return toMessage(doc), true, nil
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Message{}, false, fmt.Errorf("edit message: %w", err)
	}

	err = s.coll.FindOne(ctx, bson.D{
		{Key: "_id", Value: messageID},
		{Key: "channelId", Value: channelID},
	}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Message{}, false, domain.ErrMessageNotFound
	}
	if err != nil {
		return domain.Message{}, false, fmt.Errorf("find message to edit: %w", err)
	}
	if doc.DeletedAt != nil {
		return domain.Message{}, false, domain.ErrMessageNotFound
	}
	if doc.AuthorID != authorID {
		return domain.Message{}, false, domain.ErrNotMessageAuthor
	}
	return toMessage(doc), false, nil
}

// SoftDelete marca el mensaje como borrado por deletedBy (SCRUM-45). Es un
// borrado lógico: el documento y su contenido quedan en Mongo como evidencia de
// moderación, pero la API ya no lo devuelve.
//
// changed=false significa que ya estaba borrado (o que otro lo borró a la vez):
// no se escribe nada y el llamador no publica, así un reintento es inofensivo.
// La autorización la hace el llamador antes, contra el autor del mensaje, que no
// cambia nunca: por eso el filtro solo exige que no esté borrado todavía.
//
// Devuelve domain.ErrMessageNotFound si el mensaje no existe en el canal.
func (s *MessageStore) SoftDelete(ctx context.Context, channelID, messageID, deletedBy string, now time.Time) (deletedAt time.Time, changed bool, err error) {
	deletedAt = now.UTC().Truncate(time.Millisecond)
	res, err := s.coll.UpdateOne(ctx,
		bson.D{
			{Key: "_id", Value: messageID},
			{Key: "channelId", Value: channelID},
			{Key: "deletedAt", Value: bson.D{{Key: "$exists", Value: false}}},
		},
		bson.D{{Key: "$set", Value: bson.D{
			{Key: "deletedAt", Value: deletedAt},
			{Key: "deletedBy", Value: deletedBy},
		}}},
	)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("soft delete message: %w", err)
	}
	if res.MatchedCount == 1 {
		return deletedAt, true, nil
	}
	if _, err := s.Find(ctx, channelID, messageID); err != nil {
		return time.Time{}, false, err
	}
	return time.Time{}, false, nil
}

// notDeleted es la condición que saca del resultado los mensajes borrados. Se
// aplica a lo que se devuelve y nunca a la búsqueda de un ancla: un cliente cuyo
// último mensaje visto se borró tiene que poder seguir usándolo como ancla.
var notDeleted = bson.E{Key: "deletedAt", Value: bson.D{{Key: "$exists", Value: false}}}

// GetHistory devuelve hasta limit mensajes del canal en orden ascendente
// (más viejo primero). Si beforeID no es nil, trae solo mensajes anteriores
// a ese cursor — es la paginación hacia arriba del historial. hasMore es true
// cuando hay mensajes más viejos que el resultado devuelto.
//
// Sin beforeID: carga inicial del canal (los limit mensajes más recientes).
// Con beforeID: el usuario scrolleó hacia arriba y pide la página anterior.
func (s *MessageStore) GetHistory(ctx context.Context, channelID string, beforeID *string, limit int) ([]domain.Message, bool, error) {
	filter := bson.D{{Key: "channelId", Value: channelID}, notDeleted}

	if beforeID != nil {
		var anchor messageDoc
		if err := s.coll.FindOne(ctx, bson.D{
			{Key: "_id", Value: *beforeID},
			{Key: "channelId", Value: channelID},
		}).Decode(&anchor); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, false, domain.ErrBeforeAnchorNotFound
			}
			return nil, false, fmt.Errorf("find before anchor: %w", err)
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "createdAt", Value: bson.D{{Key: "$lt", Value: anchor.CreatedAt}}}},
			bson.D{
				{Key: "createdAt", Value: anchor.CreatedAt},
				{Key: "_id", Value: bson.D{{Key: "$lt", Value: anchor.ID}}},
			},
		}})
	}

	// Pedimos limit+1 para saber si hay más sin hacer un Count aparte.
	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetLimit(int64(limit + 1))

	cur, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("find history: %w", err)
	}
	defer cur.Close(ctx)

	var docs []messageDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("decode history: %w", err)
	}

	hasMore := len(docs) > limit
	if hasMore {
		docs = docs[:limit]
	}

	// La query trajo los más recientes primero; los invertimos para que el
	// caller reciba orden ascendente (más viejo primero), igual que en el chat.
	for i, j := 0, len(docs)-1; i < j; i, j = i+1, j-1 {
		docs[i], docs[j] = docs[j], docs[i]
	}

	msgs := make([]domain.Message, len(docs))
	for i, d := range docs {
		msgs[i] = toMessage(d)
	}
	return msgs, hasMore, nil
}

// GetAfter devuelve los mensajes del canal posteriores al mensaje con afterID,
// en orden ascendente, y hasMore=true si hay más mensajes disponibles después
// de los devueltos. Lo usa el cliente al reconectar: manda el último messageId
// que recibió y recupera lo que se perdió durante la desconexión.
// Si afterID no existe en el canal, devuelve domain.ErrAfterAnchorNotFound.
func (s *MessageStore) GetAfter(ctx context.Context, channelID, afterID string) ([]domain.Message, bool, error) {
	var anchor messageDoc
	err := s.coll.FindOne(ctx, bson.D{
		{Key: "_id", Value: afterID},
		{Key: "channelId", Value: channelID},
	}).Decode(&anchor)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, false, domain.ErrAfterAnchorNotFound
		}
		return nil, false, fmt.Errorf("find after anchor: %w", err)
	}

	filter := bson.D{
		{Key: "channelId", Value: channelID},
		notDeleted,
		{Key: "$or", Value: bson.A{
			bson.D{{Key: "createdAt", Value: bson.D{{Key: "$gt", Value: anchor.CreatedAt}}}},
			bson.D{
				{Key: "createdAt", Value: anchor.CreatedAt},
				{Key: "_id", Value: bson.D{{Key: "$gt", Value: anchor.ID}}},
			},
		}},
	}

	const afterLimit = 200
	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: 1}, {Key: "_id", Value: 1}}).
		SetLimit(int64(afterLimit + 1))

	cur, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("find after: %w", err)
	}
	defer cur.Close(ctx)

	var docs []messageDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("decode after: %w", err)
	}

	hasMore := len(docs) > afterLimit
	if hasMore {
		docs = docs[:afterLimit]
	}

	msgs := make([]domain.Message, len(docs))
	for i, d := range docs {
		msgs[i] = toMessage(d)
	}
	return msgs, hasMore, nil
}

// Find devuelve el mensaje messageID del canal, o domain.ErrMessageNotFound si
// no existe o es de otro canal. Encuentra también los borrados: se puede marcar
// como leído un mensaje que se borró mientras tanto, y el borrado necesita su
// autor para autorizar. Filtrar por canal no es un detalle: es lo que
// impide marcar como leído un canal con el id de un mensaje de uno al que el
// usuario sí puede acceder.
func (s *MessageStore) Find(ctx context.Context, channelID, messageID string) (domain.Message, error) {
	var doc messageDoc
	err := s.coll.FindOne(ctx, bson.D{
		{Key: "_id", Value: messageID},
		{Key: "channelId", Value: channelID},
	}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Message{}, domain.ErrMessageNotFound
	}
	if err != nil {
		return domain.Message{}, fmt.Errorf("find message: %w", err)
	}
	return toMessage(doc), nil
}

// LastMessages devuelve el último mensaje de cada canal de channelIDs, por
// channelId. Un canal sin mensajes no aparece en el mapa.
//
// Es un $sort descendente por la misma tupla del índice {channelId, createdAt,
// _id} seguido de un $group con $first: así Mongo recorre el índice al revés y
// toma un solo mensaje por canal en vez de ordenar todos. "Último" usa el mismo
// orden (createdAt, _id) que el historial y que domain.ReadState.Advances.
func (s *MessageStore) LastMessages(ctx context.Context, channelIDs []string) (map[string]domain.Message, error) {
	last := make(map[string]domain.Message, len(channelIDs))
	if len(channelIDs) == 0 {
		return last, nil
	}

	cur, err := s.coll.Aggregate(ctx, lastMessagesPipeline(channelIDs))
	if err != nil {
		return nil, fmt.Errorf("aggregate last messages: %w", err)
	}
	defer cur.Close(ctx)

	var rows []struct {
		Message messageDoc `bson:"message"`
	}
	if err := cur.All(ctx, &rows); err != nil {
		return nil, fmt.Errorf("decode last messages: %w", err)
	}
	for _, r := range rows {
		if r.Message.DeletedAt == nil {
			last[r.Message.ChannelID] = toMessage(r.Message)
			continue
		}
		// El último mensaje del canal está borrado: es raro, así que se resuelve
		// con una consulta por canal en vez de filtrar en la agregación, que
		// perdería el DISTINCT_SCAN (ver messages_explain_test.go).
		visible, found, err := s.lastVisible(ctx, r.Message.ChannelID)
		if err != nil {
			return nil, err
		}
		if found {
			last[r.Message.ChannelID] = visible
		}
	}
	return last, nil
}

// lastVisible es el último mensaje no borrado del canal. found=false si todos
// están borrados: para los no leídos, el canal queda como uno sin mensajes.
func (s *MessageStore) lastVisible(ctx context.Context, channelID string) (domain.Message, bool, error) {
	var doc messageDoc
	err := s.coll.FindOne(ctx,
		bson.D{{Key: "channelId", Value: channelID}, notDeleted},
		options.FindOne().SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}),
	).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Message{}, false, nil
	}
	if err != nil {
		return domain.Message{}, false, fmt.Errorf("find last visible message: %w", err)
	}
	return toMessage(doc), true, nil
}

func lastMessagesPipeline(channelIDs []string) mongo.Pipeline {
	return mongo.Pipeline{
		{{Key: "$match", Value: bson.D{{Key: "channelId", Value: bson.D{{Key: "$in", Value: channelIDs}}}}}},
		{{Key: "$sort", Value: bson.D{
			{Key: "channelId", Value: -1},
			{Key: "createdAt", Value: -1},
			{Key: "_id", Value: -1},
		}}},
		{{Key: "$group", Value: bson.D{
			{Key: "_id", Value: "$channelId"},
			{Key: "message", Value: bson.D{{Key: "$first", Value: "$$ROOT"}}},
		}}},
	}
}

// Search returns up to limit+1 messages from channelIDs matching the given
// filters, sorted newest-first. query is matched case-insensitively against
// content; author is matched case-insensitively against authorName; beforeID
// is a pagination cursor. Returns hasMore=true when there are older results
// beyond the page.
func (s *MessageStore) Search(ctx context.Context, channelIDs []string, query, author string, beforeID *string, limit int) ([]domain.Message, bool, error) {
	if len(channelIDs) == 0 {
		return nil, false, nil
	}

	filter := bson.D{
		{Key: "channelId", Value: bson.D{{Key: "$in", Value: channelIDs}}},
		notDeleted,
	}
	if query != "" {
		filter = append(filter, bson.E{Key: "content", Value: bson.D{
			{Key: "$regex", Value: query},
			{Key: "$options", Value: "i"},
		}})
	}
	if author != "" {
		filter = append(filter, bson.E{Key: "authorName", Value: bson.D{
			{Key: "$regex", Value: author},
			{Key: "$options", Value: "i"},
		}})
	}
	if beforeID != nil {
		var anchor messageDoc
		if err := s.coll.FindOne(ctx, bson.D{
			{Key: "_id", Value: *beforeID},
			{Key: "channelId", Value: bson.D{{Key: "$in", Value: channelIDs}}},
		}).Decode(&anchor); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, false, domain.ErrBeforeAnchorNotFound
			}
			return nil, false, fmt.Errorf("find search anchor: %w", err)
		}
		filter = append(filter, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "createdAt", Value: bson.D{{Key: "$lt", Value: anchor.CreatedAt}}}},
			bson.D{
				{Key: "createdAt", Value: anchor.CreatedAt},
				{Key: "_id", Value: bson.D{{Key: "$lt", Value: anchor.ID}}},
			},
		}})
	}

	opts := options.Find().
		SetSort(bson.D{{Key: "createdAt", Value: -1}, {Key: "_id", Value: -1}}).
		SetLimit(int64(limit + 1))

	cur, err := s.coll.Find(ctx, filter, opts)
	if err != nil {
		return nil, false, fmt.Errorf("search messages: %w", err)
	}
	defer cur.Close(ctx)

	var docs []messageDoc
	if err := cur.All(ctx, &docs); err != nil {
		return nil, false, fmt.Errorf("decode search results: %w", err)
	}

	hasMore := len(docs) > limit
	if hasMore {
		docs = docs[:limit]
	}

	msgs := make([]domain.Message, len(docs))
	for i, d := range docs {
		msgs[i] = toMessage(d)
	}
	return msgs, hasMore, nil
}

func toMessage(d messageDoc) domain.Message {
	var editedAt *time.Time
	if d.EditedAt != nil {
		utc := d.EditedAt.UTC()
		editedAt = &utc
	}
	return domain.Message{
		EditedAt:        editedAt,
		ID:              d.ID,
		ChannelID:       d.ChannelID,
		ServerID:        d.ServerID,
		AuthorID:        d.AuthorID,
		AuthorName:      d.AuthorName,
		Content:         d.Content,
		CreatedAt:       d.CreatedAt.UTC(),
		ClientMessageID: d.ClientMessageID,
	}
}
