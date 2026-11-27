package repository

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// addReactionAttempts acota los reintentos de AddReaction cuando otra escritura
// cambia el emoji entre sus dos intentos (ver AddReaction). Con un reintento
// alcanza en la práctica; tres dejan margen sin poder quedar en un bucle.
const addReactionAttempts = 3

// errReactionRace es AddReaction sin poder escribir ni explicar por qué en
// addReactionAttempts vueltas. No debería pasar: es un error interno.
var errReactionRace = errors.New("reaction kept changing under concurrent writes")

// AddReaction suma la reacción de userID con emoji al mensaje (SCRUM-49) y
// devuelve el mensaje como quedó. changed=false si ya había reaccionado con ese
// emoji: no se escribe nada, reactionsVersion no sube y el llamador no publica.
//
// Cada escritura es un solo FindOneAndUpdate condicionado, así dos usuarios que
// reaccionan a la vez no se pisan y reactionsVersion sube una vez por cambio:
//
//  1. Sumarse a un emoji que ya está: matchea si el emoji existe y el usuario no
//     está en él, y lo agrega con el operador posicional.
//  2. Emoji nuevo: matchea si el emoji no está y el mensaje tiene menos de
//     domain.MaxReactionEmojis, y lo agrega al final.
//
// Si ninguna matchea, se lee el mensaje para decir por qué. Si el motivo
// desapareció mientras tanto (otro creó o vació el emoji entre los dos pasos),
// se vuelve a intentar.
//
// Devuelve domain.ErrMessageNotFound si el mensaje no existe en el canal o está
// borrado, y domain.ErrTooManyReactions si el emoji es nuevo y no hay lugar.
func (s *MessageStore) AddReaction(ctx context.Context, channelID, messageID, emoji, userID string) (msg domain.Message, changed bool, err error) {
	join := bson.D{
		{Key: "$push", Value: bson.D{{Key: "reactions.$.userIds", Value: userID}}},
		{Key: "$inc", Value: bson.D{{Key: "reactionsVersion", Value: 1}}},
	}
	create := bson.D{
		{Key: "$push", Value: bson.D{{Key: "reactions", Value: reactionDoc{Emoji: emoji, UserIDs: []string{userID}}}}},
		{Key: "$inc", Value: bson.D{{Key: "reactionsVersion", Value: 1}}},
	}

	for range addReactionAttempts {
		doc, ok, err := s.updateReactions(ctx, reactionFilter(channelID, messageID,
			bson.E{Key: "reactions", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
				{Key: "emoji", Value: emoji},
				{Key: "userIds", Value: bson.D{{Key: "$ne", Value: userID}}},
			}}}},
		), join)
		if err != nil {
			return domain.Message{}, false, err
		}
		if ok {
			return toMessage(doc), true, nil
		}

		doc, ok, err = s.updateReactions(ctx, reactionFilter(channelID, messageID,
			bson.E{Key: "reactions.emoji", Value: bson.D{{Key: "$ne", Value: emoji}}},
			// Hay lugar si no existe la posición del último emoji permitido.
			bson.E{Key: fmt.Sprintf("reactions.%d", domain.MaxReactionEmojis-1), Value: bson.D{{Key: "$exists", Value: false}}},
		), create)
		if err != nil {
			return domain.Message{}, false, err
		}
		if ok {
			return toMessage(doc), true, nil
		}

		current, err := s.findVisible(ctx, channelID, messageID)
		if err != nil {
			return domain.Message{}, false, err
		}
		users, present := reactionUsers(current, emoji)
		switch {
		case present && slices.Contains(users, userID):
			return toMessage(current), false, nil
		case !present && len(current.Reactions) >= domain.MaxReactionEmojis:
			return domain.Message{}, false, domain.ErrTooManyReactions
		}
		// Otro creó o vació el emoji entre los dos intentos: otra vuelta.
	}
	return domain.Message{}, false, fmt.Errorf("add reaction: %w", errReactionRace)
}

// RemoveReaction saca la reacción de userID con emoji del mensaje y devuelve el
// mensaje como quedó. Si era la última reacción con ese emoji, el emoji sale de
// la lista. changed=false si el usuario no tenía esa reacción.
//
// Es un FindOneAndUpdate con un pipeline de agregación: sacar al usuario, sacar
// el emoji si quedó vacío y subir reactionsVersion pasan en la misma escritura.
// Con un $pull seguido de una limpieza aparte, otra reacción podría ver el
// emoji vacío entre las dos, y ocuparía un lugar del tope de emojis.
//
// Devuelve domain.ErrMessageNotFound si el mensaje no existe en el canal o está
// borrado.
func (s *MessageStore) RemoveReaction(ctx context.Context, channelID, messageID, emoji, userID string) (msg domain.Message, changed bool, err error) {
	// $literal porque en una expresión de agregación un string que empieza con
	// $ es una ruta de campo. Un emoji o un UUID no pueden empezar así, pero no
	// depende de que la validación de arriba lo garantice.
	withoutUser := bson.D{{Key: "$filter", Value: bson.D{
		{Key: "input", Value: "$$r.userIds"},
		{Key: "as", Value: "u"},
		{Key: "cond", Value: bson.D{{Key: "$ne", Value: bson.A{"$$u", bson.D{{Key: "$literal", Value: userID}}}}}},
	}}}
	update := mongo.Pipeline{{{Key: "$set", Value: bson.D{
		{Key: "reactions", Value: bson.D{{Key: "$filter", Value: bson.D{
			{Key: "input", Value: bson.D{{Key: "$map", Value: bson.D{
				{Key: "input", Value: "$reactions"},
				{Key: "as", Value: "r"},
				{Key: "in", Value: bson.D{{Key: "$cond", Value: bson.D{
					{Key: "if", Value: bson.D{{Key: "$eq", Value: bson.A{"$$r.emoji", bson.D{{Key: "$literal", Value: emoji}}}}}},
					{Key: "then", Value: bson.D{{Key: "emoji", Value: "$$r.emoji"}, {Key: "userIds", Value: withoutUser}}},
					{Key: "else", Value: "$$r"},
				}}}},
			}}}},
			{Key: "as", Value: "r"},
			{Key: "cond", Value: bson.D{{Key: "$gt", Value: bson.A{bson.D{{Key: "$size", Value: "$$r.userIds"}}, 0}}}},
		}}}},
		{Key: "reactionsVersion", Value: bson.D{{Key: "$add", Value: bson.A{
			bson.D{{Key: "$ifNull", Value: bson.A{"$reactionsVersion", 0}}}, 1,
		}}}},
	}}}}

	doc, ok, err := s.updateReactions(ctx, reactionFilter(channelID, messageID,
		bson.E{Key: "reactions", Value: bson.D{{Key: "$elemMatch", Value: bson.D{
			{Key: "emoji", Value: emoji},
			{Key: "userIds", Value: userID},
		}}}},
	), update)
	if err != nil {
		return domain.Message{}, false, err
	}
	if ok {
		return toMessage(doc), true, nil
	}

	current, err := s.findVisible(ctx, channelID, messageID)
	if err != nil {
		return domain.Message{}, false, err
	}
	return toMessage(current), false, nil
}

// reactionFilter es el mensaje del canal, sin borrar, con las condiciones extra
// de cada escritura.
func reactionFilter(channelID, messageID string, conditions ...bson.E) bson.D {
	filter := bson.D{
		{Key: "_id", Value: messageID},
		{Key: "channelId", Value: channelID},
		notDeleted,
	}
	return append(filter, conditions...)
}

// updateReactions aplica update al documento que matchea filter y lo devuelve
// como quedó. ok=false si no matcheó ninguno, que no es un error: el llamador
// averigua por qué.
func (s *MessageStore) updateReactions(ctx context.Context, filter bson.D, update any) (messageDoc, bool, error) {
	var doc messageDoc
	err := s.coll.FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return messageDoc{}, false, nil
	}
	if err != nil {
		return messageDoc{}, false, fmt.Errorf("update reactions: %w", err)
	}
	return doc, true, nil
}

// findVisible lee el documento del mensaje, o domain.ErrMessageNotFound si no
// existe en el canal o está borrado: un mensaje borrado no acepta ni devuelve
// reacciones.
func (s *MessageStore) findVisible(ctx context.Context, channelID, messageID string) (messageDoc, error) {
	var doc messageDoc
	err := s.coll.FindOne(ctx, reactionFilter(channelID, messageID)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return messageDoc{}, domain.ErrMessageNotFound
	}
	if err != nil {
		return messageDoc{}, fmt.Errorf("find message for reaction: %w", err)
	}
	return doc, nil
}

// reactionUsers devuelve quiénes reaccionaron con emoji en doc, y si el emoji
// está.
func reactionUsers(doc messageDoc, emoji string) ([]string, bool) {
	for _, r := range doc.Reactions {
		if r.Emoji == emoji {
			return r.UserIDs, true
		}
	}
	return nil, false
}
