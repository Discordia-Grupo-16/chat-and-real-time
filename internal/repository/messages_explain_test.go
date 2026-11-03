package repository

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/config"
)

// El GET de no leídos pide el último mensaje de todos los canales del usuario
// en cada carga y en cada reconexión. Si la agregación recorriera la colección,
// el costo crecería con el historial entero del servicio y no con la cantidad
// de canales. Este test mira el plan de Mongo y falla si deja de usar el índice.
func TestLastMessagesPipeline_UsesTheChannelIndexNotACollectionScan(t *testing.T) {
	cfg := config.Load()
	cfg.MongoConnectTimeout = 2 * time.Second
	cfg.MongoServerSelectionTimeout = 2 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, err := Connect(ctx, cfg)
	if err != nil {
		t.Skipf("no hay un MongoDB alcanzable en %q, se salta el test de integración: %v", cfg.MongoURI, err)
	}
	defer func() { _ = client.Disconnect(context.Background()) }()

	db := client.Database(fmt.Sprintf("%s_test_%d", cfg.MongoDB, time.Now().UnixNano()))
	defer func() { _ = db.Drop(context.Background()) }()
	require.NoError(t, EnsureIndexes(context.Background(), db, IndexSpecs{MessagesCollection: MessagesIndexes()}))
	// Con la colección vacía el planner puede elegir distinto: se llena con
	// canales y mensajes suficientes para que el plan sea el de producción.
	var docs []any
	for c := 0; c < 20; c++ {
		for m := 0; m < 50; m++ {
			docs = append(docs, messageDoc{
				ID:              fmt.Sprintf("m-%d-%d", c, m),
				ChannelID:       fmt.Sprintf("c-%d", c),
				ClientMessageID: fmt.Sprintf("cm-%d-%d", c, m),
				CreatedAt:       time.Now().Add(time.Duration(m) * time.Second),
			})
		}
	}
	_, err = db.Collection(MessagesCollection).InsertMany(context.Background(), docs)
	require.NoError(t, err)

	var explained bson.M
	err = db.RunCommand(context.Background(), bson.D{
		{Key: "explain", Value: bson.D{
			{Key: "aggregate", Value: MessagesCollection},
			{Key: "pipeline", Value: lastMessagesPipeline([]string{"c-1", "c-2", "c-3"})},
			{Key: "cursor", Value: bson.D{}},
		}},
		{Key: "verbosity", Value: "queryPlanner"},
	}).Decode(&explained)
	require.NoError(t, err)

	plan, err := bson.MarshalExtJSON(explained, false, false)
	require.NoError(t, err)
	require.NotContains(t, string(plan), "COLLSCAN",
		"got = a collection scan, want an index scan: the last-message lookup must not grow with the whole history")
	// DISTINCT_SCAN toma un documento por canal del índice en vez de leer
	// todos los mensajes y agrupar: es lo que hace que el costo dependa de la
	// cantidad de canales y no del historial. Un IXSCAN común también evita el
	// COLLSCAN, pero recorrería todos los mensajes de cada canal.
	require.Contains(t, string(plan), "DISTINCT_SCAN",
		"got = a plan that reads every message of the channel, want one index key per channel")
}
