package repository

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MongoChecker adapta un *mongo.Client a transport.ReadinessChecker (interfaz
// estructural, sin importar transport desde acá) para que /readyz pueda
// verificar Mongo sin conocer el driver.
type MongoChecker struct {
	Client *mongo.Client
}

// Ready hace ping a Mongo con el contexto del request entrante, así el
// timeout de /readyz lo controla quien llama, no un valor fijo acá.
func (m MongoChecker) Ready(ctx context.Context) error {
	return m.Client.Ping(ctx, nil)
}
