// Package bus es el puente de discordia-chat con el bus de eventos: publica
// chat.message.sent cuando una instancia acepta un mensaje y, en cada
// instancia, consume ese mismo evento para empujarlo a los clientes
// WebSocket que tiene conectados. Lo mismo hace con chat.read-state.updated
// para las otras sesiones de quien marcó algo como leído.
//
// Depende de pubsub.Bus (el cliente compartido de INF-06) y no del cliente
// de RabbitMQ concreto, así que todo lo de acá se prueba con el bus en
// memoria de pubsubtest, sin broker.
package bus
