// Package config carga la configuración de discordia-chat desde variables de entorno.
package config

import (
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
)

// Config agrupa la configuración del servicio. Todos los campos tienen un
// valor por defecto razonable para desarrollo local; en despliegue se
// sobreescriben por variable de entorno (ver .env.example).
type Config struct {
	Env      string
	Port     string
	MongoURI string
	MongoDB  string
	LogLevel string

	// InstanceID distingue a esta instancia de las demás (SCRUM-27): cada una
	// escribe su propio latido de presencia. No sale del entorno, se genera en
	// cada arranque.
	InstanceID string

	// MongoMinPoolSize y MongoMaxPoolSize acotan el pool de conexiones del
	// cliente de Mongo. Con MaxPoolSize bajo, un pico de tráfico hace cola
	// en vez de agotar el servidor de Mongo.
	MongoMinPoolSize uint64
	MongoMaxPoolSize uint64

	// MongoConnectTimeout limita cuánto se espera al establecer la conexión
	// TCP inicial. MongoServerSelectionTimeout limita cuánto se espera a que
	// el driver encuentre un servidor apto para una operación (incluye
	// reintentos de descubrimiento de topología). MongoOperationTimeout es
	// el timeout por defecto de cada operación (CSOT) cuando el caller no
	// da uno más corto por contexto.
	MongoConnectTimeout         time.Duration
	MongoServerSelectionTimeout time.Duration
	MongoOperationTimeout       time.Duration

	// CloudinaryCloudName es el cloud name de Cloudinary. Las URLs de los
	// adjuntos deben empezar con https://res.cloudinary.com/<CloudinaryCloudName>/.
	// Si está vacío (desarrollo local) la validación de URL se omite.
	CloudinaryCloudName string

	// MaxMessageLength es CA4: el largo máximo de un mensaje, en runes, no
	// en bytes (un emoji o una tilde no puede costarle al usuario más de un
	// caracter de su límite). El servidor es la única autoridad sobre este
	// número — el front lo usa solo como referencia para el contador
	// (PLAN-SPRINT-1 §3.7).
	MaxMessageLength int

	// Canal de voz (SCRUM-51, ADR-0005). Sin URL, key o secret la voz queda
	// deshabilitada (ver VoiceEnabled): el servicio arranca igual y el
	// endpoint del token responde 503.
	//
	// LiveKitURL es la URL de LiveKit: la recibe el cliente para conectarse y
	// chat la usa para la API de salas, así que los dos tienen que alcanzarla.
	// LiveKitAPIKey y LiveKitAPISecret son secretos (ADR-0007).
	LiveKitURL       string
	LiveKitAPIKey    string
	LiveKitAPISecret string

	// VoiceTokenTTL es la vida del token de LiveKit. Solo limita la conexión
	// inicial: una llamada ya conectada no se corta al vencer.
	// LiveKitAPITimeout limita cada llamada de chat a la API de salas.
	VoiceTokenTTL     time.Duration
	LiveKitAPITimeout time.Duration
}

// Load lee la configuración desde el entorno del proceso.
func Load() Config {
	return Config{
		Env:      getEnv("APP_ENV", "development"),
		Port:     getEnv("PORT", "8080"),
		MongoURI: getEnv("MONGO_URI", "mongodb://localhost:27017"),
		MongoDB:  getEnv("MONGO_DB_NAME", "discordia_chat"),
		LogLevel: getEnv("LOG_LEVEL", "info"),

		InstanceID: uuid.NewString(),

		MongoMinPoolSize: getEnvUint64("MONGO_MIN_POOL_SIZE", 0),
		MongoMaxPoolSize: getEnvUint64("MONGO_MAX_POOL_SIZE", 100),

		MongoConnectTimeout:         getEnvDuration("MONGO_CONNECT_TIMEOUT", 5*time.Second),
		MongoServerSelectionTimeout: getEnvDuration("MONGO_SERVER_SELECTION_TIMEOUT", 5*time.Second),
		MongoOperationTimeout:       getEnvDuration("MONGO_OPERATION_TIMEOUT", 10*time.Second),

		CloudinaryCloudName: getEnv("CLOUDINARY_CLOUD_NAME", ""),

		MaxMessageLength: getEnvInt("MAX_MESSAGE_LENGTH", 2000),

		LiveKitURL:       getEnv("LIVEKIT_URL", ""),
		LiveKitAPIKey:    getEnv("LIVEKIT_API_KEY", ""),
		LiveKitAPISecret: getEnv("LIVEKIT_API_SECRET", ""),

		VoiceTokenTTL:     getEnvDuration("VOICE_TOKEN_TTL", 10*time.Minute),
		LiveKitAPITimeout: getEnvDuration("LIVEKIT_API_TIMEOUT", 3*time.Second),
	}
}

// VoiceEnabled dice si hay configuración suficiente para el canal de voz.
func (c Config) VoiceEnabled() bool {
	return c.LiveKitURL != "" && c.LiveKitAPIKey != "" && c.LiveKitAPISecret != ""
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func getEnvUint64(key string, fallback uint64) uint64 {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func getEnvDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return fallback
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return d
}
