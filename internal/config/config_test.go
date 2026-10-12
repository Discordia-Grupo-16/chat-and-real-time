package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestLoad_Defaults(t *testing.T) {
	cfg := Load()

	assert.Equal(t, "development", cfg.Env)
	assert.Equal(t, "8080", cfg.Port)
	assert.Equal(t, "mongodb://localhost:27017", cfg.MongoURI)
	assert.Equal(t, "discordia_chat", cfg.MongoDB)
	assert.Equal(t, "info", cfg.LogLevel)
	assert.Equal(t, uint64(0), cfg.MongoMinPoolSize)
	assert.Equal(t, uint64(100), cfg.MongoMaxPoolSize)
	assert.Equal(t, 5*time.Second, cfg.MongoConnectTimeout)
	assert.Equal(t, 5*time.Second, cfg.MongoServerSelectionTimeout)
	assert.Equal(t, 10*time.Second, cfg.MongoOperationTimeout)
	assert.Equal(t, 2000, cfg.MaxMessageLength)
}

func TestLoad_OverridesFromEnv(t *testing.T) {
	t.Setenv("APP_ENV", "production")
	t.Setenv("PORT", "9090")
	t.Setenv("MONGO_URI", "mongodb://mongo:27017")
	t.Setenv("MONGO_DB_NAME", "discordia_chat_prod")
	t.Setenv("LOG_LEVEL", "warn")
	t.Setenv("MONGO_MIN_POOL_SIZE", "5")
	t.Setenv("MONGO_MAX_POOL_SIZE", "50")
	t.Setenv("MONGO_CONNECT_TIMEOUT", "2s")
	t.Setenv("MONGO_SERVER_SELECTION_TIMEOUT", "3s")
	t.Setenv("MONGO_OPERATION_TIMEOUT", "15s")
	t.Setenv("MAX_MESSAGE_LENGTH", "500")

	cfg := Load()

	assert.Equal(t, "production", cfg.Env)
	assert.Equal(t, "9090", cfg.Port)
	assert.Equal(t, "mongodb://mongo:27017", cfg.MongoURI)
	assert.Equal(t, "discordia_chat_prod", cfg.MongoDB)
	assert.Equal(t, "warn", cfg.LogLevel)
	assert.Equal(t, uint64(5), cfg.MongoMinPoolSize)
	assert.Equal(t, uint64(50), cfg.MongoMaxPoolSize)
	assert.Equal(t, 2*time.Second, cfg.MongoConnectTimeout)
	assert.Equal(t, 3*time.Second, cfg.MongoServerSelectionTimeout)
	assert.Equal(t, 15*time.Second, cfg.MongoOperationTimeout)
	assert.Equal(t, 500, cfg.MaxMessageLength)
}

func TestLoad_EmptyEnvFallsBackToDefault(t *testing.T) {
	t.Setenv("PORT", "")

	cfg := Load()

	assert.Equal(t, "8080", cfg.Port)
}

func TestLoad_InvalidNumericEnvFallsBackToDefault(t *testing.T) {
	t.Setenv("MONGO_MAX_POOL_SIZE", "not-a-number")
	t.Setenv("MONGO_CONNECT_TIMEOUT", "not-a-duration")
	t.Setenv("MAX_MESSAGE_LENGTH", "not-a-number")

	cfg := Load()

	assert.Equal(t, uint64(100), cfg.MongoMaxPoolSize)
	assert.Equal(t, 5*time.Second, cfg.MongoConnectTimeout)
	assert.Equal(t, 2000, cfg.MaxMessageLength)
}

// clearVoiceEnv deja vacías las variables de la voz, para que los tests no
// dependan del entorno de quien los corre.
func clearVoiceEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"LIVEKIT_URL", "LIVEKIT_API_URL", "LIVEKIT_API_KEY", "LIVEKIT_API_SECRET",
		"VOICE_TOKEN_TTL", "LIVEKIT_API_TIMEOUT",
	} {
		t.Setenv(key, "")
	}
}

func TestLoad_VoiceDefaults(t *testing.T) {
	clearVoiceEnv(t)

	cfg := Load()

	assert.Empty(t, cfg.LiveKitURL)
	assert.Empty(t, cfg.LiveKitAPIURL)
	assert.Empty(t, cfg.LiveKitAPIKey)
	assert.Empty(t, cfg.LiveKitAPISecret)
	assert.Equal(t, 10*time.Minute, cfg.VoiceTokenTTL)
	assert.Equal(t, 3*time.Second, cfg.LiveKitAPITimeout)
	assert.False(t, cfg.VoiceEnabled())
}

func TestLoad_VoiceOverridesFromEnv(t *testing.T) {
	clearVoiceEnv(t)
	t.Setenv("LIVEKIT_URL", "wss://discordia.livekit.cloud")
	t.Setenv("LIVEKIT_API_URL", "http://livekit:7880")
	t.Setenv("LIVEKIT_API_KEY", "key")
	t.Setenv("LIVEKIT_API_SECRET", "shh")
	t.Setenv("VOICE_TOKEN_TTL", "5m")
	t.Setenv("LIVEKIT_API_TIMEOUT", "1s")

	cfg := Load()

	assert.Equal(t, "wss://discordia.livekit.cloud", cfg.LiveKitURL)
	assert.Equal(t, "http://livekit:7880", cfg.LiveKitAPIURL)
	assert.Equal(t, "key", cfg.LiveKitAPIKey)
	assert.Equal(t, "shh", cfg.LiveKitAPISecret)
	assert.Equal(t, 5*time.Minute, cfg.VoiceTokenTTL)
	assert.Equal(t, time.Second, cfg.LiveKitAPITimeout)
}

func TestLoad_LiveKitAPIURLFallsBackToLiveKitURL(t *testing.T) {
	clearVoiceEnv(t)
	t.Setenv("LIVEKIT_URL", "ws://localhost:7880")

	cfg := Load()

	assert.Equal(t, "ws://localhost:7880", cfg.LiveKitAPIURL)
}

func TestConfig_VoiceEnabled(t *testing.T) {
	full := Config{LiveKitURL: "ws://localhost:7880", LiveKitAPIKey: "devkey", LiveKitAPISecret: "secret"}

	tests := []struct {
		name string
		cfg  func() Config
		want bool
	}{
		{"url, key y secret", func() Config { return full }, true},
		{"sin url", func() Config { c := full; c.LiveKitURL = ""; return c }, false},
		{"sin key", func() Config { c := full; c.LiveKitAPIKey = ""; return c }, false},
		{"sin secret", func() Config { c := full; c.LiveKitAPISecret = ""; return c }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.cfg().VoiceEnabled())
		})
	}
}
