// Package config carga la configuración de discordia-chat desde variables de entorno.
package config

import "os"

// Config agrupa la configuración del servicio. Todos los campos tienen un
// valor por defecto razonable para desarrollo local; en despliegue se
// sobreescriben por variable de entorno (ver .env.example).
type Config struct {
	Env      string
	Port     string
	MongoURI string
	MongoDB  string
	LogLevel string
}

// Load lee la configuración desde el entorno del proceso.
func Load() Config {
	return Config{
		Env:      getEnv("APP_ENV", "development"),
		Port:     getEnv("PORT", "8080"),
		MongoURI: getEnv("MONGO_URI", "mongodb://localhost:27017"),
		MongoDB:  getEnv("MONGO_DB_NAME", "discordia_chat"),
		LogLevel: getEnv("LOG_LEVEL", "info"),
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}
