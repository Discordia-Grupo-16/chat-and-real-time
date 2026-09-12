package main

import (
	"log/slog"
	"os"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/config"
)

func main() {
	cfg := config.Load()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("starting discordia-chat", "env", cfg.Env, "port", cfg.Port)
}
