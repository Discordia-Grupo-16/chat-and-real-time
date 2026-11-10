package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/config"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/livekit"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/transport"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/voice"
)

// shutdownTimeout acota cuánto se espera a que terminen los requests HTTP
// en vuelo y a que el hub de WebSocket cierre sus conexiones de forma
// ordenada antes de cerrar igual.
const shutdownTimeout = 10 * time.Second

func main() {
	cfg := config.Load()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("starting discordia-chat", "env", cfg.Env, "port", cfg.Port)

	ctx := context.Background()

	client, err := repository.Connect(ctx, cfg)
	if err != nil {
		logger.Error("mongo connect failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := client.Disconnect(context.WithoutCancel(ctx)); err != nil {
			logger.Error("mongo disconnect failed", "error", err)
		}
	}()

	db := client.Database(cfg.MongoDB)
	if err := repository.EnsureIndexes(ctx, db, repository.IndexSpecs{
		repository.MessagesCollection:      repository.MessagesIndexes(),
		repository.MembershipsCollection:   repository.MembershipsIndexes(),
		repository.ChannelsCollection:      repository.ChannelsIndexes(),
		repository.ReadStatesCollection:    repository.ReadStatesIndexes(),
		repository.VoiceSessionsCollection: repository.VoiceSessionsIndexes(),
	}); err != nil {
		logger.Error("mongo ensure indexes failed", "error", err)
		os.Exit(1)
	}
	logger.Info("mongo ready", "database", cfg.MongoDB)

	projection := repository.NewProjectionStore(db)

	hub := realtime.NewHub()
	go hub.Run(ctx)

	// La voz es opcional por entorno: sin LiveKit configurado, chat arranca
	// igual y el endpoint del token responde 503.
	voiceOpts := []voice.Option{voice.WithLogger(logger)}
	if cfg.VoiceEnabled() {
		voiceOpts = append(voiceOpts, voice.WithLiveKit(
			livekit.NewSigner(cfg.LiveKitAPIKey, cfg.LiveKitAPISecret, cfg.LiveKitURL, cfg.VoiceTokenTTL),
			livekit.NewRoomAdmin(cfg.LiveKitURL, cfg.LiveKitAPIKey, cfg.LiveKitAPISecret),
			cfg.LiveKitAPITimeout,
		))
	} else {
		logger.Warn("voice disabled: LIVEKIT_URL, LIVEKIT_API_KEY or LIVEKIT_API_SECRET missing")
	}
	voiceService := voice.New(projection, repository.NewVoiceSessionStore(db), voiceOpts...)

	// Sin voz no se registra el consumidor de cortes: se pasa un nil sin
	// tipo, no un *voice.Service nil.
	var voiceCutter bus.VoiceAccessCutter
	if cfg.VoiceEnabled() {
		voiceCutter = voiceService
	}

	// Cada instancia consume chat.message.sent de su propia cola y se lo
	// empuja a los clientes que tiene conectados; los eventos de community
	// llegan por una cola compartida y alimentan la proyección de
	// autorización.
	busClient, err := bus.Start(ctx, hub, projection, voiceCutter, logger)
	if err != nil {
		logger.Error("bus start failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := busClient.Close(); err != nil {
			logger.Error("bus close failed", "error", err)
		}
	}()

	// El camino de envío: autoriza contra la proyección, persiste en Mongo,
	// ackea al emisor y publica chat.message.sent, que vuelve a esta y a las
	// demás instancias por el consumer de arriba.
	messageStore := repository.NewMessageStore(db)
	readStateStore := repository.NewReadStateStore(db)
	publisher := bus.NewPublisher(busClient)
	messageSend := transport.NewMessageSendHandler(
		projection,
		messageStore,
		publisher,
		logger,
		transport.WithReadStates(readStateStore),
	)
	readStates := transport.NewReadStates(projection, messageStore, readStateStore, publisher, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("/livez", transport.Livez)
	mux.HandleFunc("/readyz", transport.Readyz(repository.MongoChecker{Client: client}, busClient))
	mux.HandleFunc("/ws", transport.WebSocket(hub,
		transport.NewSubscriptionsOnConnect(projection, logger),
		messageSend, logger, cfg.MaxMessageLength))
	mux.HandleFunc("GET /channels/{channelId}/messages", transport.Messages(projection, messageStore, logger))
	mux.HandleFunc("PATCH /channels/{channelId}/messages/{messageId}",
		transport.EditMessage(projection, messageStore, publisher, cfg.MaxMessageLength, logger))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}",
		transport.DeleteMessage(projection, messageStore, publisher, logger))
	mux.HandleFunc("POST /channels/{channelId}/voice-tokens", transport.VoiceToken(voiceService, logger))
	mux.HandleFunc("GET /users/me/unread", readStates.Unread)
	mux.HandleFunc("PUT /channels/{channelId}/read", readStates.MarkRead)
	mux.HandleFunc("PUT /users/me/read-all", readStates.MarkAllRead)

	server := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErrs := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrs <- err
			return
		}
		serverErrs <- nil
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-serverErrs:
		if err != nil {
			logger.Error("http server failed", "error", err)
			os.Exit(1)
		}
	case sig := <-stop:
		logger.Info("shutdown signal received", "signal", sig.String())

		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			logger.Error("http server shutdown failed", "error", err)
		}

		// Primero se corta el consumo del bus: así no llegan broadcasts
		// nuevos mientras el hub cierra sus conexiones.
		if err := busClient.Close(); err != nil {
			logger.Error("bus close failed", "error", err)
		}

		// server.Shutdown no alcanza a las conexiones WebSocket: quedaron
		// hijacked apenas se aceptó el upgrade, así que el hub las cierra
		// por su cuenta (1001, going away) en vez de dejarlas colgadas.
		hub.Shutdown(shutdownCtx)
	}

	logger.Info("discordia-chat stopped")
}
