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

	"github.com/livekit/protocol/auth"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/bus"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/config"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/livekit"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/presence"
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
	logger.Info("starting discordia-chat", "env", cfg.Env, "port", cfg.Port, "instanceId", cfg.InstanceID)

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
		repository.MessagesCollection:             repository.MessagesIndexes(),
		repository.MembershipsCollection:          repository.MembershipsIndexes(),
		repository.ChannelsCollection:             repository.ChannelsIndexes(),
		repository.ReadStatesCollection:           repository.ReadStatesIndexes(),
		repository.NotificationSettingsCollection: repository.NotificationSettingsIndexes(),
		repository.VoiceSessionsCollection:        repository.VoiceSessionsIndexes(),
		repository.VoiceRoomsCollection:           repository.VoiceRoomsIndexes(),
		repository.ReportSnapshotsCollection:      repository.ReportSnapshotsIndexes(),
		repository.BannedWordsCollection:          repository.BannedWordsIndexes(),
		repository.PresenceInstancesCollection:    repository.PresenceInstancesIndexes(),
	}); err != nil {
		logger.Error("mongo ensure indexes failed", "error", err)
		os.Exit(1)
	}
	logger.Info("mongo ready", "database", cfg.MongoDB)

	projection := repository.NewProjectionStore(db)
	bannedWords := repository.NewBannedWordStore(db)

	hub := realtime.NewHub()

	// La presencia (SCRUM-27): el latido y el estado derivado. El tracker se
	// engancha al hub antes de que corra, y arranca recién con el bus listo.
	presenceStore := repository.NewPresenceStore(db)
	statuses := presence.NewService(presenceStore, logger)
	tracker := presence.NewTracker(cfg.InstanceID, hub, presenceStore, logger, presence.WithStatuses(statuses))
	hub.OnConnectionsChanged(tracker.ConnectionsChanged)
	go hub.Run(ctx)

	// La voz es opcional por entorno: sin LiveKit configurado, chat arranca
	// igual y el endpoint del token responde 503.
	// El roster va en el constructor, antes de bus.Start: OnChannelDeleted lo
	// usa y corre desde los consumidores. El publisher no puede ir acá (se arma
	// sobre el cliente del bus); se le da con SetPublisher después de Start.
	voiceRooms := repository.NewVoiceRoomStore(db)
	voiceOpts := []voice.Option{
		voice.WithLogger(logger),
		voice.WithRoster(voiceRooms),
	}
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
	// autorización y la lista de palabras prohibidas, persistida en Mongo
	// para que la compartan todas las instancias.
	// Los reportes de community: la copia de cada mensaje reportado se guarda
	// acá, porque el mensaje es de chat (ADR-0021).
	messageStore := repository.NewMessageStore(db)
	reportSnapshots := repository.NewReportSnapshotStore(db)
	busClient, err := bus.Start(ctx, hub, projection, voiceCutter, messageStore, reportSnapshots, logger, bannedWords)
	if err != nil {
		logger.Error("bus start failed", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := busClient.Close(); err != nil {
			logger.Error("bus close failed", "error", err)
		}
	}()

	publisher := bus.NewPublisher(busClient)
	// Una sola vez, antes de servir requests: solo lo lee SyncRoom, que solo
	// llama el handler del webhook.
	voiceService.SetPublisher(publisher)

	statuses.SetPublisher(publisher)
	trackerCtx, stopTracker := context.WithCancel(ctx)
	defer stopTracker()
	trackerDone := make(chan struct{})
	go func() {
		defer close(trackerDone)
		tracker.Run(trackerCtx)
	}()

	// El camino de envío: autoriza contra la proyección, persiste en Mongo,
	// ackea al emisor y publica chat.message.sent, que vuelve a esta y a las
	// demás instancias por el consumer de arriba.
	readStateStore := repository.NewReadStateStore(db)
	messageSend := transport.NewMessageSendHandler(
		projection,
		messageStore,
		publisher,
		logger,
		transport.WithReadStates(readStateStore),
		transport.WithMentions(projection),
		transport.WithBannedWords(bannedWords),
	)
	notificationStore := repository.NewNotificationSettingStore(db)
	readStates := transport.NewReadStates(projection, messageStore, readStateStore, publisher, logger,
		transport.WithNotificationSettings(notificationStore))
	notificationSettings := transport.NewNotificationSettings(projection, notificationStore, publisher, logger)

	mux := http.NewServeMux()
	mux.HandleFunc("/livez", transport.Livez)
	mux.HandleFunc("/readyz", transport.Readyz(repository.MongoChecker{Client: client}, busClient))
	cloudinaryURLPrefix := ""
	if cfg.CloudinaryCloudName != "" {
		cloudinaryURLPrefix = "https://res.cloudinary.com/" + cfg.CloudinaryCloudName + "/"
	}
	mux.HandleFunc("/ws", transport.WebSocket(hub,
		transport.NewSubscriptionsOnConnect(projection, logger),
		messageSend, logger, cfg.MaxMessageLength, cloudinaryURLPrefix))
	mux.HandleFunc("GET /channels/{channelId}/messages", transport.Messages(projection, messageStore, logger))
	mux.HandleFunc("GET /servers/{serverId}/messages/search", transport.SearchMessages(projection, projection, messageStore, logger))
	mux.HandleFunc("PATCH /channels/{channelId}/messages/{messageId}",
		transport.EditMessage(projection, messageStore, publisher, cfg.MaxMessageLength, logger,
			transport.WithEditMentions(projection),
			transport.WithBannedWords(bannedWords)))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}",
		transport.DeleteMessage(projection, messageStore, publisher, logger))
	mux.HandleFunc("PUT /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.AddReaction(projection, messageStore, publisher, logger))
	mux.HandleFunc("DELETE /channels/{channelId}/messages/{messageId}/reactions/{emoji}",
		transport.RemoveReaction(projection, messageStore, publisher, logger))
	mux.HandleFunc("POST /channels/{channelId}/voice-tokens", transport.VoiceToken(voiceService, logger))
	mux.HandleFunc("PUT /channels/{channelId}/voice-permissions", transport.VoicePermissions(voiceService, logger))
	// Sin voz no hay nadie en ninguna sala: el snapshot responde 200 con data
	// vacío en vez de 503. Se pasa un nil sin tipo, no un *VoiceRoomStore.
	var voiceRoster transport.VoiceRosterReader
	if cfg.VoiceEnabled() {
		voiceRoster = voiceRooms
	}
	mux.HandleFunc("GET /servers/{serverId}/voice-participants", transport.VoiceParticipants(projection, voiceRoster, logger))
	mux.HandleFunc("GET /servers/{serverId}/report-snapshots", transport.ReportSnapshots(projection, reportSnapshots, logger))
	// Sin LiveKit no hay a quién escuchar. La autenticación es la firma de
	// LiveKit, con las mismas claves con las que chat firma los tokens.
	if cfg.VoiceEnabled() {
		mux.HandleFunc("POST /webhooks/livekit", transport.LiveKitWebhook(
			voiceService,
			auth.NewSimpleKeyProvider(cfg.LiveKitAPIKey, cfg.LiveKitAPISecret),
			logger,
		))
	}
	mux.HandleFunc("GET /servers/{serverId}/presence", transport.ServerPresence(projection, presenceStore, logger))
	mux.HandleFunc("PUT /users/me/presence", transport.SetPresence(statuses, logger))
	mux.HandleFunc("GET /users/me/unread", readStates.Unread)
	mux.HandleFunc("PUT /channels/{channelId}/read", readStates.MarkRead)
	mux.HandleFunc("PUT /users/me/read-all", readStates.MarkAllRead)
	mux.HandleFunc("GET /users/me/notification-settings", notificationSettings.List)
	mux.HandleFunc("PUT /users/me/notification-settings/servers/{serverId}", notificationSettings.PutServer)
	mux.HandleFunc("DELETE /users/me/notification-settings/servers/{serverId}", notificationSettings.DeleteServer)
	mux.HandleFunc("PUT /users/me/notification-settings/channels/{channelId}", notificationSettings.PutChannel)
	mux.HandleFunc("DELETE /users/me/notification-settings/channels/{channelId}", notificationSettings.DeleteChannel)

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

		// Con las conexiones ya cerradas, el tracker borra sus latidos antes de
		// que se desconecte Mongo.
		stopTracker()
		select {
		case <-trackerDone:
		case <-shutdownCtx.Done():
		}
	}

	logger.Info("discordia-chat stopped")
}
