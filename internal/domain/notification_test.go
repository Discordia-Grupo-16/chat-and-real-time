package domain_test

import (
	"errors"
	"testing"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func setting(level *domain.NotificationLevel, muted bool) *domain.NotificationSetting {
	return &domain.NotificationSetting{Level: level, Muted: muted}
}

func lvl(l domain.NotificationLevel) *domain.NotificationLevel { return &l }

func TestResolveNotificationLevel(t *testing.T) {
	tests := []struct {
		name    string
		server  *domain.NotificationSetting
		channel *domain.NotificationSetting
		want    domain.NotificationLevel
	}{
		{"sin ajustes rige el valor por defecto", nil, nil, domain.NotificationMentions},
		{"solo el servidor en all", setting(lvl(domain.NotificationAll), false), nil, domain.NotificationAll},
		{"solo el canal en none", nil, setting(lvl(domain.NotificationNone), false), domain.NotificationNone},
		{"el canal gana sobre el servidor (CA2 de 78)",
			setting(lvl(domain.NotificationNone), false), setting(lvl(domain.NotificationAll), false), domain.NotificationAll},
		{"el canal hereda el nivel del servidor",
			setting(lvl(domain.NotificationAll), false), setting(nil, false), domain.NotificationAll},
		{"ambos heredan: valor por defecto", setting(nil, false), setting(nil, false), domain.NotificationMentions},
		{"canal silenciado aunque tenga nivel (CA1 de 77)",
			nil, setting(lvl(domain.NotificationAll), true), domain.NotificationNone},
		{"servidor silenciado apaga un canal con nivel propio (CA2 de 77)",
			setting(nil, true), setting(lvl(domain.NotificationAll), false), domain.NotificationNone},
		{"servidor silenciado sin ajuste de canal", setting(lvl(domain.NotificationAll), true), nil, domain.NotificationNone},
		{"reactivar devuelve el nivel elegido (CA3 de 77)",
			setting(lvl(domain.NotificationAll), false), nil, domain.NotificationAll},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := domain.ResolveNotificationLevel(tt.server, tt.channel); got != tt.want {
				t.Errorf("ResolveNotificationLevel = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseNotificationLevel(t *testing.T) {
	for _, ok := range []domain.NotificationLevel{domain.NotificationAll, domain.NotificationMentions, domain.NotificationNone} {
		got, err := domain.ParseNotificationLevel(string(ok))
		if err != nil || got != ok {
			t.Errorf("ParseNotificationLevel(%q) = %q, %v; want %q, nil", ok, got, err, ok)
		}
	}
	for _, bad := range []string{"", "ALL", "everything", " none"} {
		if _, err := domain.ParseNotificationLevel(bad); !errors.Is(err, domain.ErrInvalidNotificationLevel) {
			t.Errorf("ParseNotificationLevel(%q) error = %v, want ErrInvalidNotificationLevel", bad, err)
		}
	}
}
