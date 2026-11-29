package domain_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestCanAddReaction(t *testing.T) {
	view, react, send := domain.PermissionViewChannel, domain.PermissionAddReactions, domain.PermissionSendMessages
	cases := []struct {
		name   string
		member domain.MemberAccess
		want   bool
	}{
		{"miembro con VIEW_CHANNEL y ADD_REACTIONS (CA1)", domain.MemberAccess{Active: true, Permissions: view | react}, true},
		{"sin ADD_REACTIONS no puede (CA3)", domain.MemberAccess{Active: true, Permissions: view | send}, false},
		{"sin VIEW_CHANNEL no puede aunque tenga ADD_REACTIONS", domain.MemberAccess{Active: true, Permissions: react}, false},
		{"un ex miembro no puede", domain.MemberAccess{Active: false, Permissions: view | react}, false},
		// community manda al owner y a ADMINISTRATOR con todos los bits puestos.
		{"owner o administrador, con todos los bits", domain.MemberAccess{Active: true, Permissions: 1<<16 - 1}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, domain.CanAddReaction(tc.member))
		})
	}
}

func TestCanRemoveReaction_DoesNotNeedAddReactions(t *testing.T) {
	assert.True(t, domain.CanRemoveReaction(domain.MemberAccess{Active: true, Permissions: domain.PermissionViewChannel}),
		"taking back one's own reaction must work after losing ADD_REACTIONS, like deleting one's own message")
	assert.False(t, domain.CanRemoveReaction(domain.MemberAccess{Active: true, Permissions: domain.PermissionAddReactions}),
		"without VIEW_CHANNEL the channel does not exist for the user")
	assert.False(t, domain.CanRemoveReaction(domain.MemberAccess{Active: false, Permissions: domain.PermissionViewChannel}))
}

func TestValidEmoji_AcceptsEmojiWithTheirVariants(t *testing.T) {
	cases := map[string]string{
		"simple":                     "👍",
		"plano básico con selector":  "❤️",
		"plano básico sin selector":  "❤",
		"tono de piel":               "👍🏽",
		"secuencia ZWJ":              "🧑‍💻",
		"ZWJ con tono de piel":       "🧑🏽‍💻",
		"ZWJ con selectores":         "🏳️‍🌈",
		"familia de cuatro":          "👨‍👩‍👧‍👦",
		"bandera de país":            "🇦🇷",
		"bandera de subdivisión":     "🏴󠁧󠁢󠁳󠁣󠁴󠁿",
		"keycap":                     "1️⃣",
		"keycap sin selector":        "#⃣",
		"símbolo con presentación":   "©️",
		"emoji de los planos nuevos": "🫠",
	}
	for name, emoji := range cases {
		t.Run(name, func(t *testing.T) {
			assert.True(t, domain.ValidEmoji(emoji), "got ValidEmoji(%q) = false, want true", emoji)
		})
	}
}

func TestValidEmoji_RejectsWhatIsNotASingleEmoji(t *testing.T) {
	cases := map[string]string{
		"vacío":                         "",
		"texto":                         "ok",
		"una letra":                     "a",
		"un dígito sin keycap":          "1",
		"dos emojis seguidos":           "👍👍",
		"emoji y texto":                 "👍 ok",
		"emoji personalizado":           ":party_parrot:",
		"un indicador regional suelto":  "🇦",
		"tres indicadores regionales":   "🇦🇷🇦",
		"ZWJ al final":                  "🧑\u200d",
		"ZWJ al principio":              "\u200d🧑",
		"tags sin TAG CANCEL":           "🏴󠁧󠁢󠁳󠁣󠁴",
		"UTF-8 inválido":                string([]byte{0xF0, 0x9F, 0x91}),
		"barra que cortaría el path":    "👍/",
		"más de 32 bytes":               strings.Repeat("👍\u200d", 8) + "👍",
		"selector solo":                 "\uFE0F",
		"caracter de control con emoji": "👍\n",
	}
	for name, emoji := range cases {
		t.Run(name, func(t *testing.T) {
			assert.False(t, domain.ValidEmoji(emoji), "got ValidEmoji(%q) = true, want false", emoji)
		})
	}
}
