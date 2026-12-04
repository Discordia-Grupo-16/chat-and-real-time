package domain_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// TestPermissionBits_MatchTheContract fija los valores del ADR-0011. Si uno
// se corre de lugar, chat deja de entender los bitmask que manda community
// sin que falle nada más: el chequeo pasa a mirar otro permiso.
func TestPermissionBits_MatchTheContract(t *testing.T) {
	assert.Equal(t, int64(1), domain.PermissionViewChannel)
	assert.Equal(t, int64(2), domain.PermissionSendMessages)
	assert.Equal(t, int64(4), domain.PermissionConnect)
	assert.Equal(t, int64(512), domain.PermissionManageMessages, "MANAGE_MESSAGES is 1 << 9 in the community contract")
	assert.Equal(t, int64(2048), domain.PermissionAddReactions, "ADD_REACTIONS is 1 << 11 in the community contract")
	assert.Equal(t, int64(4096), domain.PermissionMentionEveryone, "MENTION_EVERYONE is 1 << 12 in the community contract")
	assert.Equal(t, int64(8192), domain.PermissionAttachFiles, "ATTACH_FILES is 1 << 13 in the community contract")
	assert.Equal(t, int64(16384), domain.PermissionModerateMembers, "MODERATE_MEMBERS is 1 << 14 in the community contract")
}

func TestCanDelete(t *testing.T) {
	const author, moderator, other = "author", "moderator", "other"
	msg := domain.Message{ID: "m1", AuthorID: author}
	view := domain.PermissionViewChannel
	manage := domain.PermissionManageMessages

	cases := []struct {
		name   string
		user   string
		member domain.MemberAccess
		want   bool
	}{
		{"el autor borra lo suyo (CA1)", author, domain.MemberAccess{Active: true, Permissions: view}, true},
		{"el autor silenciado (sin SEND_MESSAGES) igual puede retirar lo que dijo", author, domain.MemberAccess{Active: true, Permissions: view}, true},
		{"un moderador borra lo ajeno (CA2)", moderator, domain.MemberAccess{Active: true, Permissions: view | manage}, true},
		{"un tercero sin el permiso no puede (CA3)", other, domain.MemberAccess{Active: true, Permissions: view | domain.PermissionSendMessages}, false},
		{"el moderador sin VIEW_CHANNEL no puede", moderator, domain.MemberAccess{Active: true, Permissions: manage}, false},
		{"el autor sin VIEW_CHANNEL no puede", author, domain.MemberAccess{Active: true, Permissions: 0}, false},
		{"el autor que ya no es miembro no puede", author, domain.MemberAccess{Active: false, Permissions: view}, false},
		{"un ex moderador no puede", moderator, domain.MemberAccess{Active: false, Permissions: view | manage}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, domain.CanDelete(msg, tc.user, tc.member))
		})
	}
}

func TestHasPermission(t *testing.T) {
	const all = int64(1<<16 - 1)

	cases := []struct {
		name        string
		permissions int64
		required    int64
		want        bool
	}{
		{name: "tiene el permiso pedido", permissions: domain.PermissionSendMessages, required: domain.PermissionSendMessages, want: true},
		{name: "tiene otro permiso", permissions: domain.PermissionViewChannel, required: domain.PermissionSendMessages, want: false},
		{name: "sin permisos no habilita nada", permissions: 0, required: domain.PermissionViewChannel, want: false},
		{name: "exige todos los bits que se le piden", permissions: domain.PermissionViewChannel, required: domain.PermissionViewChannel | domain.PermissionSendMessages, want: false},
		{name: "con los dos bits alcanza", permissions: domain.PermissionViewChannel | domain.PermissionSendMessages, required: domain.PermissionViewChannel | domain.PermissionSendMessages, want: true},
		// ADMINISTRATOR llega expandido por community, así que un
		// administrador tiene todos los bits puestos y esto no deduce nada.
		{name: "un administrador llega con todo puesto", permissions: all, required: domain.PermissionSendMessages, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, domain.HasPermission(tc.permissions, tc.required))
		})
	}
}

func TestMemberAccess_IsMuted(t *testing.T) {
	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	future, past := now.Add(time.Hour), now.Add(-time.Hour)
	exact := now

	tests := []struct {
		name       string
		mutedUntil *time.Time
		want       bool
	}{
		{"sin silencio", nil, false},
		{"silencio en el futuro", &future, true},
		{"silencio vencido", &past, false},
		{"en el instante exacto del vencimiento ya no está silenciado", &exact, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			member := domain.MemberAccess{Active: true, MutedUntil: tt.mutedUntil}

			assert.Equal(t, tt.want, member.IsMuted(now))
		})
	}
}
