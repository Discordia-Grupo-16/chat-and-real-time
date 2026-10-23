package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

// TestPermissionBits_MatchTheContract fija los valores del ADR-0011. Si uno
// se corre de lugar, chat deja de entender los bitmask que manda community
// sin que falle nada más: el chequeo pasa a mirar otro permiso.
func TestPermissionBits_MatchTheContract(t *testing.T) {
	assert.Equal(t, int64(1), domain.PermissionViewChannel)
	assert.Equal(t, int64(2), domain.PermissionSendMessages)
}

func TestHasPermission(t *testing.T) {
	const all = int64(511)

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
