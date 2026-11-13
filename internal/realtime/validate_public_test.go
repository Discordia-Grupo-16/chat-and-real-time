package realtime_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

func TestValidateContent_ReportsWhyAnEditIsRejected(t *testing.T) {
	cases := []struct {
		name    string
		content string
		want    bool
	}{
		{"texto normal", "hola", true},
		{"justo el máximo", strings.Repeat("a", 10), true},
		{"vacío", "", false},
		{"solo espacios", "  \n\t", false},
		{"un caracter de más", strings.Repeat("a", 11), false},
		{"cuenta runes y no bytes", strings.Repeat("ñ", 10), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reason, ok := realtime.ValidateContent(tc.content, 10)

			assert.Equal(t, tc.want, ok)
			assert.Equal(t, tc.want, reason == "", "got reason = %q: there is a reason exactly when the content is rejected", reason)
		})
	}
}
