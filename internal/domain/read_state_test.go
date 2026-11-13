package domain_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

func TestReadState_Advances(t *testing.T) {
	base := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	at := func(id string, offset time.Duration) domain.ReadState {
		return domain.ReadState{LastReadMessageID: id, LastReadAt: base.Add(offset)}
	}

	tests := []struct {
		name string
		s    domain.ReadState
		over domain.ReadState
		want bool
	}{
		{"a later message advances", at("a", time.Second), at("z", 0), true},
		{"an earlier message does not, whatever its id", at("z", -time.Second), at("a", 0), false},
		{"the same message does not advance itself", at("m", 0), at("m", 0), false},
		{"same instant breaks the tie by id: higher advances", at("b", 0), at("a", 0), true},
		{"same instant breaks the tie by id: lower does not", at("a", 0), at("b", 0), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.s.Advances(tt.over)

			assert.Equal(t, tt.want, got,
				"a read state must only move forward: going back would show as unread what the user already saw")
		})
	}
}

func TestReadState_Advances_ComparesInstantsNotLocations(t *testing.T) {
	utc := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	// El mismo instante en otra zona: no puede contar como "posterior".
	sameInstant := utc.In(time.FixedZone("ART", -3*60*60))
	a := domain.ReadState{LastReadMessageID: "a", LastReadAt: utc}
	b := domain.ReadState{LastReadMessageID: "a", LastReadAt: sameInstant}

	assert.False(t, a.Advances(b), "got = advance, want no advance for the same instant in another zone")
	assert.False(t, b.Advances(a), "got = advance, want no advance for the same instant in another zone")
}
