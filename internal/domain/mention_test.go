package domain_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
)

const (
	userA = "0a0a0a0a-0000-4000-8000-000000000001"
	userB = "0b0b0b0b-0000-4000-8000-000000000002"
	roleX = "0c0c0c0c-0000-4000-8000-0000000000a1"
	roleY = "0d0d0d0d-0000-4000-8000-0000000000a2"
)

func TestParseMentions(t *testing.T) {
	cases := []struct {
		name         string
		content      string
		wantUsers    []string
		wantRoles    []string
		wantEveryone bool
	}{
		{"texto sin marcas", "hola a todos", []string{}, []string{}, false},
		{"un usuario", "hola <@" + userA + ">!", []string{userA}, []string{}, false},
		{"dos usuarios en orden de aparición", "<@" + userB + "> y <@" + userA + ">", []string{userB, userA}, []string{}, false},
		{"el mismo usuario dos veces cuenta una", "<@" + userA + "> <@" + userA + ">", []string{userA}, []string{}, false},
		{"UUID en mayúsculas se normaliza", "<@" + strings.ToUpper(userA) + ">", []string{userA}, []string{}, false},
		{"una marca de usuario con un id que no es UUID se ignora", "<@no-es-un-uuid>", []string{}, []string{}, false},
		{"id de 36 caracteres que no es UUID se ignora", "<@" + strings.Repeat("a", 36) + ">", []string{}, []string{}, false},
		{"un rol", "<@&" + roleX + ">", []string{}, []string{roleX}, false},
		{"@everyone al principio", "@everyone atención", []string{}, []string{}, true},
		{"@everyone al final", "atención @everyone", []string{}, []string{}, true},
		{"@everyone seguido de coma", "hola @everyone, ojo", []string{}, []string{}, true},
		{"@everyone pegado a una letra es texto", "@everyoneelse", []string{}, []string{}, false},
		{"@everyone pegado a un número es texto", "@everyone2", []string{}, []string{}, false},
		{"@everyone pegado a un guion bajo es texto", "@everyone_", []string{}, []string{}, false},
		{"@everyone texto y después uno válido", "@everyonex y @everyone", []string{}, []string{}, true},
		{"todo junto", "<@" + userA + "> <@&" + roleX + "> @everyone", []string{userA}, []string{roleX}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := domain.ParseMentions(tc.content)
			require.NoError(t, err)
			assert.Equal(t, tc.wantUsers, got.UserIDs)
			assert.Equal(t, tc.wantRoles, got.RoleIDs)
			assert.Equal(t, tc.wantEveryone, got.Everyone)
		})
	}
}

func marksOf(users, roles int) string {
	var b strings.Builder
	for i := 0; i < users; i++ {
		fmt.Fprintf(&b, "<@%s> ", uuid.NewString())
	}
	for i := 0; i < roles; i++ {
		fmt.Fprintf(&b, "<@&%s> ", uuid.NewString())
	}
	return b.String()
}

func TestParseMentions_Limits(t *testing.T) {
	cases := []struct {
		name         string
		users, roles int
		wantErr      bool
	}{
		{"20 usuarios pasa", 20, 0, false},
		{"21 usuarios falla", 21, 0, true},
		{"5 roles pasa", 0, 5, false},
		{"6 roles falla", 0, 6, true},
		{"los topes de usuarios y de roles son independientes", 20, 5, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := domain.ParseMentions(marksOf(tc.users, tc.roles))
			if tc.wantErr {
				assert.ErrorIs(t, err, domain.ErrTooManyMentions)
				return
			}
			assert.NoError(t, err)
		})
	}
}

func TestParseMentions_RepeatedMarksDoNotCountTowardsTheLimit(t *testing.T) {
	content := strings.Repeat("<@"+userA+"> ", 50)
	marks, err := domain.ParseMentions(content)
	require.NoError(t, err, "the cap is on distinct users, not on marks")
	assert.Equal(t, []string{userA}, marks.UserIDs)
}

func TestResolveMentions(t *testing.T) {
	visible := map[string]bool{userA: true}
	withPower := domain.MemberAccess{Active: true, Permissions: domain.PermissionViewChannel | domain.PermissionMentionEveryone}
	withoutPower := domain.MemberAccess{Active: true, Permissions: domain.PermissionViewChannel | domain.PermissionSendMessages}
	marks := domain.MentionMarks{UserIDs: []string{userA, userB}, RoleIDs: []string{roleX}, Everyone: true}

	t.Run("con MENTION_EVERYONE se resuelve todo lo que se puede (CA2 y CA3)", func(t *testing.T) {
		got := domain.ResolveMentions(marks, withPower, visible)
		assert.Equal(t, []string{userA}, got.UserIDs, "userB is not a member with VIEW_CHANNEL, so it stays as text")
		assert.Equal(t, []string{roleX}, got.RoleIDs)
		assert.True(t, got.Everyone)
	})

	t.Run("sin MENTION_EVERYONE los roles y @everyone quedan como texto, los usuarios no (CA4)", func(t *testing.T) {
		got := domain.ResolveMentions(marks, withoutPower, visible)
		assert.Equal(t, []string{userA}, got.UserIDs)
		assert.Empty(t, got.RoleIDs)
		assert.False(t, got.Everyone)
	})

	t.Run("sin marcas, las listas son vacías y no nil", func(t *testing.T) {
		got := domain.ResolveMentions(domain.MentionMarks{}, withPower, visible)
		assert.NotNil(t, got.UserIDs, "a nil slice would serialise as null")
		assert.NotNil(t, got.RoleIDs)
		assert.Empty(t, got.UserIDs)
	})
}

func TestMentionedUserIDs(t *testing.T) {
	const author = "0e0e0e0e-0000-4000-8000-0000000000ff"

	t.Run("une usuarios y miembros de roles, sin repetidos y en orden", func(t *testing.T) {
		m := domain.Mentions{UserIDs: []string{userA, userB}}
		got := domain.MentionedUserIDs(m, []string{userB, "otro"}, author)
		assert.Equal(t, []string{userA, userB, "otro"}, got)
	})

	t.Run("el autor nunca se avisa a sí mismo, aunque se mencione", func(t *testing.T) {
		m := domain.Mentions{UserIDs: []string{author, userA}}
		assert.Equal(t, []string{userA}, domain.MentionedUserIDs(m, nil, author))
	})

	t.Run("el autor tampoco se avisa si tiene el rol mencionado", func(t *testing.T) {
		m := domain.Mentions{RoleIDs: []string{roleX}}
		assert.Equal(t, []string{userA}, domain.MentionedUserIDs(m, []string{author, userA}, author))
	})

	t.Run("con @everyone la lista va vacía: el aviso sale por Broadcast", func(t *testing.T) {
		m := domain.Mentions{UserIDs: []string{userA}, Everyone: true}
		got := domain.MentionedUserIDs(m, []string{userB}, author)
		assert.NotNil(t, got)
		assert.Empty(t, got)
	})

	t.Run("sin menciones, vacía y no nil", func(t *testing.T) {
		got := domain.MentionedUserIDs(domain.NoMentions(), nil, author)
		assert.NotNil(t, got)
		assert.Empty(t, got)
	})
}

func TestNoMentions(t *testing.T) {
	m := domain.NoMentions()
	assert.NotNil(t, m.UserIDs)
	assert.NotNil(t, m.RoleIDs)
	assert.False(t, m.Everyone)
}
