package transport

import (
	"context"
	"fmt"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/domain"
	"github.com/Discordia-Grupo-16/discordia-chat/internal/realtime"
)

// MentionResolver es lo que el envío y la edición necesitan de la proyección
// para resolver las menciones de un mensaje (SCRUM-47).
// *repository.ProjectionStore lo implementa.
type MentionResolver interface {
	// MentionTargets devuelve, de userIDs, los miembros activos con
	// VIEW_CHANNEL, y los miembros activos con VIEW_CHANNEL que tienen alguno
	// de roleIDs. Una sola consulta.
	MentionTargets(ctx context.Context, serverID string, userIDs, roleIDs []string) (visible map[string]bool, roleMembers []string, err error)
}

// resolveMentions parsea las marcas de content y las resuelve con los permisos
// de author. Devuelve lo que se guarda en el mensaje y a quién hay que
// avisar, que nunca incluye al autor.
//
// Devuelve domain.ErrTooManyMentions si el texto menciona a más de 20 usuarios
// o 5 roles distintos. Cualquier otro error es de infraestructura.
//
// Sin resolver (resolver nil) las menciones están apagadas: el mensaje se
// guarda sin ninguna y el texto queda como texto.
//
// Los roles se piden a la proyección solo si el autor puede mencionarlos: sin
// MENTION_EVERYONE quedan como texto (CA4), así que no hay a quién buscar.
func resolveMentions(
	ctx context.Context, resolver MentionResolver, serverID string,
	author domain.MemberAccess, authorID, content string,
) (domain.Mentions, []string, error) {
	if resolver == nil {
		return domain.NoMentions(), []string{}, nil
	}
	marks, err := domain.ParseMentions(content)
	if err != nil {
		return domain.Mentions{}, nil, err
	}

	var roles []string
	if domain.HasPermission(author.Permissions, domain.PermissionMentionEveryone) {
		roles = marks.RoleIDs
	}
	visible, roleMembers, err := resolver.MentionTargets(ctx, serverID, marks.UserIDs, roles)
	if err != nil {
		return domain.Mentions{}, nil, fmt.Errorf("resolve mention targets: %w", err)
	}

	mentions := domain.ResolveMentions(marks, author, visible)
	return mentions, domain.MentionedUserIDs(mentions, roleMembers, authorID), nil
}

// toMentionsPayload pasa las menciones del dominio a la forma del contrato.
// Nunca devuelve listas nil: un mensaje sin menciones viaja con [] y no con
// null.
func toMentionsPayload(m domain.Mentions) realtime.Mentions {
	out := realtime.Mentions{UserIDs: []string{}, RoleIDs: []string{}, Everyone: m.Everyone}
	out.UserIDs = append(out.UserIDs, m.UserIDs...)
	out.RoleIDs = append(out.RoleIDs, m.RoleIDs...)
	return out
}
