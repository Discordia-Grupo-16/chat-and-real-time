package domain

import (
	"errors"
	"regexp"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Topes de menciones distintas en un mismo mensaje (SCRUM-47). Más que eso
// rechaza el envío: un mensaje que avisa a decenas de personas una por una es
// spam, y para eso está @everyone.
const (
	MaxMentionedUsers = 20
	MaxMentionedRoles = 5
)

// ErrTooManyMentions es un mensaje que menciona a más de MaxMentionedUsers
// usuarios o MaxMentionedRoles roles distintos.
var ErrTooManyMentions = errors.New("too many mentions in message")

// Mentions son las menciones ya resueltas de un mensaje (SCRUM-47): lo que
// quedó guardado, no lo que el autor escribió. Una marca que no cumple su regla
// queda como texto en el content y no aparece acá (CA4).
//
// Las listas son siempre no nil, para que el JSON salga `[]` y no `null`.
type Mentions struct {
	UserIDs  []string
	RoleIDs  []string
	Everyone bool
}

// NoMentions es el valor de un mensaje sin menciones, o anterior a SCRUM-47.
func NoMentions() Mentions {
	return Mentions{UserIDs: []string{}, RoleIDs: []string{}}
}

// MentionMarks son las marcas tal como aparecen en el content, sin resolver:
// todavía no se sabe si el usuario es miembro ni si el autor puede mencionar.
// Los ids van en minúscula, sin repetidos y en el orden en que aparecen.
type MentionMarks struct {
	UserIDs  []string
	RoleIDs  []string
	Everyone bool
}

var (
	userMark = regexp.MustCompile(`<@([0-9a-fA-F-]{36})>`)
	roleMark = regexp.MustCompile(`<@&([0-9a-fA-F-]{36})>`)
	// Go no tiene lookahead, así que lo que sigue a @everyone se mira aparte
	// en ParseMentions.
	everyoneMark = regexp.MustCompile(`@everyone`)
)

// ParseMentions busca las marcas <@userId>, <@&roleId> y @everyone en content.
//
// Una marca con un id que no es un UUID se ignora: queda como texto. Los ids se
// pasan a su forma canónica (minúsculas), igual que los de la proyección, para
// que <@ABC...> encuentre al miembro guardado como abc....
//
// @everyone solo cuenta si no lo sigue una letra, un número o un guion bajo:
// "@everyoneelse" es texto.
//
// El tope se cuenta sobre las marcas distintas del texto, antes de resolverlas:
// el mismo mensaje da siempre el mismo resultado, sin depender de quién es
// miembro hoy.
func ParseMentions(content string) (MentionMarks, error) {
	marks := MentionMarks{
		UserIDs: distinctIDs(userMark.FindAllStringSubmatch(content, -1)),
		RoleIDs: distinctIDs(roleMark.FindAllStringSubmatch(content, -1)),
	}
	for _, loc := range everyoneMark.FindAllStringIndex(content, -1) {
		if !continuesWord(content[loc[1]:]) {
			marks.Everyone = true
			break
		}
	}
	if len(marks.UserIDs) > MaxMentionedUsers || len(marks.RoleIDs) > MaxMentionedRoles {
		return MentionMarks{}, ErrTooManyMentions
	}
	return marks, nil
}

// distinctIDs devuelve los UUID de los matches en forma canónica, sin
// repetidos y en orden de aparición. Descarta lo que no parsea como UUID.
func distinctIDs(matches [][]string) []string {
	ids := []string{}
	seen := make(map[string]bool, len(matches))
	for _, m := range matches {
		id, err := uuid.Parse(m[1])
		if err != nil {
			continue
		}
		canonical := id.String()
		if seen[canonical] {
			continue
		}
		seen[canonical] = true
		ids = append(ids, canonical)
	}
	return ids
}

// continuesWord dice si rest empieza con un carácter de palabra, que pegado a
// @everyone lo convertiría en otra cosa.
func continuesWord(rest string) bool {
	r, size := utf8.DecodeRuneInString(rest)
	if size == 0 {
		return false
	}
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// ResolveMentions aplica las reglas del contrato a las marcas del texto y
// devuelve lo que se guarda en el mensaje.
//
//   - Usuarios: los que están en visibleUsers, que son los miembros activos con
//     VIEW_CHANNEL. Mencionar a alguien que no ve el canal no es un error: queda
//     como texto.
//   - Roles y @everyone: solo si el autor tiene MENTION_EVERYONE. Sin él quedan
//     como texto y el mensaje se envía igual (CA4).
func ResolveMentions(marks MentionMarks, author MemberAccess, visibleUsers map[string]bool) Mentions {
	out := NoMentions()
	for _, id := range marks.UserIDs {
		if visibleUsers[id] {
			out.UserIDs = append(out.UserIDs, id)
		}
	}
	if HasPermission(author.Permissions, PermissionMentionEveryone) {
		out.RoleIDs = append(out.RoleIDs, marks.RoleIDs...)
		out.Everyone = marks.Everyone
	}
	return out
}

// MentionedUserIDs son los usuarios a los que hay que avisar de un mensaje
// nuevo: los de m.UserIDs más roleMembers (los miembros con VIEW_CHANNEL que
// tienen alguno de m.RoleIDs), sin repetidos y en ese orden.
//
// El autor nunca se avisa a sí mismo, aunque se mencione o tenga el rol.
//
// Con m.Everyone la lista va vacía: el aviso sale por Broadcast del servidor y
// no se lista a cada miembro, para que el evento no crezca con el servidor.
func MentionedUserIDs(m Mentions, roleMembers []string, authorID string) []string {
	out := []string{}
	if m.Everyone {
		return out
	}
	seen := map[string]bool{authorID: true}
	for _, ids := range [][]string{m.UserIDs, roleMembers} {
		for _, id := range ids {
			if seen[id] {
				continue
			}
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// MentionContext es lo que hace falta saber de un miembro, en un servidor, para
// contar cuántos mensajes lo mencionan (SCRUM-47): los roles que tiene hoy y
// desde cuándo es miembro. JoinedAt es nil en las membresías proyectadas antes
// de SCRUM-47, que no lo guardaron.
type MentionContext struct {
	RoleIDs  []string
	JoinedAt *time.Time
}
