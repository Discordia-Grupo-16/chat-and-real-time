package domain

import (
	"errors"
	"unicode/utf8"
)

// MaxReactionEmojis es cuántos emojis distintos puede tener un mensaje
// (SCRUM-49). Sin un tope, un documento de mensaje podría crecer sin límite con
// emojis que nadie más usa. Sumarse a un emoji que ya está no cuenta.
const MaxReactionEmojis = 20

// MaxEmojiBytes acota el largo de un emoji en UTF-8. Las secuencias más largas
// que se usan de verdad (familias con tono de piel, banderas de subdivisión)
// entran con margen; un texto pegado en lugar de un emoji no.
const MaxEmojiBytes = 32

// ErrTooManyReactions es un emoji nuevo para un mensaje que ya tiene
// MaxReactionEmojis distintos.
var ErrTooManyReactions = errors.New("message already has the maximum number of reaction emojis")

// Reaction es un emoji y quiénes reaccionaron con él, en el orden en que lo
// hicieron. Un Reaction sin usuarios no existe: quitar la última reacción de un
// emoji lo saca de la lista.
type Reaction struct {
	Emoji   string
	UserIDs []string
}

// CanAddReaction dice si member puede reaccionar en un canal del servidor
// (CA3 de SCRUM-49): miembro activo con VIEW_CHANNEL y ADD_REACTIONS.
func CanAddReaction(member MemberAccess) bool {
	return member.Active &&
		HasPermission(member.Permissions, PermissionViewChannel|PermissionAddReactions)
}

// CanRemoveReaction dice si member puede quitar su propia reacción. No pide
// ADD_REACTIONS, por la misma razón que borrar un mensaje propio no pide
// SEND_MESSAGES: retirar lo que uno puso tiene que poder hacerse siempre.
func CanRemoveReaction(member MemberAccess) bool {
	return member.Active && HasPermission(member.Permissions, PermissionViewChannel)
}

const (
	zeroWidthJoiner  = '‍'
	variationEmoji   = '️'
	combiningKeycap  = '⃣'
	tagCancel        = '\U000E007F'
	firstTag         = '\U000E0020'
	lastTag          = '\U000E007E'
	firstSkinTone    = '\U0001F3FB'
	lastSkinTone     = '\U0001F3FF'
	firstRegionalInd = '\U0001F1E6'
	lastRegionalInd  = '\U0001F1FF'
)

// ValidEmoji dice si s es un único emoji Unicode, como lo pide el contrato de
// SCRUM-49: un solo emoji con sus variantes (selector de presentación, tono de
// piel, secuencias unidas con ZWJ, banderas de país y de subdivisión, y
// keycaps), de hasta MaxEmojiBytes. Un texto, varios emojis seguidos o el
// nombre de un emoji personalizado no lo son.
//
// Go no trae las propiedades de emoji de Unicode, así que el carácter base se
// reconoce por los bloques donde viven los pictogramas (isPictographic). Es una
// aproximación por exceso: acepta algunos símbolos de esos bloques que no son
// emoji, pero no rechaza ninguno que sí lo sea. Para lo que protege —que no
// entre texto arbitrario en la lista de reacciones— alcanza, y evita sumar una
// dependencia solo para esto.
func ValidEmoji(s string) bool {
	if s == "" || len(s) > MaxEmojiBytes || !utf8.ValidString(s) {
		return false
	}
	rs := []rune(s)

	if len(rs) == 2 && isRegionalIndicator(rs[0]) && isRegionalIndicator(rs[1]) {
		return true
	}
	if isKeycapBase(rs[0]) {
		rest := rs[1:]
		if len(rest) > 0 && rest[0] == variationEmoji {
			rest = rest[1:]
		}
		return len(rest) == 1 && rest[0] == combiningKeycap
	}

	// Una secuencia ZWJ es una serie de emojis unidos por U+200D, y un emoji
	// suelto es la serie de uno solo.
	i := 0
	for {
		next, ok := emojiElement(rs, i)
		if !ok {
			return false
		}
		if next == len(rs) {
			return true
		}
		if rs[next] != zeroWidthJoiner || next+1 == len(rs) {
			return false
		}
		i = next + 1
	}
}

// emojiElement reconoce un emoji de una secuencia a partir de rs[i]: el
// pictograma, y después opcionalmente el selector de presentación, un tono de
// piel (que puede llevar su propio selector) y una secuencia de tags terminada
// en TAG CANCEL, que es como se escriben las banderas de Escocia o Gales.
// Devuelve dónde termina.
func emojiElement(rs []rune, i int) (int, bool) {
	if i >= len(rs) || !isPictographic(rs[i]) {
		return i, false
	}
	i++
	if i < len(rs) && rs[i] == variationEmoji {
		i++
	}
	if i < len(rs) && rs[i] >= firstSkinTone && rs[i] <= lastSkinTone {
		i++
		if i < len(rs) && rs[i] == variationEmoji {
			i++
		}
	}
	if i < len(rs) && rs[i] >= firstTag && rs[i] <= lastTag {
		for i < len(rs) && rs[i] >= firstTag && rs[i] <= lastTag {
			i++
		}
		if i == len(rs) || rs[i] != tagCancel {
			return i, false
		}
		i++
	}
	return i, true
}

func isRegionalIndicator(r rune) bool {
	return r >= firstRegionalInd && r <= lastRegionalInd
}

func isKeycapBase(r rune) bool {
	return r == '#' || r == '*' || (r >= '0' && r <= '9')
}

// pictographicRanges son los bloques donde Unicode ubica los caracteres con la
// propiedad Extended_Pictographic: los planos de emoji enteros y, en el plano
// básico, los símbolos sueltos que tienen presentación de emoji.
var pictographicRanges = [][2]rune{
	{0x00A9, 0x00A9}, {0x00AE, 0x00AE}, {0x203C, 0x203C}, {0x2049, 0x2049},
	{0x2122, 0x2122}, {0x2139, 0x2139}, {0x2194, 0x2199}, {0x21A9, 0x21AA},
	{0x231A, 0x231B}, {0x2328, 0x2328}, {0x2388, 0x2388}, {0x23CF, 0x23CF},
	{0x23E9, 0x23F3}, {0x23F8, 0x23FA}, {0x24C2, 0x24C2}, {0x25AA, 0x25AB},
	{0x25B6, 0x25B6}, {0x25C0, 0x25C0}, {0x25FB, 0x25FE}, {0x2600, 0x27BF},
	{0x2934, 0x2935}, {0x2B05, 0x2B07}, {0x2B1B, 0x2B1C}, {0x2B50, 0x2B50},
	{0x2B55, 0x2B55}, {0x3030, 0x3030}, {0x303D, 0x303D}, {0x3297, 0x3297},
	{0x3299, 0x3299}, {0x1F000, 0x1FAFF}, {0x1FC00, 0x1FFFD},
}

func isPictographic(r rune) bool {
	if isRegionalIndicator(r) {
		// Un indicador regional solo es emoji de a pares (una bandera).
		return false
	}
	for _, rg := range pictographicRanges {
		if r >= rg[0] && r <= rg[1] {
			return true
		}
	}
	return false
}
