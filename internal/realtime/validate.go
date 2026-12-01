package realtime

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

// validateContent aplica CA2 (no vacío) y CA4 (no excede maxLength) sobre
// el content de un MessageSendFrame. maxLength se mide en runes, no en
// bytes: un emoji o una tilde ocupan varios bytes en UTF-8 pero le cuentan
// al usuario como un solo caracter, y es eso lo que ve en el contador del
// front.
//
// Devuelve ok=false y el código/detalle de ErrorFrame correspondiente
// cuando el contenido no pasa; ok=true cuando pasa las dos validaciones.
func validateContent(content string, maxLength int) (code string, details *ErrorDetails, ok bool) {
	if strings.TrimSpace(content) == "" {
		return ErrorCodeEmptyMessage, nil, false
	}
	if length := utf8.RuneCountInString(content); length > maxLength {
		return ErrorCodeMessageTooLong, &ErrorDetails{MaxLength: maxLength}, false
	}
	return "", nil, true
}

// ValidateContent aplica al contenido de una edición las mismas reglas que al
// de un envío, para que las dos no se separen. Si no pasa, devuelve el motivo
// en texto para el cliente.
func ValidateContent(content string, maxLength int) (reason string, ok bool) {
	code, details, ok := validateContent(content, maxLength)
	if ok {
		return "", true
	}
	return errorMessage(code, details), false
}

// parsePresenceActivity lee un PresenceActivityFrame. ok=false si no es JSON
// válido o `idle` falta o no es booleano: el frame se ignora.
func parsePresenceActivity(payload []byte) (idle, ok bool) {
	var frame PresenceActivityFrame
	if err := json.Unmarshal(payload, &frame); err != nil || frame.Idle == nil {
		return false, false
	}
	return *frame.Idle, true
}

// errorMessage arma el mensaje humano de ErrorFrame.error.message para un
// código de error.
func errorMessage(code string, details *ErrorDetails) string {
	switch code {
	case ErrorCodeEmptyMessage:
		return "el mensaje no puede estar vacío"
	case ErrorCodeMessageTooLong:
		return fmt.Sprintf("el mensaje supera el límite de %d caracteres", details.MaxLength)
	case ErrorCodeChannelNotFound:
		return "el canal no existe"
	case ErrorCodeForbidden:
		return "no sos miembro del servidor de este canal"
	case ErrorCodeMuted:
		return "estás silenciado en este servidor"
	case ErrorCodeTooManyMentions:
		return "un mensaje puede mencionar como máximo a 20 usuarios y 5 roles distintos"
	case ErrorCodeInternal:
		return "no se pudo procesar el mensaje, reintentá"
	default:
		return code
	}
}
