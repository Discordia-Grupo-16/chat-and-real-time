package realtime

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

var allowedContentTypes = map[string]bool{
	"image/jpeg":      true,
	"image/png":       true,
	"image/gif":       true,
	"image/webp":      true,
	"application/pdf": true,
	"text/plain":      true,
}

// validateAttachments chequea que cada adjunto tenga un contentType
// permitido (CA2 de SCRUM-48). Devuelve el código de error y ok=false en
// cuanto encuentra uno inválido.
func validateAttachments(attachments []AttachmentFrame) (code string, ok bool) {
	for _, a := range attachments {
		if !allowedContentTypes[a.ContentType] {
			return ErrorCodeUnsupportedAttachmentFormat, false
		}
	}
	return "", true
}

// validateContent aplica CA2 (no vacío) y CA4 (no excede maxLength) sobre
// el content de un MessageSendFrame. maxLength se mide en runes, no en
// bytes: un emoji o una tilde ocupan varios bytes en UTF-8 pero le cuentan
// al usuario como un solo caracter, y es eso lo que ve en el contador del
// front.
//
// hasAttachments exime la regla CA2: un mensaje con solo adjuntos es válido
// aunque content esté vacío (SCRUM-48).
//
// Devuelve ok=false y el código/detalle de ErrorFrame correspondiente
// cuando el contenido no pasa; ok=true cuando pasa las dos validaciones.
func validateContent(content string, maxLength int, hasAttachments bool) (code string, details *ErrorDetails, ok bool) {
	if strings.TrimSpace(content) == "" && !hasAttachments {
		return ErrorCodeEmptyMessage, nil, false
	}
	if length := utf8.RuneCountInString(content); length > maxLength {
		return ErrorCodeMessageTooLong, &ErrorDetails{MaxLength: maxLength}, false
	}
	return "", nil, true
}

// ValidateContent aplica al contenido de una edición las mismas reglas que al
// de un envío, para que las dos no se separen. Si no pasa, devuelve el motivo
// en texto para el cliente. Las ediciones no tienen adjuntos, así que el
// contenido vacío siempre es un error.
func ValidateContent(content string, maxLength int) (reason string, ok bool) {
	code, details, ok := validateContent(content, maxLength, false)
	if ok {
		return "", true
	}
	return errorMessage(code, details), false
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
	case ErrorCodeUnsupportedAttachmentFormat:
		return "el formato del archivo no está permitido; usá imágenes, PDF o texto plano"
	case ErrorCodeAttachmentTooLarge:
		return "el archivo supera el tamaño máximo permitido"
	default:
		return code
	}
}
