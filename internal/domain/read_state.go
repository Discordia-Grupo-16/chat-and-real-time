package domain

import "time"

// ReadState es hasta qué mensaje leyó un usuario un canal (SCRUM-75 y
// SCRUM-76). Es estado de chat y no se proyecta de ningún otro servicio.
//
// LastReadAt es el createdAt del mensaje LastReadMessageID, no la hora en que
// se marcó: junto con el id forma la posición del mensaje en el canal, que es
// lo que ordena los avances.
type ReadState struct {
	UserID            string
	ChannelID         string
	ServerID          string
	LastReadMessageID string
	LastReadAt        time.Time
}

// Advances indica si s deja leído más que other: su mensaje es posterior en el
// canal.
//
// Se ordena por (createdAt, id), la misma tupla con la que el historial
// pagina. Los id son UUID v4 y no crecen con el tiempo, así que sirven solo
// para desempatar mensajes con el mismo createdAt, que a precisión de
// milisegundo pasa. Comparar solo por id haría retroceder una lectura según
// cómo cayeron los UUID.
//
// Dos estados sobre el mismo mensaje no se avanzan entre sí: repetir un PUT no
// cambia nada ni genera un aviso.
func (s ReadState) Advances(other ReadState) bool {
	if !s.LastReadAt.Equal(other.LastReadAt) {
		return s.LastReadAt.After(other.LastReadAt)
	}
	return s.LastReadMessageID > other.LastReadMessageID
}
