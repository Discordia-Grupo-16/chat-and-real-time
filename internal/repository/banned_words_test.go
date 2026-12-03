package repository

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestContainsBannedWord(t *testing.T) {
	tests := []struct {
		name    string
		content string
		word    string
		want    bool
	}{
		{name: "case insensitive", content: "Esto es SPAM.", word: "spam", want: true},
		{name: "punctuation boundary", content: "no-spam!", word: "spam", want: true},
		{name: "does not match inside another word", content: "spammer", word: "spam", want: false},
		{name: "unicode word boundary", content: "mañana spam!", word: "spam", want: true},
		{name: "multiword entry", content: "esto es muy malo", word: "muy malo", want: true},
		{name: "accented content matches unaccented word", content: "la canción", word: "cancion", want: true},
		{name: "unaccented content matches accented word", content: "la cancion", word: "canción", want: true},
		{name: "decomposed accent matches composed word", content: "la cancio\u0301n", word: "canción", want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, containsBannedWord(tt.content, tt.word))
		})
	}
}

func TestNormalizeBannedWord_RemovesAccents(t *testing.T) {
	assert.Equal(t, "cancion", normalizeBannedWord("  Canción  "))
	assert.Equal(t, "cancion", normalizeBannedWord("cancio\u0301n"))
}
