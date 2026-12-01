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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, containsBannedWord(tt.content, tt.word))
		})
	}
}
