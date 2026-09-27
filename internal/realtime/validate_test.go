package realtime

import "testing"

func TestValidateContent(t *testing.T) {
	tests := []struct {
		name        string
		content     string
		maxLength   int
		wantCode    string
		wantDetails *ErrorDetails
		wantOK      bool
	}{
		{name: "empty string", content: "", maxLength: 2000, wantCode: ErrorCodeEmptyMessage},
		{name: "only whitespace", content: "   \t\n", maxLength: 2000, wantCode: ErrorCodeEmptyMessage},
		{name: "within limit", content: "hola", maxLength: 2000, wantOK: true},
		{name: "exactly at limit", content: "aaaaaaaaaa", maxLength: 10, wantOK: true},
		{
			name: "one over limit", content: "aaaaaaaaaaa", maxLength: 10,
			wantCode: ErrorCodeMessageTooLong, wantDetails: &ErrorDetails{MaxLength: 10},
		},
		{
			// "á" son 2 bytes en UTF-8 pero 1 rune: 5 repeticiones no
			// deberían contar como 10.
			name: "multibyte runes count as one each", content: "ááááá", maxLength: 5,
			wantOK: true,
		},
		{
			name: "multibyte runes over limit", content: "áááááá", maxLength: 5,
			wantCode: ErrorCodeMessageTooLong, wantDetails: &ErrorDetails{MaxLength: 5},
		},
		{name: "leading/trailing spaces still count for length", content: " a ", maxLength: 3, wantOK: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, details, ok := validateContent(tt.content, tt.maxLength)

			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if code != tt.wantCode {
				t.Fatalf("code = %q, want %q", code, tt.wantCode)
			}
			if tt.wantDetails == nil {
				if details != nil {
					t.Fatalf("details = %+v, want nil", details)
				}
				return
			}
			if details == nil || *details != *tt.wantDetails {
				t.Fatalf("details = %+v, want %+v", details, tt.wantDetails)
			}
		})
	}
}

func TestErrorMessage(t *testing.T) {
	if got := errorMessage(ErrorCodeEmptyMessage, nil); got == "" {
		t.Fatal("errorMessage(EMPTY_MESSAGE) no debería ser vacío")
	}
	got := errorMessage(ErrorCodeMessageTooLong, &ErrorDetails{MaxLength: 2000})
	if got == "" {
		t.Fatal("errorMessage(MESSAGE_TOO_LONG) no debería ser vacío")
	}
}
