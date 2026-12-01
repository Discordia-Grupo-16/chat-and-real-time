package realtime

import "testing"

func TestValidateContent(t *testing.T) {
	tests := []struct {
		name           string
		content        string
		maxLength      int
		hasAttachments bool
		wantCode       string
		wantDetails    *ErrorDetails
		wantOK         bool
	}{
		{name: "empty string", content: "", maxLength: 2000, wantCode: ErrorCodeEmptyMessage},
		{name: "only whitespace", content: "   \t\n", maxLength: 2000, wantCode: ErrorCodeEmptyMessage},
		{name: "empty with attachments", content: "", maxLength: 2000, hasAttachments: true, wantOK: true},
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
			code, details, ok := validateContent(tt.content, tt.maxLength, tt.hasAttachments)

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

func TestValidateAttachments(t *testing.T) {
	const prefix = "https://res.cloudinary.com/mycloud/"
	tests := []struct {
		name        string
		attachments []AttachmentFrame
		urlPrefix   string
		wantCode    string
		wantOK      bool
	}{
		{name: "no attachments", attachments: nil, wantOK: true},
		{name: "image/jpeg allowed", attachments: []AttachmentFrame{{ContentType: "image/jpeg", URL: prefix + "v1/img.jpg"}}, urlPrefix: prefix, wantOK: true},
		{name: "image/png allowed", attachments: []AttachmentFrame{{ContentType: "image/png", URL: prefix + "v1/img.png"}}, urlPrefix: prefix, wantOK: true},
		{name: "image/gif allowed", attachments: []AttachmentFrame{{ContentType: "image/gif", URL: prefix + "v1/img.gif"}}, urlPrefix: prefix, wantOK: true},
		{name: "image/webp allowed", attachments: []AttachmentFrame{{ContentType: "image/webp", URL: prefix + "v1/img.webp"}}, urlPrefix: prefix, wantOK: true},
		{name: "application/pdf allowed", attachments: []AttachmentFrame{{ContentType: "application/pdf", URL: prefix + "v1/doc.pdf"}}, urlPrefix: prefix, wantOK: true},
		{name: "text/plain allowed", attachments: []AttachmentFrame{{ContentType: "text/plain", URL: prefix + "v1/note.txt"}}, urlPrefix: prefix, wantOK: true},
		{
			name:        "unsupported format",
			attachments: []AttachmentFrame{{ContentType: "application/exe", URL: prefix + "v1/bad.exe"}},
			urlPrefix:   prefix,
			wantCode:    ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name:        "empty content type",
			attachments: []AttachmentFrame{{ContentType: "", URL: prefix + "v1/x"}},
			urlPrefix:   prefix,
			wantCode:    ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name: "one valid one invalid content type",
			attachments: []AttachmentFrame{
				{ContentType: "image/png", URL: prefix + "v1/img.png"},
				{ContentType: "application/zip", URL: prefix + "v1/bad.zip"},
			},
			urlPrefix: prefix,
			wantCode:  ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name:        "url does not start with cloudinary prefix",
			attachments: []AttachmentFrame{{ContentType: "image/jpeg", URL: "https://evil.com/img.jpg"}},
			urlPrefix:   prefix,
			wantCode:    ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name:        "javascript: url is rejected",
			attachments: []AttachmentFrame{{ContentType: "image/jpeg", URL: "javascript:alert(1)"}},
			urlPrefix:   prefix,
			wantCode:    ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name:        "url check skipped when prefix is empty",
			attachments: []AttachmentFrame{{ContentType: "image/jpeg", URL: "http://localhost/img.jpg"}},
			urlPrefix:   "",
			wantOK:      true,
		},
		{
			name: "over max attachments",
			attachments: func() []AttachmentFrame {
				out := make([]AttachmentFrame, maxAttachments+1)
				for i := range out {
					out[i] = AttachmentFrame{ContentType: "image/jpeg", URL: prefix + "v1/img.jpg"}
				}
				return out
			}(),
			urlPrefix: prefix,
			wantCode:  ErrorCodeUnsupportedAttachmentFormat,
		},
		{
			name:        "filename too long",
			attachments: []AttachmentFrame{{ContentType: "image/jpeg", URL: prefix + "v1/img.jpg", Filename: string(make([]byte, maxFilenameLength+1))}},
			urlPrefix:   prefix,
			wantCode:    ErrorCodeUnsupportedAttachmentFormat,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, ok := validateAttachments(tt.attachments, tt.urlPrefix)
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if code != tt.wantCode {
				t.Fatalf("code = %q, want %q", code, tt.wantCode)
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
