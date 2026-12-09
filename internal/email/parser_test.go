package email

import (
	"errors"
	"strings"
	"testing"
)

func TestExtractSender(t *testing.T) {
	cases := []struct {
		name    string
		input   string
		want    string
		wantErr error
	}{
		{
			name: "standard enron header",
			input: "Message-ID: <1@thyme>\r\n" +
				"Date: Thu, 16 Nov 2000 09:30:00 -0800 (PST)\r\n" +
				"From: msagel@home.com\r\n" +
				"To: jarnold@enron.com\r\n\r\n" +
				"Hello body\r\n",
			want: "msagel@home.com",
		},
		{
			name: "display name with angle brackets and uppercase",
			input: "From: \"Kay Mann\" <Kay.Mann@ENRON.com>\r\n" +
				"Subject: Test\r\n\r\nBody",
			want: "kay.mann@enron.com",
		},
		{
			name: "case insensitive header name with LF endings",
			input: "date: Mon, 1 Jan 2001 00:00:00 +0000\n" +
				"from:   Vince.Kaminski@enron.com  \n\nBody",
			want: "vince.kaminski@enron.com",
		},
		{
			name: "folded continuation line",
			input: "From: \"John\r\n" +
				" Arnold\" <jarnold@enron.com>\r\n" +
				"To: team@enron.com\r\n\r\nBody",
			want: "jarnold@enron.com",
		},
		{
			name:  "malformed display name with valid angle address",
			input: "From: Doe, John (Enron) <john.doe@enron.com>\r\n\r\nBody",
			want:  "john.doe@enron.com",
		},
		{
			name: "long preceding header exceeds buffer size",
			input: "To: " + strings.Repeat("user@enron.com, ", 400) + "end@enron.com\r\n" +
				"From: sender@enron.com\r\n\r\nBody",
			want: "sender@enron.com",
		},
		{
			name:    "from only in body is ignored",
			input:   "Subject: No sender\r\n\r\nFrom: body@enron.com\r\n",
			wantErr: ErrMissingSender,
		},
		{
			name:    "empty from header",
			input:   "From:   \r\nTo: a@b.com\r\n\r\nBody",
			wantErr: ErrMissingSender,
		},
		{
			name:    "empty input",
			input:   "",
			wantErr: ErrMissingSender,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractSender(strings.NewReader(tc.input))
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("ExtractSender error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("ExtractSender returned unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("ExtractSender = %q, want %q", got, tc.want)
			}
		})
	}
}
