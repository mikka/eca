// Package email parses sender addresses from email message headers.
package email

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net/mail"
	"strings"
	"sync"
)

const readerBufSize = 4096

// ErrMissingSender indicates that an email message has no valid From header.
var ErrMissingSender = errors.New("email does not contain a valid sender address")

var readerPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, readerBufSize)
	},
}

// ExtractSender reads headers from r and returns the normalized sender address.
// It stops reading as soon as the From header finishes or the header section ends.
func ExtractSender(r io.Reader) (string, error) {
	br := readerPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		readerPool.Put(br)
	}()

	var fromBuf strings.Builder
	collecting := false

	for {
		chunk, err := br.ReadSlice('\n')
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) && !errors.Is(err, io.EOF) {
			return "", err
		}
		if len(chunk) == 0 && errors.Is(err, io.EOF) {
			break
		}

		isFull := !errors.Is(err, bufio.ErrBufferFull)

		if collecting {
			if len(chunk) > 0 && (chunk[0] == ' ' || chunk[0] == '\t') {
				fromBuf.WriteByte(' ')
				appendChunk(&fromBuf, chunk, isFull, br)
				if errors.Is(err, io.EOF) {
					break
				}
				continue
			}
			// A non-indented line ends the folded From header.
			break
		}

		trimmed := trimLineEnding(chunk)
		if len(trimmed) == 0 && isFull {
			// An empty line marks the end of the header section.
			break
		}

		if hasFromPrefix(trimmed) {
			collecting = true
			fromBuf.Write(bytes.TrimSpace(trimmed[5:]))
			if !isFull {
				appendRemainder(&fromBuf, br)
			}
			if errors.Is(err, io.EOF) {
				break
			}
			continue
		}

		if !isFull {
			if drainErr := drainLine(br); drainErr != nil && !errors.Is(drainErr, io.EOF) {
				return "", drainErr
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}
	}

	if !collecting {
		return "", ErrMissingSender
	}
	return normalizeSender(fromBuf.String())
}

func appendChunk(dst *strings.Builder, first []byte, isFull bool, br *bufio.Reader) {
	dst.Write(bytes.TrimSpace(trimLineEnding(first)))
	if !isFull {
		appendRemainder(dst, br)
	}
}

func appendRemainder(dst *strings.Builder, br *bufio.Reader) {
	for {
		part, err := br.ReadSlice('\n')
		dst.Write(trimLineEnding(part))
		if !errors.Is(err, bufio.ErrBufferFull) {
			return
		}
	}
}

func drainLine(br *bufio.Reader) error {
	for {
		_, err := br.ReadSlice('\n')
		if !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
	}
}

func trimLineEnding(b []byte) []byte {
	n := len(b)
	if n > 0 && b[n-1] == '\n' {
		n--
	}
	if n > 0 && b[n-1] == '\r' {
		n--
	}
	return b[:n]
}

func hasFromPrefix(line []byte) bool {
	if len(line) < 5 {
		return false
	}
	return (line[0] == 'F' || line[0] == 'f') &&
		(line[1] == 'R' || line[1] == 'r') &&
		(line[2] == 'O' || line[2] == 'o') &&
		(line[3] == 'M' || line[3] == 'm') &&
		line[4] == ':'
}

func normalizeSender(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", ErrMissingSender
	}

	// Fast path for plain email addresses without display names or comments.
	if isPlainAddress(s) {
		return strings.ToLower(s), nil
	}

	if addr, err := mail.ParseAddress(s); err == nil {
		cleaned := strings.ToLower(strings.TrimSpace(addr.Address))
		if isValidEmailToken(cleaned) {
			return cleaned, nil
		}
	}

	// Fallback for angle-bracket addresses in malformed headers.
	if start := strings.IndexByte(s, '<'); start != -1 {
		if end := strings.IndexByte(s[start+1:], '>'); end != -1 {
			candidate := strings.ToLower(strings.TrimSpace(s[start+1 : start+1+end]))
			if isValidEmailToken(candidate) {
				return candidate, nil
			}
		}
	}

	// Fallback to the first email-like token.
	for _, field := range strings.FieldsFunc(s, isTokenSeparator) {
		candidate := strings.ToLower(strings.Trim(field, `"'<>.,;:`))
		if isValidEmailToken(candidate) {
			return candidate, nil
		}
	}

	return "", ErrMissingSender
}

func isPlainAddress(s string) bool {
	if strings.ContainsAny(s, " \t<>\"(),;:") {
		return false
	}
	return isValidEmailToken(s)
}

func isValidEmailToken(s string) bool {
	at := strings.IndexByte(s, '@')
	if at <= 0 || at >= len(s)-1 {
		return false
	}
	// Reject tokens with multiple '@' symbols or whitespace.
	return strings.IndexByte(s[at+1:], '@') == -1 && !strings.ContainsAny(s, " \t\r\n")
}

func isTokenSeparator(r rune) bool {
	switch r {
	case ' ', '\t', ',', ';', '<', '>', '"', '\'':
		return true
	default:
		return false
	}
}
