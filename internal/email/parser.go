// Package email parses sender addresses and content fingerprints from email messages.
package email

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/mail"
	"strings"
	"sync"
)

const (
	readerBufSize  = 4096
	bodyBufSize    = 8192
	fingerprintLen = 16 // 128-bit truncated SHA-256 digest.
)

// ErrMissingSender indicates that an email message has no valid From header.
var ErrMissingSender = errors.New("email does not contain a valid sender address")

// Message holds the normalized sender address and content deduplication fingerprint.
//
// Deduplication uses a SHA-256 fingerprint over normalized From, Date, Subject,
// and body rather than Message-ID. The Enron 2015 JavaMail export assigns a
// unique Message-ID to every exported file copy across folders, so Message-ID
// deduplication removes zero duplicates in that corpus.
type Message struct {
	Sender      string
	Fingerprint string
}

var readerPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, readerBufSize)
	},
}

var bodyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, bodyBufSize)
		return &b
	},
}

type headerKind uint8

const (
	headerNone headerKind = iota
	headerFrom
	headerDate
	headerSubject
)

// Parse reads headers and body from r and returns the normalized sender and
// a 128-bit hex content fingerprint for deduplication.
func Parse(r io.Reader) (Message, error) {
	br := readerPool.Get().(*bufio.Reader)
	br.Reset(r)
	defer func() {
		br.Reset(nil)
		readerPool.Put(br)
	}()

	var (
		fromBuf    strings.Builder
		dateBuf    strings.Builder
		subjectBuf strings.Builder
		hasFrom    bool
		hasDate    bool
		hasSubject bool
		active     = headerNone
	)

	for {
		chunk, err := br.ReadSlice('\n')
		if err != nil && !errors.Is(err, bufio.ErrBufferFull) && !errors.Is(err, io.EOF) {
			return Message{}, err
		}
		if len(chunk) == 0 && errors.Is(err, io.EOF) {
			break
		}

		isFull := !errors.Is(err, bufio.ErrBufferFull)

		if active != headerNone && len(chunk) > 0 && (chunk[0] == ' ' || chunk[0] == '\t') {
			dst := headerBuilder(active, &fromBuf, &dateBuf, &subjectBuf)
			dst.WriteByte(' ')
			appendChunk(dst, chunk, isFull, br)
			if errors.Is(err, io.EOF) {
				break
			}
			continue
		}
		active = headerNone

		trimmed := trimLineEnding(chunk)
		if len(trimmed) == 0 && isFull {
			// An empty line marks the end of the header section.
			break
		}

		switch {
		case !hasFrom && hasPrefixFold(trimmed, "from:"):
			hasFrom = true
			active = headerFrom
			fromBuf.Write(bytes.TrimSpace(trimmed[5:]))
			if !isFull {
				appendRemainder(&fromBuf, br)
			}
		case !hasDate && hasPrefixFold(trimmed, "date:"):
			hasDate = true
			active = headerDate
			dateBuf.Write(bytes.TrimSpace(trimmed[5:]))
			if !isFull {
				appendRemainder(&dateBuf, br)
			}
		case !hasSubject && hasPrefixFold(trimmed, "subject:"):
			hasSubject = true
			active = headerSubject
			subjectBuf.Write(bytes.TrimSpace(trimmed[8:]))
			if !isFull {
				appendRemainder(&subjectBuf, br)
			}
		default:
			if !isFull {
				if drainErr := drainLine(br); drainErr != nil && !errors.Is(drainErr, io.EOF) {
					return Message{}, drainErr
				}
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}
	}

	if !hasFrom {
		return Message{}, ErrMissingSender
	}

	sender, err := normalizeSender(fromBuf.String())
	if err != nil {
		return Message{}, err
	}

	h := sha256.New()
	_, _ = h.Write([]byte("from:"))
	_, _ = h.Write([]byte(sender))
	_, _ = h.Write([]byte("\x00date:"))
	_, _ = h.Write([]byte(strings.TrimSpace(dateBuf.String())))
	_, _ = h.Write([]byte("\x00subject:"))
	_, _ = h.Write([]byte(strings.TrimSpace(subjectBuf.String())))
	_, _ = h.Write([]byte("\x00body:"))

	if err := hashNormalizedBody(h, br); err != nil {
		return Message{}, err
	}

	var sum [sha256.Size]byte
	h.Sum(sum[:0])

	return Message{
		Sender:      sender,
		Fingerprint: hex.EncodeToString(sum[:fingerprintLen]),
	}, nil
}

// ExtractSender reads headers from r and returns the normalized sender address.
func ExtractSender(r io.Reader) (string, error) {
	msg, err := Parse(r)
	if err != nil {
		return "", err
	}
	return msg.Sender, nil
}

func headerBuilder(k headerKind, fromBuf, dateBuf, subjectBuf *strings.Builder) *strings.Builder {
	switch k {
	case headerFrom:
		return fromBuf
	case headerDate:
		return dateBuf
	case headerSubject:
		return subjectBuf
	default:
		return nil
	}
}

// hashNormalizedBody hashes all remaining bytes from br while converting CRLF to LF.
func hashNormalizedBody(h hash.Hash, br *bufio.Reader) error {
	bufPtr := bodyBufPool.Get().(*[]byte)
	buf := *bufPtr
	defer bodyBufPool.Put(bufPtr)

	pendingCR := false
	for {
		n, err := br.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			start := 0
			for i := range n {
				if pendingCR {
					if chunk[i] != '\n' {
						_, _ = h.Write([]byte{'\r'})
					}
					pendingCR = false
				}
				if chunk[i] == '\r' {
					if i > start {
						_, _ = h.Write(chunk[start:i])
					}
					pendingCR = true
					start = i + 1
				}
			}
			if start < n {
				_, _ = h.Write(chunk[start:n])
			}
		}
		if errors.Is(err, io.EOF) {
			if pendingCR {
				_, _ = h.Write([]byte{'\r'})
			}
			return nil
		}
		if err != nil {
			return err
		}
	}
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

func hasPrefixFold(line []byte, lowerPrefix string) bool {
	if len(line) < len(lowerPrefix) {
		return false
	}
	for i := range len(lowerPrefix) {
		c := line[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerPrefix[i] {
			return false
		}
	}
	return true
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
