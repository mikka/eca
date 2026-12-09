package source

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

const (
	defaultMaxEntryBytes = 8 * 1024 * 1024
	maxPooledBufCap      = 64 * 1024
)

// TarGzOption configures a TarGzSource.
type TarGzOption func(*TarGzSource)

// WithMaxEntryBytes sets the maximum bytes read per archive entry.
func WithMaxEntryBytes(n int64) TarGzOption {
	return func(s *TarGzSource) {
		if n > 0 {
			s.maxEntryBytes = n
		}
	}
}

// WithMaxHeaderBytes sets the maximum bytes read per archive entry.
func WithMaxHeaderBytes(n int64) TarGzOption {
	return WithMaxEntryBytes(n)
}

// TarGzSource streams email entries from a .tar.gz archive file.
type TarGzSource struct {
	path          string
	maxEntryBytes int64
	bufPool       sync.Pool
}

// NewTarGzSource creates a TarGzSource for the given archive file path.
func NewTarGzSource(path string, opts ...TarGzOption) *TarGzSource {
	s := &TarGzSource{
		path:          path,
		maxEntryBytes: defaultMaxEntryBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.bufPool = sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, 4096))
		},
	}
	return s
}

// Check confirms that the archive file exists and is readable.
func (s *TarGzSource) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	info, err := os.Stat(s.path)
	if err != nil {
		return fmt.Errorf("cannot access archive %q: %w", s.path, err)
	}
	if info.IsDir() {
		return fmt.Errorf("archive path %q is a directory", s.path)
	}

	f, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("cannot open archive %q: %w", s.path, err)
	}
	return f.Close()
}

// Emit streams each regular file in the archive and passes it to send.
func (s *TarGzSource) Emit(ctx context.Context, send func(Entry) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	f, err := os.Open(s.path)
	if err != nil {
		return fmt.Errorf("cannot open archive %q: %w", s.path, err)
	}
	defer func() { _ = f.Close() }()

	gzr, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("cannot read gzip stream %q: %w", s.path, err)
	}
	defer func() { _ = gzr.Close() }()

	tr := tar.NewReader(gzr)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("cannot read tar entry from %q: %w", s.path, err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}

		buf := s.bufPool.Get().(*bytes.Buffer)
		buf.Reset()
		if _, err := io.Copy(buf, io.LimitReader(tr, s.maxEntryBytes)); err != nil {
			s.releaseBuffer(buf)
			return fmt.Errorf("cannot read tar entry %q: %w", hdr.Name, err)
		}

		rc := &pooledReadCloser{
			r:       bytes.NewReader(buf.Bytes()),
			buf:     buf,
			release: s.releaseBuffer,
		}

		entry := Entry{
			Name: hdr.Name,
			Open: func() (io.ReadCloser, error) {
				return rc, nil
			},
		}

		if err := send(entry); err != nil {
			_ = rc.Close()
			return err
		}
	}
}

func (s *TarGzSource) releaseBuffer(buf *bytes.Buffer) {
	// Drop oversized buffers so the pool stays bounded in memory.
	if buf.Cap() > maxPooledBufCap {
		return
	}
	buf.Reset()
	s.bufPool.Put(buf)
}

type pooledReadCloser struct {
	r       *bytes.Reader
	buf     *bytes.Buffer
	release func(*bytes.Buffer)
	once    sync.Once
}

func (p *pooledReadCloser) Read(b []byte) (int, error) {
	return p.r.Read(b)
}

func (p *pooledReadCloser) Close() error {
	p.once.Do(func() {
		p.release(p.buf)
		p.buf = nil
	})
	return nil
}
