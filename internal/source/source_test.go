package source

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDirSourceEmitAndCheck(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{
		"alice/inbox/1.": "From: alice@enron.com\r\n\r\nhello",
		"bob/sent/2.":    "From: bob@enron.com\r\n\r\nworld",
	}
	for rel, content := range files {
		full := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("MkdirAll failed: %v", err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
	}

	src := NewDirSource(root)
	if err := src.Check(context.Background()); err != nil {
		t.Fatalf("Check returned unexpected error: %v", err)
	}

	var got []string
	err := src.Emit(context.Background(), func(e Entry) error {
		rc, err := e.Open()
		if err != nil {
			return err
		}
		defer func() { _ = rc.Close() }()

		data, err := io.ReadAll(rc)
		if err != nil {
			return err
		}
		got = append(got, string(data))
		return nil
	})
	if err != nil {
		t.Fatalf("Emit returned unexpected error: %v", err)
	}

	slices.Sort(got)
	want := []string{
		"From: alice@enron.com\r\n\r\nhello",
		"From: bob@enron.com\r\n\r\nworld",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Emit read %v, want %v", got, want)
	}
}

func TestDirSourceContextCancel(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"1.", "2.", "3."} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("From: a@b.com\r\n\r\n"), 0o600); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	src := NewDirSource(root)

	count := 0
	err := src.Emit(ctx, func(e Entry) error {
		count++
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Emit error = %v, want context.Canceled", err)
	}
	if count != 1 {
		t.Fatalf("processed %d entries before cancel, want 1", count)
	}
}

func TestTarGzSourceEmitAndCheck(t *testing.T) {
	archivePath := filepath.Join(t.TempDir(), "emails.tar.gz")
	createTestArchive(t, archivePath, map[string]string{
		"maildir/alice/1.": "From: alice@enron.com\r\n\r\nhi",
		"maildir/bob/2.":   "From: bob@enron.com\r\n\r\nbye",
	})

	src := NewTarGzSource(archivePath)
	if err := src.Check(context.Background()); err != nil {
		t.Fatalf("Check returned unexpected error: %v", err)
	}

	var got []string
	err := src.Emit(context.Background(), func(e Entry) error {
		rc, err := e.Open()
		if err != nil {
			return err
		}
		data, err := io.ReadAll(rc)
		if closeErr := rc.Close(); closeErr != nil {
			return closeErr
		}
		// Double-close must be safe.
		if closeErr := rc.Close(); closeErr != nil {
			return closeErr
		}
		if err != nil {
			return err
		}
		got = append(got, string(data))
		return nil
	})
	if err != nil {
		t.Fatalf("Emit returned unexpected error: %v", err)
	}

	slices.Sort(got)
	want := []string{
		"From: alice@enron.com\r\n\r\nhi",
		"From: bob@enron.com\r\n\r\nbye",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Emit read %v, want %v", got, want)
	}
}

func TestTarGzSourceCheckMissingFile(t *testing.T) {
	src := NewTarGzSource(filepath.Join(t.TempDir(), "missing.tar.gz"))
	if err := src.Check(context.Background()); err == nil {
		t.Fatal("Check succeeded for missing file, want error")
	}
}

func createTestArchive(t *testing.T, archivePath string, files map[string]string) {
	t.Helper()

	f, err := os.Create(archivePath)
	if err != nil {
		t.Fatalf("Create archive failed: %v", err)
	}
	defer func() { _ = f.Close() }()

	gzw := gzip.NewWriter(f)
	tw := tar.NewWriter(gzw)

	// Include a directory entry to confirm directories are skipped.
	if err := tw.WriteHeader(&tar.Header{
		Name:     "maildir/",
		Mode:     0o755,
		Typeflag: tar.TypeDir,
	}); err != nil {
		t.Fatalf("WriteHeader dir failed: %v", err)
	}

	for name, content := range files {
		hdr := &tar.Header{
			Name:     name,
			Mode:     0o600,
			Size:     int64(len(content)),
			Typeflag: tar.TypeReg,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("WriteHeader %s failed: %v", name, err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatalf("Write %s failed: %v", name, err)
		}
	}

	if err := tw.Close(); err != nil {
		t.Fatalf("tar Close failed: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("gzip Close failed: %v", err)
	}
}
