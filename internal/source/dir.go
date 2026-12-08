package source

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// DirSource streams email files from an extracted directory tree.
type DirSource struct {
	root string
}

// NewDirSource creates a DirSource for the given root directory path.
func NewDirSource(root string) *DirSource {
	return &DirSource{root: root}
}

// Check confirms that the root directory exists and is readable.
func (s *DirSource) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	info, err := os.Stat(s.root)
	if err != nil {
		return fmt.Errorf("cannot access data directory %q: %w", s.root, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("data path %q is not a directory", s.root)
	}

	f, err := os.Open(s.root)
	if err != nil {
		return fmt.Errorf("cannot open data directory %q: %w", s.root, err)
	}
	return f.Close()
}

// Emit walks the directory tree and passes each regular file to send.
func (s *DirSource) Emit(ctx context.Context, send func(Entry) error) error {
	if err := s.Check(ctx); err != nil {
		return err
	}

	return filepath.WalkDir(s.root, func(path string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			if path == s.root {
				return walkErr
			}
			// Emit an entry that surfaces the file error to the worker.
			entryErr := walkErr
			return send(Entry{
				Name: path,
				Open: func() (io.ReadCloser, error) {
					return nil, entryErr
				},
			})
		}
		if !d.Type().IsRegular() {
			return nil
		}

		filePath := path
		return send(Entry{
			Name: filePath,
			Open: func() (io.ReadCloser, error) {
				return os.Open(filePath)
			},
		})
	})
}
