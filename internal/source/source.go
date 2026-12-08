// Package source streams email entries from directories and tar.gz archives.
package source

import "io"

// Entry represents a single readable email item from a dataset source.
type Entry struct {
	Name string
	Open func() (io.ReadCloser, error)
}
