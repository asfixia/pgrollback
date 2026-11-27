package logger

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// RotatingFile is an append-only file that rolls over to path.1 … path.N when it reaches
// maxBytes, so a long-running proxy keeps its recent logs without filling the disk.
type RotatingFile struct {
	mu       sync.Mutex
	path     string
	maxBytes int64
	keep     int
	f        *os.File
	size     int64
}

// NewRotatingFile opens path for appending. maxBytes <= 0 disables rotation; keep < 1 keeps one old file.
func NewRotatingFile(path string, maxBytes int64, keep int) (*RotatingFile, error) {
	if keep < 1 {
		keep = 1
	}
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	r := &RotatingFile{path: path, maxBytes: maxBytes, keep: keep}
	if err := r.open(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *RotatingFile) open() error {
	f, err := os.OpenFile(r.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	r.f, r.size = f, st.Size()
	return nil
}

func (r *RotatingFile) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.maxBytes > 0 && r.size > 0 && r.size+int64(len(p)) > r.maxBytes {
		r.rotate()
	}
	n, err := r.f.Write(p)
	r.size += int64(n)
	return n, err
}

// rotate shifts path.(i) to path.(i+1) and path to path.1. Windows refuses to rename a file that
// another process holds open without delete sharing (an editor tailing it); then the current file
// keeps growing and the next write tries again.
func (r *RotatingFile) rotate() {
	if err := r.f.Close(); err != nil {
		return
	}
	_ = os.Remove(fmt.Sprintf("%s.%d", r.path, r.keep))
	for i := r.keep - 1; i >= 1; i-- {
		_ = os.Rename(fmt.Sprintf("%s.%d", r.path, i), fmt.Sprintf("%s.%d", r.path, i+1))
	}
	renameErr := os.Rename(r.path, r.path+".1")
	if err := r.open(); err != nil {
		// Nothing to write to: fall back to stderr rather than dropping every later line.
		r.f, r.size = os.Stderr, 0
		r.maxBytes = 0
		return
	}
	if renameErr != nil {
		// Still the same file; wait for one more full size before trying again.
		r.size = 0
	}
}
