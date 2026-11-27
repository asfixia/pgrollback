package logger

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRotatingFile_RollsOverAndKeepsN(t *testing.T) {
	path := filepath.Join(t.TempDir(), "logs", "pgrollback.log")
	r, err := NewRotatingFile(path, 10, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{"first-123\n", "second-12\n", "third-123\n", "fourth-12\n"} {
		if _, err := r.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}
	}
	r.f.Close()

	read := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			return "<missing>"
		}
		return string(b)
	}
	if got := read(path); got != "fourth-12\n" {
		t.Errorf("current = %q", got)
	}
	if got := read(path + ".1"); got != "third-123\n" {
		t.Errorf(".1 = %q", got)
	}
	if got := read(path + ".2"); got != "second-12\n" {
		t.Errorf(".2 = %q", got)
	}
	if got := read(path + ".3"); got != "<missing>" {
		t.Errorf(".3 = %q, want only 2 old files kept", got)
	}
}

func TestRotatingFile_AppendsToExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a.log")
	if err := os.WriteFile(path, []byte("old\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r, err := NewRotatingFile(path, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = r.Write([]byte("new\n"))
	r.f.Close()
	b, _ := os.ReadFile(path)
	if !strings.HasPrefix(string(b), "old\n") || !strings.HasSuffix(string(b), "new\n") {
		t.Errorf("file = %q, want old then new", b)
	}
}
