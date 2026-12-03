package model

import (
	"os"
	"path/filepath"
	"testing"
)

func TestUnderRootDuringConcurrentIndexCreation(t *testing.T) {
	root := t.TempDir()
	called := false
	target := filepath.Join(root, "page-index.sqlite")
	resolved, err := underRoot(root, target, func(path string) (string, error) {
		if !called {
			called = true
			// The index was absent during the first lookup. A second task
			// publishes it before Lstat can inspect that same path.
			if err := os.WriteFile(path, nil, 0600); err != nil {
				t.Fatal(err)
			}
			return "", os.ErrNotExist
		}
		return filepath.EvalSymlinks(path)
	})
	if err != nil || resolved != target {
		t.Fatalf("resolved %q, error %v", resolved, err)
	}
}

func TestUnderRootRejectsDanglingAndOutsideSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	for _, name := range []string{"dangling", "outside"} {
		target := outside
		if name == "dangling" {
			target = filepath.Join(root, "does-not-exist")
		}
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
		if _, err := UnderRoot(root, filepath.Join(name, "index.sqlite")); Status(err) != 400 {
			t.Fatalf("%s: got %v, want invalid path", name, err)
		}
	}
}
