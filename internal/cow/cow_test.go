package cow

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestCloneFileIndependentAndNoHardlink(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "src.txt")
	dst := filepath.Join(dir, "sub", "dst.txt")

	orig := []byte("hello copy-on-write world")
	if err := os.WriteFile(src, orig, 0o640); err != nil {
		t.Fatal(err)
	}
	if err := CloneFile(src, dst); err != nil {
		t.Fatalf("CloneFile failed: %v", err)
	}

	srcFI, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	dstFI, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	srcSt := srcFI.Sys().(*syscall.Stat_t)
	dstSt := dstFI.Sys().(*syscall.Stat_t)
	if srcSt.Ino == dstSt.Ino {
		t.Fatalf("CloneFile created a hardlink (shared inode %d)", srcSt.Ino)
	}
	if dstSt.Nlink != 1 {
		t.Fatalf("expected Nlink=1 on cloned file, got %d", dstSt.Nlink)
	}

	// Mutating dst must not affect src.
	if err := os.WriteFile(dst, []byte("mutated"), 0o640); err != nil {
		t.Fatal(err)
	}
	gotSrc, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if string(gotSrc) != string(orig) {
		t.Fatalf("src mutated! got %q want %q", gotSrc, orig)
	}
}

func TestCloneDirAndExcludes(t *testing.T) {
	src := t.TempDir()
	dst := filepath.Join(t.TempDir(), "cloned")

	if err := os.MkdirAll(filepath.Join(src, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, ".git", "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(src, "pkg"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "pkg", "a.go"), []byte("package pkg\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a.go", filepath.Join(src, "pkg", "link.go")); err != nil {
		t.Fatal(err)
	}

	err := CloneDir(context.Background(), src, dst, CloneOpts{
		ExcludeNames: map[string]bool{".git": true},
	})
	if err != nil {
		t.Fatalf("CloneDir failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dst, ".git")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .git to be excluded, got err=%v", err)
	}
	got, err := os.ReadFile(filepath.Join(dst, "pkg", "a.go"))
	if err != nil || string(got) != "package pkg\n" {
		t.Fatalf("cloned file mismatch: %q, err=%v", got, err)
	}
	target, err := os.Readlink(filepath.Join(dst, "pkg", "link.go"))
	if err != nil || target != "a.go" {
		t.Fatalf("cloned symlink mismatch: %q, err=%v", target, err)
	}
}

func TestSafeExtractPathAndOpenNoFollow(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	if err := os.MkdirAll(filepath.Join(root, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}

	p, err := SafeExtractPath(root, "sub/file.txt")
	if err != nil {
		t.Fatalf("expected valid path, got %v", err)
	}
	if filepath.Base(p) != "file.txt" {
		t.Fatalf("unexpected resolved path %q", p)
	}

	bad := []string{
		"",
		"../secret",
		"sub/../../secret",
		"/etc/passwd",
		"escape/pwn.txt",
		"escape",
		"sub/null\x00byte",
	}
	for _, rel := range bad {
		if _, err := SafeExtractPath(root, rel); !errors.Is(err, ErrPathEscape) {
			t.Errorf("SafeExtractPath(%q) expected ErrPathEscape, got %v", rel, err)
		}
	}

	symFile := filepath.Join(root, "sym.txt")
	outsideFile := filepath.Join(outside, "target.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, symFile); err != nil {
		t.Fatal(err)
	}
	if f, err := OpenNoFollow(symFile, os.O_RDONLY, 0); err == nil {
		_ = f.Close()
		t.Fatal("OpenNoFollow followed a symlink")
	}
}

func TestCheckDiskQuota(t *testing.T) {
	dir := t.TempDir()
	if err := CheckDiskQuota(dir, 1024); err != nil {
		t.Fatalf("expected quota pass for 1KiB, got %v", err)
	}
	if err := CheckDiskQuota(dir, ^uint64(0)); !errors.Is(err, ErrDiskQuotaExceeded) {
		t.Fatalf("expected ErrDiskQuotaExceeded, got %v", err)
	}
}

func TestRingGCAndDirSizeBytes(t *testing.T) {
	base := t.TempDir()
	mk := func(name string, size int, age time.Duration) string {
		d := filepath.Join(base, name)
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "blob"), make([]byte, size), 0o600); err != nil {
			t.Fatal(err)
		}
		mt := time.Now().Add(-age)
		if err := os.Chtimes(d, mt, mt); err != nil {
			t.Fatal(err)
		}
		return d
	}

	oldPinned := mk("ckpt-pinned", 1000, 3*time.Hour)
	oldDrop := mk("ckpt-old", 1000, 2*time.Hour)
	midDrop := mk("ckpt-mid", 1000, 1*time.Hour)
	newest := mk("ckpt-new", 1000, 1*time.Minute)

	sz, err := DirSizeBytes(base)
	if err != nil || sz != 4000 {
		t.Fatalf("DirSizeBytes got %d err=%v, want 4000", sz, err)
	}

	if err := RingGC(base, 2500, map[string]bool{"ckpt-pinned": true}); err != nil {
		t.Fatalf("RingGC failed: %v", err)
	}

	if _, err := os.Stat(oldPinned); err != nil {
		t.Fatalf("pinned entry should remain: %v", err)
	}
	if _, err := os.Stat(oldDrop); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oldest unpinned entry should be deleted, got %v", err)
	}
	if _, err := os.Stat(midDrop); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("second oldest unpinned entry should be deleted, got %v", err)
	}
	if _, err := os.Stat(newest); err != nil {
		t.Fatalf("newest entry should remain: %v", err)
	}
}
