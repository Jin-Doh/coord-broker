//go:build darwin

package cow

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// CloneFile creates a copy-on-write clone of src at dst using Darwin clonefile(2)
// with CLONE_NOFOLLOW. Never uses hardlinks on mutable files.
func CloneFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("clone mkdir %q: %w", filepath.Dir(dst), err)
	}
	// clonefile(2) fails with EEXIST if dst already exists.
	if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("clone remove existing %q: %w", dst, err)
	}
	err := unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW)
	if err == nil {
		return nil
	}
	if errors.Is(err, unix.EXDEV) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS) {
		return copyFileFallback(src, dst)
	}
	return fmt.Errorf("clonefile %q -> %q: %w", src, dst, err)
}

// CheckDiskQuota checks available free space on the filesystem containing dir via statfs(2).
func CheckDiskQuota(dir string, minFreeBytes uint64) error {
	if minFreeBytes == 0 {
		minFreeBytes = DefaultMinFreeBytes
	}
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return fmt.Errorf("statfs %q: %w", dir, err)
	}
	free := st.Bavail * uint64(st.Bsize)
	if free < minFreeBytes {
		return fmt.Errorf("%w: %s has %d bytes free, require >= %d", ErrDiskQuotaExceeded, dir, free, minFreeBytes)
	}
	return nil
}
