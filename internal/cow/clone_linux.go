//go:build linux

package cow

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// CloneFile creates a copy-on-write clone of src at dst using Linux FICLONE ioctl,
// falling back to copyFileFallback if the filesystem does not support reflinks.
func CloneFile(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return fmt.Errorf("clone mkdir %q: %w", filepath.Dir(dst), err)
	}
	in, err := OpenNoFollow(src, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("clone open src %q: %w", src, err)
	}
	defer func() { _ = in.Close() }()

	fi, err := in.Stat()
	if err != nil {
		return fmt.Errorf("clone stat src %q: %w", src, err)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("clone src %q is not a regular file", src)
	}

	_ = os.Remove(dst)
	out, err := OpenNoFollow(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fi.Mode().Perm())
	if err != nil {
		return fmt.Errorf("clone create dst %q: %w", dst, err)
	}

	ioctlErr := unix.IoctlFileClone(int(out.Fd()), int(in.Fd()))
	if ioctlErr == nil {
		return out.Close()
	}
	_ = out.Close()
	_ = os.Remove(dst)
	if errors.Is(ioctlErr, unix.EOPNOTSUPP) || errors.Is(ioctlErr, unix.EXDEV) || errors.Is(ioctlErr, unix.ENOSYS) || errors.Is(ioctlErr, unix.EINVAL) {
		return copyFileFallback(src, dst)
	}
	return fmt.Errorf("ficlone %q -> %q: %w", src, dst, ioctlErr)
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
