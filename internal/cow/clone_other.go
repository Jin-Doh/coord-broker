//go:build !darwin && !linux

package cow

// CloneFile falls back to a safe non-hardlink copy on unsupported operating systems.
func CloneFile(src, dst string) error {
	return copyFileFallback(src, dst)
}

// CheckDiskQuota is a no-op on unsupported operating systems.
func CheckDiskQuota(dir string, minFreeBytes uint64) error {
	return nil
}
