package cow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// DefaultMinFreeBytes is the default ENOSPC circuit breaker threshold (2 GiB).
	DefaultMinFreeBytes uint64 = 2 << 30
	// DefaultRingQuotaBytes is the default checkpoint ring GC budget (512 MiB).
	DefaultRingQuotaBytes int64 = 512 << 20
)

var (
	// ErrDiskQuotaExceeded is returned when available disk space falls below the ENOSPC breaker.
	ErrDiskQuotaExceeded = errors.New("cow: disk free space below quota threshold")
	// ErrPathEscape is returned when a path escapes its root directory or traverses a symlink out of bounds.
	ErrPathEscape = errors.New("cow: path escapes root directory")
)

// CloneOpts controls recursive directory cloning behavior.
type CloneOpts struct {
	// ExcludeNames skips entries whose base name is present in the map (e.g. ".git", "node_modules").
	ExcludeNames map[string]bool
	// ExcludeFunc skips entries when it returns true (receives slash-separated relative path).
	ExcludeFunc func(rel string, d fs.DirEntry) bool
	// SkipSymlinks omits symlinks instead of recreating them verbatim.
	SkipSymlinks bool
	// MinFreeBytes checks disk space before cloning when > 0.
	MinFreeBytes uint64
}

// CloneDir recursively clones src into dst using CloneFile for regular files.
// Symlinks are never followed and hardlinks are never used on mutable files.
func CloneDir(ctx context.Context, src, dst string, opts CloneOpts) error {
	if ctx == nil {
		ctx = context.Background()
	}
	srcAbs, err := filepath.Abs(src)
	if err != nil {
		return fmt.Errorf("clone dir abs src %q: %w", src, err)
	}
	dstAbs, err := filepath.Abs(dst)
	if err != nil {
		return fmt.Errorf("clone dir abs dst %q: %w", dst, err)
	}
	info, err := os.Lstat(srcAbs)
	if err != nil {
		return fmt.Errorf("clone dir stat src %q: %w", srcAbs, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("clone dir src %q is not a directory", srcAbs)
	}
	if opts.MinFreeBytes > 0 {
		quotaDir := dstAbs
		for {
			if _, sErr := os.Stat(quotaDir); sErr == nil {
				break
			}
			parent := filepath.Dir(quotaDir)
			if parent == quotaDir {
				break
			}
			quotaDir = parent
		}
		if err := CheckDiskQuota(quotaDir, opts.MinFreeBytes); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(dstAbs, info.Mode().Perm()); err != nil {
		return fmt.Errorf("clone dir mkdir dst %q: %w", dstAbs, err)
	}

	return filepath.WalkDir(srcAbs, func(cur string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if cur == srcAbs {
			return nil
		}
		rel, err := filepath.Rel(srcAbs, cur)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		name := d.Name()
		if opts.ExcludeNames[name] {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if opts.ExcludeFunc != nil && opts.ExcludeFunc(relSlash, d) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}

		target, err := SafeExtractPath(dstAbs, rel)
		if err != nil {
			return err
		}

		entryInfo, err := d.Info()
		if err != nil {
			return fmt.Errorf("stat %q: %w", cur, err)
		}

		switch {
		case d.Type()&os.ModeSymlink != 0:
			if opts.SkipSymlinks {
				return nil
			}
			linkTarget, err := os.Readlink(cur)
			if err != nil {
				return fmt.Errorf("readlink %q: %w", cur, err)
			}
			_ = os.Remove(target)
			if err := os.Symlink(linkTarget, target); err != nil {
				return fmt.Errorf("symlink %q -> %q: %w", target, linkTarget, err)
			}
			return nil
		case d.IsDir():
			if err := os.MkdirAll(target, entryInfo.Mode().Perm()); err != nil {
				return fmt.Errorf("mkdir %q: %w", target, err)
			}
			return nil
		case entryInfo.Mode().IsRegular():
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return fmt.Errorf("mkdir parent %q: %w", filepath.Dir(target), err)
			}
			return CloneFile(cur, target)
		default:
			// Skip FIFOs, sockets, device nodes.
			return nil
		}
	})
}

// copyFileFallback copies a regular file without following symlinks and without hardlinks.
func copyFileFallback(src, dst string) error {
	in, err := OpenNoFollow(src, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("open src %q: %w", src, err)
	}
	defer func() { _ = in.Close() }()

	fi, err := in.Stat()
	if err != nil {
		return fmt.Errorf("stat src %q: %w", src, err)
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("src %q is not a regular file", src)
	}

	_ = os.Remove(dst)
	out, err := OpenNoFollow(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, fi.Mode().Perm())
	if err != nil {
		return fmt.Errorf("create dst %q: %w", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return fmt.Errorf("copy %q -> %q: %w", src, dst, err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return fmt.Errorf("close dst %q: %w", dst, err)
	}
	return nil
}

// OpenNoFollow opens path with O_NOFOLLOW|O_CLOEXEC to prevent symlink substitution races.
func OpenNoFollow(path string, flag int, perm os.FileMode) (*os.File, error) {
	fd, err := unix.Open(path, flag|unix.O_NOFOLLOW|unix.O_CLOEXEC, uint32(perm.Perm()))
	if err != nil {
		return nil, fmt.Errorf("open(O_NOFOLLOW) %q: %w", path, err)
	}
	return os.NewFile(uintptr(fd), path), nil
}

// SafeExtractPath verifies that rel resolves strictly within root without escaping via
// absolute paths, "..", or intermediate/leaf symlinks.
func SafeExtractPath(root, rel string) (string, error) {
	if root == "" {
		return "", fmt.Errorf("%w: empty root", ErrPathEscape)
	}
	if rel == "" || strings.ContainsRune(rel, 0) {
		return "", fmt.Errorf("%w: invalid relative path %q", ErrPathEscape, rel)
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.HasPrefix(rel, `\`) {
		return "", fmt.Errorf("%w: absolute path %q", ErrPathEscape, rel)
	}

	norm := filepath.Clean(filepath.FromSlash(strings.ReplaceAll(rel, `\`, "/")))
	if norm == "." || norm == ".." || strings.HasPrefix(norm, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: traversal path %q", ErrPathEscape, rel)
	}

	rootAbs, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("abs root %q: %w", root, err)
	}
	rootReal, err := filepath.EvalSymlinks(rootAbs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			rootReal = filepath.Clean(rootAbs)
		} else {
			return "", fmt.Errorf("eval symlinks root %q: %w", rootAbs, err)
		}
	}

	candidate := filepath.Join(rootReal, norm)
	if !isWithinRoot(rootReal, candidate) {
		return "", fmt.Errorf("%w: %q escapes %q", ErrPathEscape, rel, rootReal)
	}

	// Walk every existing prefix component to catch intermediate symlink escapes.
	parts := strings.Split(norm, string(filepath.Separator))
	cur := rootReal
	for i, part := range parts {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		fi, lErr := os.Lstat(cur)
		if errors.Is(lErr, os.ErrNotExist) {
			break
		}
		if lErr != nil {
			return "", fmt.Errorf("lstat %q: %w", cur, lErr)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			resolved, rErr := filepath.EvalSymlinks(cur)
			if rErr != nil {
				// Allow dangling leaf symlinks only if target stays within root when joined.
				if i == len(parts)-1 {
					if rawTarget, rlErr := os.Readlink(cur); rlErr == nil {
						joined := rawTarget
						if !filepath.IsAbs(joined) {
							joined = filepath.Clean(filepath.Join(filepath.Dir(cur), joined))
						}
						if isWithinRoot(rootReal, joined) {
							continue
						}
					}
				}
				return "", fmt.Errorf("%w: unresolvable symlink %q: %v", ErrPathEscape, cur, rErr)
			}
			if !isWithinRoot(rootReal, resolved) {
				return "", fmt.Errorf("%w: symlink %q -> %q escapes %q", ErrPathEscape, cur, resolved, rootReal)
			}
		}
	}

	return candidate, nil
}

func isWithinRoot(rootReal, target string) bool {
	if target == rootReal {
		return true
	}
	sep := string(filepath.Separator)
	if !strings.HasSuffix(rootReal, sep) {
		return strings.HasPrefix(target, rootReal+sep)
	}
	return strings.HasPrefix(target, rootReal)
}

// DirSizeBytes returns the sum of apparent regular file sizes under dir.
// Symlinks are not followed.
func DirSizeBytes(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if errors.Is(walkErr, os.ErrNotExist) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() || d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if info.Mode().IsRegular() {
			total += info.Size()
		}
		return nil
	})
	return total, err
}

// RingGC enforces maxBytes on top-level entries inside baseDir by deleting the oldest
// entries not listed in keep (matched by entry name or absolute path).
func RingGC(baseDir string, maxBytes int64, keep map[string]bool) error {
	if maxBytes <= 0 {
		maxBytes = DefaultRingQuotaBytes
	}
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("ring gc read %q: %w", baseDir, err)
	}

	type item struct {
		name    string
		path    string
		modTime time.Time
		size    int64
		pinned  bool
	}

	items := make([]item, 0, len(entries))
	var total int64
	for _, e := range entries {
		p := filepath.Join(baseDir, e.Name())
		info, iErr := e.Info()
		if iErr != nil {
			continue
		}
		var sz int64
		if e.IsDir() {
			sz, _ = DirSizeBytes(p)
		} else if info.Mode().IsRegular() {
			sz = info.Size()
		}
		pinned := keep[e.Name()] || keep[p]
		items = append(items, item{
			name:    e.Name(),
			path:    p,
			modTime: info.ModTime(),
			size:    sz,
			pinned:  pinned,
		})
		total += sz
	}

	if total <= maxBytes {
		return nil
	}

	sort.Slice(items, func(i, j int) bool {
		if !items[i].modTime.Equal(items[j].modTime) {
			return items[i].modTime.Before(items[j].modTime)
		}
		return items[i].name < items[j].name
	})

	for _, it := range items {
		if total <= maxBytes {
			break
		}
		if it.pinned {
			continue
		}
		if err := os.RemoveAll(it.path); err != nil {
			return fmt.Errorf("ring gc remove %q: %w", it.path, err)
		}
		total -= it.size
	}
	return nil
}
