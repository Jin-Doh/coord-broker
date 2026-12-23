package daemon

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// ErrAlreadyRunning indicates another coord-broker daemon instance holds the flock or live socket.
var ErrAlreadyRunning = errors.New("daemon: another instance is already running")

// LockFile holds an exclusive non-blocking flock singleton lock.
type LockFile struct {
	path string
	file *os.File
}

// AcquireLock creates/opens lockPath and takes LOCK_EX|LOCK_NB.
// Returns ErrAlreadyRunning when another process holds the lock.
func AcquireLock(lockPath string) (*LockFile, error) {
	if lockPath == "" {
		return nil, errors.New("daemon: lock path is required")
	}
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o750); err != nil {
		return nil, fmt.Errorf("create lock dir: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock file %q: %w", lockPath, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrAlreadyRunning
		}
		return nil, fmt.Errorf("flock %q: %w", lockPath, err)
	}

	_ = f.Truncate(0)
	_, _ = f.Seek(0, 0)
	_, _ = f.WriteString(strconv.Itoa(os.Getpid()) + "\n")
	_ = f.Sync()
	return &LockFile{path: lockPath, file: f}, nil
}

// Path returns the filesystem path of the lock file.
func (l *LockFile) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Release unlocks and closes the lock file descriptor.
func (l *LockFile) Release() error {
	if l == nil || l.file == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.file = nil
	if unlockErr != nil {
		return fmt.Errorf("unlock %q: %w", l.path, unlockErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close lock %q: %w", l.path, closeErr)
	}
	return nil
}

// CleanupStaleSocket removes sockPath only if it is an unreachable Unix domain socket.
// If another live process is accepting on sockPath, ErrAlreadyRunning is returned.
// Non-socket files are never deleted.
func CleanupStaleSocket(sockPath string) error {
	if sockPath == "" {
		return errors.New("daemon: socket path is required")
	}
	fi, err := os.Lstat(sockPath)
	if errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(filepath.Dir(sockPath), 0o750)
	}
	if err != nil {
		return fmt.Errorf("stat socket %q: %w", sockPath, err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("daemon: refusing to remove non-socket path %q", sockPath)
	}
	conn, dialErr := net.DialTimeout("unix", sockPath, 200*time.Millisecond)
	if dialErr == nil {
		_ = conn.Close()
		return ErrAlreadyRunning
	}
	if err := os.Remove(sockPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove stale socket %q: %w", sockPath, err)
	}
	return nil
}
