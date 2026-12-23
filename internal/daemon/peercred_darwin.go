//go:build darwin

package daemon

import (
	"errors"
	"fmt"
	"net"
	"syscall"
	"unsafe"
)

const (
	solLocal      = 0
	localPeerCred = 0x001
	localPeerPID  = 0x002
	xucredVersion = 0
	ngroupsMax    = 16
)

// xucred matches Darwin <sys/ucred.h> struct xucred ABI layout.
type xucred struct {
	Version uint32
	UID     uint32
	NGroups int16
	_       [2]byte
	Groups  [ngroupsMax]uint32
}

// PeerCred captures OS-reported Unix socket peer identity.
// Note: On macOS, peer UID alone is NEVER sufficient to authorize privileged admin RPCs;
// admin operations must verify an operator_ed25519 signature + single-use nonce.
type PeerCred struct {
	UID uint32
	GID uint32
	PID int32
}

// GetPeerCred extracts peer UID/GID/PID from a connected Unix domain socket using LOCAL_PEERCRED/LOCAL_PEERPID.
func GetPeerCred(conn net.Conn) (PeerCred, error) {
	uc, ok := conn.(*net.UnixConn)
	if !ok {
		return PeerCred{}, errors.New("daemon: peer credentials require *net.UnixConn")
	}
	raw, err := uc.SyscallConn()
	if err != nil {
		return PeerCred{}, fmt.Errorf("syscall conn: %w", err)
	}

	var (
		cred    xucred
		pid     int32
		sockErr error
		pidErr  error
	)
	if ctrlErr := raw.Control(func(fd uintptr) {
		credLen := uint32(unsafe.Sizeof(cred))
		_, _, errno := syscall.Syscall6(
			syscall.SYS_GETSOCKOPT,
			fd,
			solLocal,
			localPeerCred,
			uintptr(unsafe.Pointer(&cred)),
			uintptr(unsafe.Pointer(&credLen)),
			0,
		)
		if errno != 0 {
			sockErr = errno
			return
		}
		pidLen := uint32(unsafe.Sizeof(pid))
		_, _, pidErrno := syscall.Syscall6(
			syscall.SYS_GETSOCKOPT,
			fd,
			solLocal,
			localPeerPID,
			uintptr(unsafe.Pointer(&pid)),
			uintptr(unsafe.Pointer(&pidLen)),
			0,
		)
		if pidErrno != 0 {
			pidErr = pidErrno
		}
	}); ctrlErr != nil {
		return PeerCred{}, fmt.Errorf("unix conn control: %w", ctrlErr)
	}
	if sockErr != nil {
		return PeerCred{}, fmt.Errorf("getsockopt LOCAL_PEERCRED: %w", sockErr)
	}
	if cred.Version != xucredVersion {
		return PeerCred{}, fmt.Errorf("unexpected xucred version %d", cred.Version)
	}
	out := PeerCred{UID: cred.UID, PID: pid}
	if cred.NGroups > 0 {
		out.GID = cred.Groups[0]
	}
	if pidErr != nil {
		out.PID = -1
	}
	return out, nil
}
