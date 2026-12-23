//go:build linux

package daemon

import (
	"errors"
	"fmt"
	"net"
	"syscall"
)

// PeerCred captures OS-reported Unix socket peer identity.
// Note: Admin operations must always verify an operator_ed25519 signature + single-use nonce.
type PeerCred struct {
	UID uint32
	GID uint32
	PID int32
}

// GetPeerCred extracts peer UID/GID/PID from a connected Unix domain socket using SO_PEERCRED.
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
		ucred   *syscall.Ucred
		sockErr error
	)
	if ctrlErr := raw.Control(func(fd uintptr) {
		ucred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); ctrlErr != nil {
		return PeerCred{}, fmt.Errorf("unix conn control: %w", ctrlErr)
	}
	if sockErr != nil {
		return PeerCred{}, fmt.Errorf("getsockopt SO_PEERCRED: %w", sockErr)
	}
	return PeerCred{
		UID: ucred.Uid,
		GID: ucred.Gid,
		PID: ucred.Pid,
	}, nil
}
