//go:build !darwin && !linux

package daemon

import (
	"errors"
	"net"
)

// PeerCred captures OS-reported Unix socket peer identity.
type PeerCred struct {
	UID uint32
	GID uint32
	PID int32
}

// GetPeerCred is unsupported on this platform.
func GetPeerCred(_ net.Conn) (PeerCred, error) {
	return PeerCred{}, errors.New("daemon: peer credentials unsupported on this OS")
}
