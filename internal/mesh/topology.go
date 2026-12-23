package mesh

import (
	"errors"
	"fmt"
	"strings"
)

// Topology modes.
const (
	Mode3VoterRaft          = "3_voter_raft"
	ModeSinglePrimaryStandby = "single_primary_standby"
)

// Node roles.
const (
	RoleVoter              = "voter"
	RolePrimary            = "primary"
	RoleWALStandby         = "wal_standby"
	RoleNonVotingLearner   = "non_voting_learner"
)

// Topology validation errors.
var (
	ErrInvalidTopology       = errors.New("invalid failure domain topology")
	ErrDuplicateMachineUUID  = errors.New("Mode A requires 3 distinct verified machine_uuid values")
	ErrLaptopCannotVote      = errors.New("laptop/workstation must always be a non_voting_learner")
	ErrAutoFailoverForbidden = errors.New("Mode B requires auto_failover=false and fail_closed=true")
)

// NodeDescriptor describes one Tailnet mesh node and its hardware failure domain.
type NodeDescriptor struct {
	NodeID      string `json:"node_id"`
	Role        string `json:"role"`
	MachineUUID string `json:"machine_uuid"`
	Verified    bool   `json:"verified"`
	IsLaptop    bool   `json:"is_laptop,omitempty"`
}

// TopologyConfig defines the honest failure domain configuration for a mesh deployment.
type TopologyConfig struct {
	Mode         string           `json:"mode"`
	Nodes        []NodeDescriptor `json:"nodes"`
	AutoFailover bool             `json:"auto_failover"`
	FailClosed   bool             `json:"fail_closed"`
}

func isLaptopNode(n NodeDescriptor) bool {
	if n.IsLaptop {
		return true
	}
	id := strings.ToLower(strings.TrimSpace(n.NodeID))
	return strings.Contains(id, "laptop") || strings.Contains(id, "workstation")
}

// ValidateTopology strictly enforces Honest Failure Domain invariants:
//   - laptop/workstation is ALWAYS non_voting_learner
//   - Mode A (3_voter_raft) ONLY when 3 distinct verified machine_uuids exist among voters
//   - Mode B (single_primary_standby) requires 1 primary + WAL standby, zero auto-failover, fail-closed=true
func ValidateTopology(cfg TopologyConfig) error {
	if len(cfg.Nodes) == 0 {
		return fmt.Errorf("%w: no nodes configured", ErrInvalidTopology)
	}
	seenIDs := make(map[string]bool, len(cfg.Nodes))
	for _, n := range cfg.Nodes {
		id := strings.TrimSpace(n.NodeID)
		if id == "" {
			return fmt.Errorf("%w: empty node_id", ErrInvalidTopology)
		}
		if seenIDs[id] {
			return fmt.Errorf("%w: duplicate node_id %q", ErrInvalidTopology, id)
		}
		seenIDs[id] = true
		if isLaptopNode(n) && n.Role != RoleNonVotingLearner {
			return fmt.Errorf("%w: node=%s role=%s", ErrLaptopCannotVote, id, n.Role)
		}
	}

	switch cfg.Mode {
	case Mode3VoterRaft:
		voters := make(map[string]string) // machine_uuid -> node_id
		voterCount := 0
		for _, n := range cfg.Nodes {
			if n.Role != RoleVoter {
				continue
			}
			voterCount++
			uuid := strings.TrimSpace(n.MachineUUID)
			if uuid == "" || !n.Verified {
				return fmt.Errorf("%w: voter %s lacks verified machine_uuid", ErrDuplicateMachineUUID, n.NodeID)
			}
			if prev, dup := voters[uuid]; dup {
				return fmt.Errorf("%w: %s and %s share machine_uuid %s", ErrDuplicateMachineUUID, prev, n.NodeID, uuid)
			}
			voters[uuid] = n.NodeID
		}
		if voterCount != 3 || len(voters) != 3 {
			return fmt.Errorf("%w: need 3 distinct verified voters, got %d", ErrDuplicateMachineUUID, len(voters))
		}
		return nil

	case ModeSinglePrimaryStandby:
		if cfg.AutoFailover || !cfg.FailClosed {
			return ErrAutoFailoverForbidden
		}
		var primaries, standbys int
		for _, n := range cfg.Nodes {
			switch n.Role {
			case RolePrimary:
				primaries++
			case RoleWALStandby:
				standbys++
			case RoleNonVotingLearner:
				// Allowed.
			default:
				return fmt.Errorf("%w: invalid role %q in Mode B for node %s", ErrInvalidTopology, n.Role, n.NodeID)
			}
		}
		if primaries != 1 {
			return fmt.Errorf("%w: Mode B requires exactly 1 primary, got %d", ErrInvalidTopology, primaries)
		}
		if standbys < 1 {
			return fmt.Errorf("%w: Mode B requires at least 1 wal_standby, got %d", ErrInvalidTopology, standbys)
		}
		return nil

	default:
		return fmt.Errorf("%w: unknown mode %q", ErrInvalidTopology, cfg.Mode)
	}
}
