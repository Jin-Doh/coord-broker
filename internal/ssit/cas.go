package ssit

import (
	"errors"
	"fmt"
	"strings"
)

// ErrCASTreeMismatch is returned when an expected git tree OID does not match the actual tree OID.
var ErrCASTreeMismatch = errors.New("ERR_CAS_TREE_MISMATCH")

// VerifyTreeCAS checks that expectedTreeOID matches actualTreeOID exactly.
func VerifyTreeCAS(expectedTreeOID, actualTreeOID string) error {
	exp := strings.TrimSpace(expectedTreeOID)
	act := strings.TrimSpace(actualTreeOID)
	if exp == "" || act == "" || exp != act {
		return fmt.Errorf("%w: expected %q, actual %q", ErrCASTreeMismatch, exp, act)
	}
	return nil
}
