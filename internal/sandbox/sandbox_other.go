//go:build !darwin && !linux

package sandbox

import (
	"context"
	"fmt"
)

// Run fails closed on unsupported platforms.
func (r *Runner) Run(ctx context.Context, name string, args ...string) (RunResult, error) {
	return RunResult{ExitCode: -1, CmdHash: CanonicalCmdHash(name, args)},
		fmt.Errorf("%w: unsupported OS", ErrSandboxUnavailable)
}
