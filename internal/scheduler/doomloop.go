package scheduler

import (
	"fmt"
	"math"
	"strings"

	"github.com/Jin-Doh/coord-broker/internal/crypto"
	"github.com/Jin-Doh/coord-broker/internal/model"
)

// DoomLoopWindow is the default sliding window size W for deterministic doom-loop detection.
const DoomLoopWindow = 20

// DoomLoopThresholds configures the 4 deterministic doom-loop detectors.
type DoomLoopThresholds struct {
	RepeatWarn       int
	RepeatHard       int
	RepeatMigrate    int
	OscillationWarn  int
	OscillationHard  int
	EntropyMax       float64
	ErrorDensityMin  float64
	MaxZeroProgress  int
	ContextRotWarn   float64
	ContextRotMigrate float64
	MaxHealthySteps  float64
}

// DefaultDoomLoopThresholds returns the calibrated production thresholds.
func DefaultDoomLoopThresholds() DoomLoopThresholds {
	return DoomLoopThresholds{
		RepeatWarn:        3,
		RepeatHard:        5,
		RepeatMigrate:     7,
		OscillationWarn:   2,
		OscillationHard:   3,
		EntropyMax:        0.35,
		ErrorDensityMin:   0.60,
		MaxZeroProgress:   6,
		ContextRotWarn:    0.75,
		ContextRotMigrate: 0.90,
		MaxHealthySteps:   80.0,
	}
}

// DoomLoopMetrics captures the 4 computed deterministic metrics over the sliding window W.
type DoomLoopMetrics struct {
	WindowLen    int     `json:"window_len"`
	RRep         int     `json:"r_rep"`
	COsc         int     `json:"c_osc"`
	OscPeriod    int     `json:"osc_period"`
	Entropy      float64 `json:"eta"`
	ErrorDensity float64 `json:"error_density"`
	DeltaProg    int     `json:"delta_prog"`
	SRot         float64 `json:"s_rot"`
}

func actionSig(ev model.ToolEvent) string {
	return strings.Join([]string{
		ev.ToolName,
		ev.TargetHash,
		ev.CmdCanonicalHash,
		ev.ArgSigHash,
	}, "|")
}

func errorRepeatSig(ev model.ToolEvent) string {
	cmd := ev.CmdCanonicalHash
	if cmd == "" {
		cmd = ev.ArgSigHash
	}
	return strings.Join([]string{ev.ToolName, cmd, ev.ErrSigHash}, "|")
}

func detectMaxCycle(seq []string) (maxRepeats int, period int) {
	n := len(seq)
	for p := 2; p <= 4; p++ {
		if n < 2*p {
			continue
		}
		// Count consecutive repetitions of the trailing period-p block.
		pat := seq[n-p:]
		// Require at least 2 distinct elements so identical repeats are counted by R_rep instead of C_osc.
		distinct := make(map[string]struct{}, p)
		for _, tok := range pat {
			distinct[tok] = struct{}{}
		}
		if len(distinct) < 2 {
			continue
		}
		reps := 1
		for pos := n - 2*p; pos >= 0; pos -= p {
			match := true
			for j := 0; j < p; j++ {
				if seq[pos+j] != pat[j] {
					match = false
					break
				}
			}
			if !match {
				break
			}
			reps++
		}
		if reps > maxRepeats {
			maxRepeats = reps
			period = p
		}
	}
	return maxRepeats, period
}

func normalizedEntropy(counts map[string]int, total int) float64 {
	if total <= 1 || len(counts) <= 1 {
		return 0
	}
	var h float64
	ft := float64(total)
	for _, c := range counts {
		p := float64(c) / ft
		if p > 0 {
			h -= p * math.Log2(p)
		}
	}
	maxH := math.Log2(float64(len(counts)))
	if maxH <= 0 {
		return 0
	}
	// Normalize against log2(total) so repeating a small set inside a large window yields low entropy.
	denom := math.Log2(ft)
	if denom <= 0 {
		return 0
	}
	return h / denom
}

// EvaluateDoomLoop runs the 4-metric deterministic detector over the last W=20 ToolEvents.
// Returns (signal, metrics, detected).
func EvaluateDoomLoop(sessionID string, events []model.ToolEvent) (model.DoomLoopSignal, DoomLoopMetrics, bool) {
	return EvaluateDoomLoopWithThresholds(sessionID, events, DefaultDoomLoopThresholds())
}

// EvaluateDoomLoopWithThresholds runs the 4-metric detector with custom thresholds.
func EvaluateDoomLoopWithThresholds(
	sessionID string,
	events []model.ToolEvent,
	th DoomLoopThresholds,
) (model.DoomLoopSignal, DoomLoopMetrics, bool) {
	if len(events) == 0 {
		return model.DoomLoopSignal{}, DoomLoopMetrics{}, false
	}
	win := events
	if len(win) > DoomLoopWindow {
		win = events[len(events)-DoomLoopWindow:]
	}

	errCounts := make(map[string]int)
	actCounts := make(map[string]int)
	seq := make([]string, len(win))

	var (
		errTotal    int
		deltaProg   int
		prevStat    string
		hasPrevStat bool
		maxSteps    int
		topErrSig   string
		rRep        int
	)

	for i, ev := range win {
		as := actionSig(ev)
		seq[i] = as
		actCounts[as]++

		if ev.IsError {
			errTotal++
			es := errorRepeatSig(ev)
			errCounts[es]++
			if errCounts[es] > rRep {
				rRep = errCounts[es]
				topErrSig = es
			}
		}
		if ev.WorktreeStatHash != "" {
			if hasPrevStat && ev.WorktreeStatHash != prevStat {
				deltaProg++
			}
			prevStat = ev.WorktreeStatHash
			hasPrevStat = true
		}
		if ev.StepCount > maxSteps {
			maxSteps = ev.StepCount
		}
	}

	cOsc, oscPeriod := detectMaxCycle(seq)
	eta := normalizedEntropy(actCounts, len(win))
	errDensity := float64(errTotal) / float64(len(win))

	stepRatio := 0.0
	if th.MaxHealthySteps > 0 {
		stepRatio = math.Min(1.0, float64(maxSteps)/th.MaxHealthySteps)
	}
	zeroProgRatio := 0.0
	if len(win) >= 2 && deltaProg == 0 {
		zeroProgRatio = math.Min(1.0, float64(len(win))/float64(max(th.MaxZeroProgress, 1)))
	}
	sRot := math.Min(1.0, 0.50*stepRatio+0.30*errDensity+0.20*zeroProgRatio)

	metrics := DoomLoopMetrics{
		WindowLen:    len(win),
		RRep:         rRep,
		COsc:         cOsc,
		OscPeriod:    oscPeriod,
		Entropy:      eta,
		ErrorDensity: errDensity,
		DeltaProg:    deltaProg,
		SRot:         sRot,
	}

	severity := ""
	loopKind := ""
	recommend := ""
	sigRaw := ""

	// Escalation priority: Tier 3 migrate_required > Tier 2 hard_loop > Tier 1 warn.
	switch {
	case sRot >= th.ContextRotMigrate:
		severity = "migrate_required"
		loopKind = "context_rot"
		recommend = "checkpoint_and_migrate"
		sigRaw = fmt.Sprintf("rot:%s:%d", sessionID, maxSteps)
	case rRep >= th.RepeatMigrate:
		severity = "migrate_required"
		loopKind = "error_repeat"
		recommend = "checkpoint_and_migrate"
		sigRaw = topErrSig
	case cOsc >= th.OscillationHard+1:
		severity = "migrate_required"
		loopKind = "edit_oscillation"
		recommend = "checkpoint_and_migrate"
		sigRaw = fmt.Sprintf("osc:p%d:%s", oscPeriod, strings.Join(seq[len(seq)-oscPeriod:], ","))
	case rRep >= th.RepeatHard:
		severity = "hard_loop"
		loopKind = "error_repeat"
		recommend = "deny_sig"
		sigRaw = topErrSig
	case cOsc >= th.OscillationHard:
		severity = "hard_loop"
		loopKind = "edit_oscillation"
		recommend = "deny_sig"
		sigRaw = fmt.Sprintf("osc:p%d:%s", oscPeriod, strings.Join(seq[len(seq)-oscPeriod:], ","))
	case len(win) >= th.MaxZeroProgress && eta <= th.EntropyMax && errDensity >= th.ErrorDensityMin && deltaProg == 0:
		severity = "hard_loop"
		loopKind = "entropy_thrash"
		recommend = "rewind_last_green"
		sigRaw = fmt.Sprintf("thrash:%s:%s", sessionID, prevStat)
	case rRep >= th.RepeatWarn:
		severity = "warn"
		loopKind = "error_repeat"
		recommend = "nudge"
		sigRaw = topErrSig
	case cOsc >= th.OscillationWarn:
		severity = "warn"
		loopKind = "edit_oscillation"
		recommend = "nudge"
		sigRaw = fmt.Sprintf("osc:p%d:%s", oscPeriod, strings.Join(seq[len(seq)-oscPeriod:], ","))
	case sRot >= th.ContextRotWarn:
		severity = "warn"
		loopKind = "context_rot"
		recommend = "nudge"
		sigRaw = fmt.Sprintf("rot:%s:%d", sessionID, maxSteps)
	default:
		return model.DoomLoopSignal{}, metrics, false
	}

	sigHash := crypto.SHA256Hex([]byte(sigRaw))
	evID := crypto.SHA256Hex([]byte(fmt.Sprintf("%s|%s|%s|%s", sessionID, severity, loopKind, sigHash)))[:16]

	return model.DoomLoopSignal{
		EventID:         "dl_" + evID,
		SessionID:       sessionID,
		Severity:        severity,
		LoopKind:        loopKind,
		SignatureHash:   sigHash,
		RecommendAction: recommend,
	}, metrics, true
}
