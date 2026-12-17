package contracts

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
)

const (
	// FundingControllerCadence is how often an accepted probe is expected.
	// There is no timer in this process. The staleness window below is
	// defined from this cadence so the two cannot be edited apart.
	FundingControllerCadence = 12 * time.Hour

	// FundingControllerMaxAge is the one staleness window. It is three
	// cadences: one missed run stays fresh, and the next missed run falls
	// back. StaleHours' database default is this many hours.
	// TestFundingControllerStalenessIsShared reads init.sql and the funding
	// migration and fails if that default is not 36.
	FundingControllerMaxAge = 3 * FundingControllerCadence

	// FundingControllerSchemaVersion is the only probe report this reducer
	// accepts: tessera-sdk schema 2, which separates fund refusals from
	// transport failures. Older reports are rejected.
	FundingControllerSchemaVersion = 2

	// FundingControllerExitOK means the report was usable. The target may
	// still be unchanged: in band, cooled down, disarmed, or dry-run.
	FundingControllerExitOK = 0
	// FundingControllerExitError means the controller could not safely read
	// or write. Callers must not treat the target as updated.
	FundingControllerExitError = 1
	// FundingControllerExitRejected means the report was stale, duplicated,
	// malformed, aborted, or not a funding measurement. The target is
	// unchanged.
	FundingControllerExitRejected = 2
)

// FundingControllerInput is one reducer invocation. Now is the time the
// controller is judging freshness against. It is not written as the
// measurement time; the probe's finished_at is.
type FundingControllerInput struct {
	State          FundingControllerState
	RawReport      []byte
	Now            time.Time
	AlreadyApplied bool
	DryRun         bool
	// ProbeExitCode is the probe process status. Only a set value of 0 is
	// accepted. Nil is rejected so a caller that forgot the status cannot
	// look like a successful run.
	ProbeExitCode *int
	// LastAcceptedFinishedAt is the newest finished_at already recorded in
	// funding_controller_events, including disarmed and dry-run rows. A
	// report must be strictly newer than this and LastMeasurementAt.
	LastAcceptedFinishedAt *time.Time
}

// FundingDecision is the reducer's result. Apply is the only signal that
// global_settings may be written. The host filter is not updated from
// here. WrittenTarget is what an apply stores. ProposedTarget is what the
// band wanted, including a step that disarm, dry-run, or cooldown then
// suppressed. Accepted records the report for replay protection even when
// Apply is false.
type FundingDecision struct {
	ReportSHA256   string
	OldTarget      float64
	ProposedTarget float64
	WrittenTarget  float64
	Direction      string
	MeasuredAt     time.Time
	Reason         string
	// Accepted means the report passed the gates and is recorded for replay
	// protection. Disarmed and dry-run runs are accepted with Apply false.
	Accepted        bool
	Apply           bool
	Duplicate       bool
	ExitCode        int
	Peak            int
	TransportErrors int
}

// DefaultFundingControllerState is the seeded row: today's 0.0458 target,
// disarmed, with the clamp, step cap, cooldown, and staleness defaults.
func DefaultFundingControllerState() FundingControllerState {
	return FundingControllerState{
		TargetUSD:       centPerBagUSD,
		FallbackUSD:     0.48,
		UpperBound:      11,
		LowerBound:      9,
		UpperBoundRatio: 0.4,
		LowerBoundRatio: 0.0,
		StepUSD:         0.00458,
		StepPct:         0.01,
		StaleHours:      int(FundingControllerMaxAge / time.Hour),
		Armed:           false,
		MinTargetUSD:    0.0229,
		MaxTargetUSD:    0.48,
		MaxStepUSD:      0.00458,
		CooldownHours:   0,
	}
}

// probeReportLimits mirrors tessera-sdk's ShardFailuresReport.limits
// (ValidityLimits). min_shards_per_slab is the denominator for the ratio
// band: how many shard reads a slab needs to reconstruct, same number for
// every slab in a given deployment (MIN_SHARDS_PER_SLAB in benchmark.rs,
// currently 10).
type probeReportLimits struct {
	MinShardsPerSlab int `json:"min_shards_per_slab"` //nolint:tagliatelle // external probe report
}

type probeReport struct {
	SchemaVersion           int               `json:"schema_version"`              //nolint:tagliatelle // external probe report
	Valid                   *bool             `json:"valid"`                       //nolint:tagliatelle // external probe report
	PeakRefusalsPerSlab     int               `json:"peak_refusals_per_slab"`      //nolint:tagliatelle // external probe report; not used to step
	PeakFundRefusalsPerSlab *int              `json:"peak_fund_refusals_per_slab"` //nolint:tagliatelle // external probe report
	FailedSlabs             []json.RawMessage `json:"failed_slabs"`                //nolint:tagliatelle // external probe report
	FinishedAt              string            `json:"finished_at"`                 //nolint:tagliatelle // external probe report
	Limits                  probeReportLimits `json:"limits"`                      //nolint:tagliatelle // external probe report
}

// DecideFundingController turns one probe report into a funding decision.
// It does not touch the database.
func DecideFundingController(in FundingControllerInput) FundingDecision {
	d := FundingDecision{
		OldTarget:      in.State.TargetUSD,
		ProposedTarget: in.State.TargetUSD,
		WrittenTarget:  in.State.TargetUSD,
		Direction:      "rejected",
		ExitCode:       FundingControllerExitRejected,
	}
	sum := sha256.Sum256(in.RawReport)
	d.ReportSHA256 = hex.EncodeToString(sum[:])

	var rep probeReport
	if err := json.Unmarshal(in.RawReport, &rep); err != nil {
		d.Reason = "malformed: report is not JSON"
		return d
	}

	if in.ProbeExitCode == nil || *in.ProbeExitCode != 0 {
		d.Reason = "rejected: probe exit code is not 0"
		return d
	}
	if rep.Valid == nil || !*rep.Valid {
		d.Reason = "rejected: valid is not true"
		return d
	}
	if rep.SchemaVersion != FundingControllerSchemaVersion {
		d.Reason = "rejected: schema_version is not 2"
		return d
	}
	if len(rep.FailedSlabs) > 0 {
		d.Reason = "rejected: failed_slabs is not empty"
		return d
	}
	if rep.PeakFundRefusalsPerSlab == nil {
		d.Reason = "rejected: peak_fund_refusals_per_slab is required"
		return d
	}
	if rep.FinishedAt == "" || !strings.HasSuffix(rep.FinishedAt, "Z") {
		d.Reason = "rejected: finished_at must be RFC3339 UTC with a Z suffix"
		return d
	}
	finished, err := time.Parse(time.RFC3339, rep.FinishedAt)
	if err != nil {
		d.Reason = "rejected: finished_at is not RFC3339"
		return d
	}
	// The all-failures peak is intentionally unread. Stepping on it treats
	// transport errors as fund pressure.
	_ = rep.PeakRefusalsPerSlab
	d.MeasuredAt = finished.UTC()
	if finished.After(in.Now.Add(5 * time.Minute)) {
		d.Reason = "malformed: finished_at is in the future"
		return d
	}
	window := time.Duration(in.State.StaleHours) * time.Hour
	if window <= 0 {
		window = FundingControllerMaxAge
	}
	if in.Now.Sub(finished) > window {
		d.Reason = "stale: finished_at is older than the staleness window"
		return d
	}
	if last := lastAcceptedFinishedAt(in); last != nil && !finished.After(last.UTC()) {
		d.Reason = "replay: finished_at is not strictly newer than the last accepted finished_at"
		return d
	}
	if in.AlreadyApplied {
		d.Duplicate = true
		d.Reason = "duplicate: this report was already accepted"
		return d
	}
	if in.State.UpperBound <= in.State.LowerBound || in.State.StepPct <= 0 || in.State.TargetUSD <= 0 {
		d.ExitCode = FundingControllerExitError
		d.Reason = "controller settings are not usable"
		return d
	}
	if in.State.UpperBoundRatio <= in.State.LowerBoundRatio || in.State.LowerBoundRatio < 0 {
		d.ExitCode = FundingControllerExitError
		d.Reason = "controller ratio band settings are not usable"
		return d
	}

	peak := *rep.PeakFundRefusalsPerSlab
	if peak < 0 {
		d.Reason = "malformed: peak is negative"
		return d
	}
	d.Peak = peak
	if rep.Limits.MinShardsPerSlab <= 0 {
		d.Reason = "rejected: limits.min_shards_per_slab is required and must be positive"
		return d
	}
	ratio := float64(peak) / float64(rep.Limits.MinShardsPerSlab)

	proposed, direction := stepTarget(in.State, ratio)
	d.ProposedTarget = proposed
	d.Direction = direction
	d.WrittenTarget = in.State.TargetUSD
	d.ExitCode = FundingControllerExitOK

	if in.DryRun || !in.State.Armed {
		d.Accepted = true
		if in.DryRun {
			d.Reason = fmt.Sprintf("dry-run: would move %s to %.6f", direction, proposed)
		} else {
			d.Reason = fmt.Sprintf("disarmed: would move %s to %.6f", direction, proposed)
		}
		return d
	}
	d.Accepted = true
	if direction == "unchanged" {
		d.Apply = true
		d.Reason = "unchanged"
		return d
	}
	if cooledDown(in.State, finished) {
		d.Direction = "unchanged"
		d.Reason = fmt.Sprintf("cooldown: suppressed %s step to %.6f", direction, proposed)
		d.Apply = true
		return d
	}
	d.WrittenTarget = proposed
	d.Apply = true
	d.Reason = "applied"
	return d
}

func lastAcceptedFinishedAt(in FundingControllerInput) *time.Time {
	last := in.State.LastMeasurementAt
	if in.LastAcceptedFinishedAt == nil {
		return last
	}
	if last == nil || in.LastAcceptedFinishedAt.After(last.UTC()) {
		return in.LastAcceptedFinishedAt
	}
	return last
}

func cooledDown(state FundingControllerState, finished time.Time) bool {
	if state.CooldownHours <= 0 || state.LastAppliedAt == nil {
		return false
	}
	return finished.Sub(state.LastAppliedAt.UTC()) < time.Duration(state.CooldownHours)*time.Hour
}

func stepTarget(state FundingControllerState, ratio float64) (float64, string) {
	if state.StepPct <= 0 {
		return roundUSD(state.TargetUSD), "unchanged"
	}
	step := state.TargetUSD * state.StepPct
	if state.MaxStepUSD > 0 && step > state.MaxStepUSD {
		step = state.MaxStepUSD
	}
	if step <= 0 {
		return roundUSD(state.TargetUSD), "unchanged"
	}
	proposed := state.TargetUSD
	direction := "unchanged"
	switch {
	case ratio >= state.UpperBoundRatio:
		proposed = state.TargetUSD + step
		direction = "up"
	case ratio <= state.LowerBoundRatio:
		proposed = state.TargetUSD - step
		direction = "down"
	default:
		return roundUSD(state.TargetUSD), "unchanged"
	}
	if direction == "down" && proposed <= 0 {
		return roundUSD(state.TargetUSD), "unchanged"
	}
	if state.MinTargetUSD > 0 && proposed < state.MinTargetUSD {
		proposed = state.MinTargetUSD
	}
	if state.MaxTargetUSD > 0 && proposed > state.MaxTargetUSD {
		proposed = state.MaxTargetUSD
	}
	proposed = roundUSD(proposed)
	if proposed == roundUSD(state.TargetUSD) {
		return proposed, "unchanged"
	}
	return proposed, direction
}

func roundUSD(v float64) float64 {
	return math.Round(v*1e8) / 1e8
}
