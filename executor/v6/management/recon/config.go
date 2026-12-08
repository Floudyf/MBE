// Package recon implements the ReCon reputation and committee selection
// mechanism independently from the management certification protocol.
package recon

import (
	"errors"
	"math"
)

const (
	PaperModelID  = "recon_paper_model_v1"
	AuthorModelID = "recon_author_model_v1"
	MethodID      = "recon_feedback_mbe_v1"

	Paper      = "paper"
	AuthorCode = "author_code"

	Exponential = "exponential"
	Triangular  = "triangular"

	Zero   = "zero"
	Normal = "normal"

	Terminal        = "terminal_v1"
	PaperExperiment = "paper_experiment_v1"
	AuthorOriginal  = "author_original_v1"
	MBEInterpolated = "mbe_interpolated_v1"
)

// Config names the selection and feedback rules. EvaluationEvery controls
// when to request a new decision in the real runner, not the frequency of
// reputation feedback.
type Config struct {
	Mode            string  `json:"mode"`
	Distribution    string  `json:"distribution"`
	Initial         string  `json:"initial_reputation"`
	FeedbackWindow  int     `json:"feedback_window"`
	Divisor         float64 `json:"divisor"`
	Schedule        string  `json:"schedule"`
	WarmupRounds    int     `json:"warmup_rounds"`
	EvaluationEvery int     `json:"evaluation_every"`
}

func (c Config) Validate() error {
	if c.Mode != Paper && c.Mode != AuthorCode {
		return errors.New("unknown ReCon selection mode")
	}
	if c.Distribution != Exponential && c.Distribution != Triangular {
		return errors.New("unknown ReCon rank distribution")
	}
	if c.Initial != Zero && c.Initial != Normal && c.Initial != Exponential {
		return errors.New("unknown ReCon initial reputation")
	}
	if c.FeedbackWindow < 1 || c.FeedbackWindow > 1000 ||
		math.IsNaN(c.Divisor) || c.Divisor < 1 || c.Divisor > 1000 ||
		c.EvaluationEvery < 1 || c.EvaluationEvery > 100 {
		return errors.New("invalid ReCon feedback or evaluation parameter")
	}
	switch c.Schedule {
	case Terminal:
	case PaperExperiment:
		if c.Mode != Paper {
			return errors.New("paper schedule requires the paper model")
		}
	case AuthorOriginal:
		if c.Mode != AuthorCode {
			return errors.New("author schedule requires the author model")
		}
	case MBEInterpolated:
		if c.Initial != Zero || c.WarmupRounds < 1 || c.WarmupRounds > 1000 {
			return errors.New("MBE warmup requires zero initial reputation and 1–1000 rounds")
		}
	default:
		return errors.New("unknown ReCon sampling schedule")
	}
	if c.Schedule != MBEInterpolated && c.WarmupRounds != 0 {
		return errors.New("warmup rounds require the MBE schedule")
	}
	return nil
}

func OfflineConfig(mode, distribution, initial string) Config {
	c := Config{
		Mode: mode, Distribution: distribution, Initial: initial, FeedbackWindow: 100,
		Divisor: 10, Schedule: PaperExperiment, EvaluationEvery: 1,
	}
	if mode == AuthorCode {
		c.Schedule = AuthorOriginal
	}
	if distribution == Triangular {
		c.Divisor = 35
	}
	return c
}
