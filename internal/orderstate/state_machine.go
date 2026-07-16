package orderstate

import (
	"errors"
	"fmt"
)

type Status string

const (
	Received  Status = "Received"
	Preparing Status = "Preparing"
	Complete  Status = "Complete"
	Cancelled Status = "Cancelled"
)

var ErrInvalidTransition = errors.New("invalid status transition")

// IsValidTransition checks if the transition from -> to is allowed.
// If the from status is empty (e.g. placeholder order setup), it is always allowed.
func IsValidTransition(from, to Status) bool {
	if from == "" {
		return true
	}
	if from == to {
		return true
	}
	switch from {
	case Received:
		return to == Preparing || to == Cancelled
	case Preparing:
		return to == Complete || to == Cancelled
	case Complete:
		return false // No transitions out of Complete
	case Cancelled:
		return false // No transitions out of Cancelled
	default:
		return false
	}
}

// ValidateTransition returns an error if the status transition is invalid.
func ValidateTransition(from, to Status) error {
	if !IsValidTransition(from, to) {
		return fmt.Errorf("%w: cannot transition from '%s' to '%s'", ErrInvalidTransition, from, to)
	}
	return nil
}
