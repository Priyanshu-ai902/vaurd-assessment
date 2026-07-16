package orderstate

import (
	"testing"
)

func TestIsValidTransition(t *testing.T) {
	tests := []struct {
		from Status
		to   Status
		want bool
	}{
		{"", Received, true},
		{"", Preparing, true},
		{Received, Preparing, true},
		{Received, Cancelled, true},
		{Received, Complete, false},
		{Preparing, Complete, true},
		{Preparing, Cancelled, true},
		{Preparing, Received, false},
		{Complete, Cancelled, false},
		{Cancelled, Preparing, false},
		{Received, Received, true},
	}

	for _, tt := range tests {
		got := IsValidTransition(tt.from, tt.to)
		if got != tt.want {
			t.Errorf("IsValidTransition(%q, %q) = %v; want %v", tt.from, tt.to, got, tt.want)
		}
	}
}
