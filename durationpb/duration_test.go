package durationpb

import (
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		d       time.Duration
		seconds int64
		nanos   int32
	}{
		{0, 0, 0},
		{24 * time.Hour, 86400, 0},
		{1500 * time.Millisecond, 1, 5e8},
		{-1500 * time.Millisecond, -1, -5e8},
		{time.Nanosecond, 0, 1},
	} {
		got := New(tc.d)
		if got.Seconds != tc.seconds || got.Nanos != tc.nanos || got.AsDuration() != tc.d {
			t.Errorf("New(%s) = %+v, AsDuration %s", tc.d, got, got.AsDuration())
		}
	}
	var nilDur *Duration
	if nilDur.AsDuration() != 0 || nilDur.GetSeconds() != 0 || nilDur.GetNanos() != 0 {
		t.Error("nil Duration is not zero")
	}
}
