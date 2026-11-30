package durationpb

import "time"

type Duration struct {
	Seconds int64
	Nanos   int32
}

func New(d time.Duration) *Duration {
	nanos := d.Nanoseconds()
	return &Duration{Seconds: nanos / 1e9, Nanos: int32(nanos % 1e9)}
}

func (x *Duration) AsDuration() time.Duration {
	if x == nil {
		return 0
	}
	return time.Duration(x.Seconds)*time.Second + time.Duration(x.Nanos)
}

func (x *Duration) GetSeconds() int64 {
	if x == nil {
		return 0
	}
	return x.Seconds
}

func (x *Duration) GetNanos() int32 {
	if x == nil {
		return 0
	}
	return x.Nanos
}
