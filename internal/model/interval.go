package model

import (
	"context"

	"github.com/Luk13Mad/cadts/internal/data"
)

// ResidualScales returns the homoscedastic measurement scale for each result.
type IntervalProvider interface {
	MeanProvider
	SampleObserved(context.Context, FitHandle, data.Batch, uint64) (data.Batch, error)
	ResidualScales(context.Context, FitHandle) (map[string]float64, error)
}

type IntervalTransport interface {
	MeanTransport
	SampleObserved(context.Context, Caller, FitHandle, data.Batch, uint64) (data.Batch, error)
	ResidualScales(context.Context, Caller, FitHandle) (map[string]float64, error)
}

type callerIntervals struct {
	MeanProvider
	caller    Caller
	transport IntervalTransport
}

func IntervalsForCaller(caller Caller, transport IntervalTransport) (IntervalProvider, error) {
	mean, err := ForCaller(caller, transport)
	if err != nil {
		return nil, err
	}
	return callerIntervals{mean, caller, transport}, nil
}

func (p callerIntervals) SampleObserved(ctx context.Context, fit FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	if err := fit.Validate(); err != nil {
		return data.Batch{}, err
	}
	return p.transport.SampleObserved(ctx, p.caller, fit, inputs, seed)
}

func (p callerIntervals) ResidualScales(ctx context.Context, fit FitHandle) (map[string]float64, error) {
	if err := fit.Validate(); err != nil {
		return nil, err
	}
	return p.transport.ResidualScales(ctx, p.caller, fit)
}
