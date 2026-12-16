package model

import (
	"context"
	"fmt"

	"github.com/Luk13Mad/cadts/internal/data"
)

type Recipe struct {
	ConnectionID string `json:"ConnectionID"`
	Reference    string `json:"Reference"`
	Version      string `json:"Version"`
}

type FitRequest struct {
	Recipe       Recipe     `json:"Recipe"`
	Inputs       data.Batch `json:"Inputs"`
	Observations data.Batch `json:"Observations"`
	Seed         uint64     `json:"Seed"`
	RequestID    string     `json:"RequestID"`
}

type TrainingProvider interface {
	MeanProvider
	Fit(context.Context, FitRequest) (FitHandle, error)
	// SampleObserved draws joint responses at the supplied design from the
	// fitted measurement-error model, holding the fitted parameters fixed.
	SampleObserved(context.Context, FitHandle, data.Batch, uint64) (data.Batch, error)
}

type TrainingTransport interface {
	MeanTransport
	Fit(context.Context, Caller, FitRequest) (FitHandle, error)
	SampleObserved(context.Context, Caller, FitHandle, data.Batch, uint64) (data.Batch, error)
}

type callerTrainer struct {
	MeanProvider
	caller    Caller
	transport TrainingTransport
}

func TrainingForCaller(caller Caller, transport TrainingTransport) (TrainingProvider, error) {
	mean, err := ForCaller(caller, transport)
	if err != nil {
		return nil, err
	}
	return callerTrainer{MeanProvider: mean, caller: caller, transport: transport}, nil
}

func (p callerTrainer) Fit(ctx context.Context, request FitRequest) (FitHandle, error) {
	if request.Recipe.ConnectionID == "" {
		return FitHandle{}, fmt.Errorf("provider connection is required")
	}
	return p.transport.Fit(ctx, p.caller, request)
}

func (p callerTrainer) SampleObserved(ctx context.Context, fit FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	if err := fit.Validate(); err != nil {
		return data.Batch{}, err
	}
	return p.transport.SampleObserved(ctx, p.caller, fit, inputs, seed)
}
