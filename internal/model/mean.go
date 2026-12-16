package model

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Luk13Mad/cadts/internal/data"
)

var (
	ErrNotFound     = errors.New("fit handle not found")
	ErrConflict     = errors.New("fit request conflict")
	ErrInvalidInput = errors.New("invalid model input")
)

// Binding identifies one invocation even when the same recipe is used elsewhere.
type Binding struct {
	Stage string `json:"Stage"`
	Model string `json:"Model"`
}

type FitHandle struct {
	ConnectionID string `json:"ConnectionID"`
	ID           string `json:"ID"`
}

func (h FitHandle) Validate() error {
	if strings.TrimSpace(h.ID) == "" || strings.TrimSpace(h.ConnectionID) == "" {
		return fmt.Errorf("fit handle and provider connection are required")
	}
	return nil
}

type MeanProvider interface {
	Mean(ctx context.Context, fit FitHandle, inputs data.Batch) (data.Batch, error)
}

// Caller is the verified identity supplied by the application boundary.
type Caller struct {
	ProjectID string `json:"ProjectID"`
	UserID    string `json:"UserID"`
}

// MeanTransport carries the caller and the pinned fit connection to the adapter
// that will resolve delegated credentials and dispatch the provider request.
type MeanTransport interface {
	Mean(ctx context.Context, caller Caller, fit FitHandle, inputs data.Batch) (data.Batch, error)
}

type callerProvider struct {
	caller    Caller
	transport MeanTransport
}

func ForCaller(caller Caller, transport MeanTransport) (MeanProvider, error) {
	if strings.TrimSpace(caller.ProjectID) == "" || strings.TrimSpace(caller.UserID) == "" || transport == nil {
		return nil, fmt.Errorf("caller project, user and transport are required")
	}
	return callerProvider{caller: caller, transport: transport}, nil
}

func (p callerProvider) Mean(ctx context.Context, fit FitHandle, inputs data.Batch) (data.Batch, error) {
	if err := fit.Validate(); err != nil {
		return data.Batch{}, err
	}
	return p.transport.Mean(ctx, p.caller, fit, inputs)
}
