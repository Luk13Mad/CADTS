package execution

import (
	"context"
	"errors"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/process"
)

type stubEngine struct{ called bool }

func (s *stubEngine) ReviewTraining(context.Context, process.CompiledPlan, TrainingRequest, Operations) ([]EdgeAlignment, error) {
	s.called = true
	return nil, nil
}
func (s *stubEngine) Train(context.Context, process.CompiledPlan, TrainingRequest, TrainOptions) (Manifest, error) {
	s.called = true
	return Manifest{}, nil
}
func (s *stubEngine) PredictInterval(context.Context, Manifest, data.Batch, []process.PortRef, IntervalOptions) (IntervalPrediction, error) {
	s.called = true
	return IntervalPrediction{}, nil
}

func TestDefaultEngineRegistrationAndFallback(t *testing.T) {
	prev := defaultEngine
	defer RegisterDefaultEngine(prev)

	RegisterDefaultEngine(nil)
	if HasDefaultEngine() {
		t.Fatal("expected HasDefaultEngine() == false when unregistered")
	}
	eng := DefaultEngine()
	if _, err := eng.ReviewTraining(t.Context(), process.CompiledPlan{}, TrainingRequest{}, nil); !errors.Is(err, ErrEngineUnavailable) {
		t.Fatalf("ReviewTraining: got %v, want ErrEngineUnavailable", err)
	}
	if _, err := eng.Train(t.Context(), process.CompiledPlan{}, TrainingRequest{}, TrainOptions{}); !errors.Is(err, ErrEngineUnavailable) {
		t.Fatalf("Train: got %v, want ErrEngineUnavailable", err)
	}
	if _, err := eng.PredictInterval(t.Context(), Manifest{}, data.Batch{}, nil, IntervalOptions{}); !errors.Is(err, ErrEngineUnavailable) {
		t.Fatalf("PredictInterval: got %v, want ErrEngineUnavailable", err)
	}

	stub := &stubEngine{}
	RegisterDefaultEngine(stub)
	if !HasDefaultEngine() {
		t.Fatal("expected HasDefaultEngine() == true after registration")
	}
	if _, err := DefaultEngine().ReviewTraining(t.Context(), process.CompiledPlan{}, TrainingRequest{}, nil); err != nil || !stub.called {
		t.Fatalf("registered engine not invoked: err=%v called=%v", err, stub.called)
	}
}
