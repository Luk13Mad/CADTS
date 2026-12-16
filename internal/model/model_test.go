package model

import (
	"context"
	"testing"

	"github.com/Luk13Mad/cadts/internal/data"
)

type spyTransport struct {
	lastCaller Caller
	calls      int
}

func (s *spyTransport) Mean(_ context.Context, c Caller, _ FitHandle, x data.Batch) (data.Batch, error) {
	s.lastCaller = c
	s.calls++
	return x, nil
}

func (s *spyTransport) Fit(_ context.Context, c Caller, req FitRequest) (FitHandle, error) {
	s.lastCaller = c
	s.calls++
	return FitHandle{ConnectionID: req.Recipe.ConnectionID, ID: "fit-1"}, nil
}

func (s *spyTransport) SampleObserved(_ context.Context, c Caller, _ FitHandle, x data.Batch, _ uint64) (data.Batch, error) {
	s.lastCaller = c
	s.calls++
	return x, nil
}

func (s *spyTransport) ResidualScales(_ context.Context, c Caller, _ FitHandle) (map[string]float64, error) {
	s.lastCaller = c
	s.calls++
	return map[string]float64{"y": 1}, nil
}

func TestCallerAdaptersValidateInputsAndInjectCaller(t *testing.T) {
	spy := &spyTransport{}
	if _, err := ForCaller(Caller{ProjectID: " ", UserID: "u"}, spy); err == nil {
		t.Fatal("expected error for blank ProjectID")
	}
	if _, err := ForCaller(Caller{ProjectID: "p", UserID: ""}, spy); err == nil {
		t.Fatal("expected error for blank UserID")
	}
	if _, err := ForCaller(Caller{ProjectID: "p", UserID: "u"}, nil); err == nil {
		t.Fatal("expected error for nil transport")
	}

	caller := Caller{ProjectID: "proj-1", UserID: "user-1"}
	trainer, err := TrainingForCaller(caller, spy)
	if err != nil {
		t.Fatal(err)
	}
	intervals, err := IntervalsForCaller(caller, spy)
	if err != nil {
		t.Fatal(err)
	}

	// Invalid handle or empty connection must fail before reaching transport.
	if _, err := trainer.Fit(t.Context(), FitRequest{}); err == nil {
		t.Fatal("expected error for missing recipe connection")
	}
	if _, err := trainer.Mean(t.Context(), FitHandle{ConnectionID: "c", ID: " "}, data.Batch{}); err == nil {
		t.Fatal("expected error for blank fit ID")
	}
	if _, err := trainer.SampleObserved(t.Context(), FitHandle{}, data.Batch{}, 1); err == nil {
		t.Fatal("expected error for invalid handle in SampleObserved")
	}
	if _, err := intervals.ResidualScales(t.Context(), FitHandle{}); err == nil {
		t.Fatal("expected error for invalid handle in ResidualScales")
	}
	if spy.calls != 0 {
		t.Fatalf("transport called despite invalid inputs: %d", spy.calls)
	}

	handle, err := trainer.Fit(t.Context(), FitRequest{Recipe: Recipe{ConnectionID: "conn"}})
	if err != nil || handle.ID != "fit-1" || spy.lastCaller != caller {
		t.Fatalf("Fit = %+v, %v, caller=%+v", handle, err, spy.lastCaller)
	}
	if _, err := intervals.ResidualScales(t.Context(), handle); err != nil || spy.lastCaller != caller {
		t.Fatalf("ResidualScales failed: %v", err)
	}
	if _, err := intervals.SampleObserved(t.Context(), handle, data.Batch{}, 7); err != nil {
		t.Fatalf("SampleObserved failed: %v", err)
	}
	if spy.calls != 3 {
		t.Fatalf("expected 3 transport calls, got %d", spy.calls)
	}
}
