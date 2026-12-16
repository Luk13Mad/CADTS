package reference

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"

	"github.com/Luk13Mad/cadts/internal/data"
	"github.com/Luk13Mad/cadts/internal/model"
	"github.com/Luk13Mad/cadts/internal/process"
)

// Provider serves Gaussian OLS recipes. Joint results use independent residual
// errors conditional on the predictors. Store shares fitted artifacts across
// replicas; Directory enables durable local disk artifacts.
type Provider struct {
	Directory string
	Store     ArtifactStore
	memory    *sync.Map
}

func NewMemoryProvider() Provider { return Provider{memory: new(sync.Map)} }

const Version = "1.0.0"

var referenceModels = map[string]process.Descriptor{
	"linear/v1":                {Version: Version, Arguments: []string{"x"}, Results: []string{"y"}},
	"quadratic/v1":             {Version: Version, Arguments: []string{"x"}, Results: []string{"y"}},
	"linear-2/v1":              {Version: Version, Arguments: []string{"x1", "x2"}, Results: []string{"y"}},
	"linear-3/v1":              {Version: Version, Arguments: []string{"x1", "x2", "x3"}, Results: []string{"y"}},
	"linear-2x2/v1":            {Version: Version, Arguments: []string{"x1", "x2"}, Results: []string{"y1", "y2"}},
	"linear-3x2/v1":            {Version: Version, Arguments: []string{"x1", "x2", "x3"}, Results: []string{"y1", "y2"}},
	"membrane-performance/v1":  {Version: Version, Arguments: []string{"mass_in", "pressure"}, Results: []string{"product_mass_out", "volume"}},
	"polishing-performance/v1": {Version: Version, Arguments: []string{"concentration", "ph"}, Results: []string{"mass_out"}},
}

func Catalog() process.CatalogSnapshot {
	models := make(map[string]process.Descriptor, len(referenceModels))
	for name, desc := range referenceModels {
		models[name] = process.Descriptor{
			Version:   desc.Version,
			Arguments: append([]string(nil), desc.Arguments...),
			Results:   append([]string(nil), desc.Results...),
		}
	}
	return process.CatalogSnapshot{
		Models: models,
		Operations: map[string]process.Descriptor{
			"identity/v1":         {Version: Version, Arguments: []string{"v"}, Results: []string{"v"}},
			"mass_over_volume/v1": {Version: Version, Arguments: []string{"mass", "volume"}, Results: []string{"concentration"}},
			"sum/v1":              {Version: Version, Arguments: []string{"a", "b"}, Results: []string{"total"}},
		},
	}
}

func (p Provider) Fit(ctx context.Context, caller model.Caller, req model.FitRequest) (model.FitHandle, error) {
	if err := ctx.Err(); err != nil {
		return model.FitHandle{}, err
	}
	descriptor, ok := referenceModels[req.Recipe.Reference]
	if !ok || req.Recipe.Version != descriptor.Version || req.RequestID == "" || req.Recipe.ConnectionID == "" {
		return model.FitHandle{}, fmt.Errorf("%w: unknown recipe, version or missing fit identity", model.ErrInvalidInput)
	}
	encoded, err := json.Marshal(req)
	if err != nil {
		return model.FitHandle{}, err
	}
	key, _ := json.Marshal([]string{caller.ProjectID, req.Recipe.ConnectionID, req.RequestID})
	handle := model.FitHandle{ConnectionID: req.Recipe.ConnectionID, ID: hash(key)}
	digest := hash(encoded)
	if existing, err := p.read(ctx, caller, handle); err == nil {
		if existing.RequestDigest != digest {
			return model.FitHandle{}, fmt.Errorf("%w: fit request ID already used with different inputs", model.ErrConflict)
		}
		return handle, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return model.FitHandle{}, err
	}
	x, err := req.Inputs.Match(req.Inputs.IDs, descriptor.Arguments)
	if err != nil {
		return model.FitHandle{}, fmt.Errorf("%w: inputs: %v", model.ErrInvalidInput, err)
	}
	y, err := req.Observations.Match(x.IDs, descriptor.Results)
	if err != nil {
		return model.FitHandle{}, fmt.Errorf("%w: observations: %v", model.ErrInvalidInput, err)
	}
	quadratic := req.Recipe.Reference == "quadratic/v1"
	center, scale, responses, err := fitOLS(x, y, quadratic)
	if err != nil {
		return model.FitHandle{}, fmt.Errorf("%w: %v", model.ErrInvalidInput, err)
	}
	fit := artifact{digest, descriptor.Arguments, quadratic, center, scale, responses}
	if err := p.write(ctx, caller, handle, fit); err != nil {
		return model.FitHandle{}, err
	}
	return handle, nil
}

func (p Provider) Mean(ctx context.Context, caller model.Caller, handle model.FitHandle, inputs data.Batch) (data.Batch, error) {
	return p.evaluate(ctx, caller, handle, inputs, nil)
}

func (p Provider) SampleObserved(ctx context.Context, caller model.Caller, handle model.FitHandle, inputs data.Batch, seed uint64) (data.Batch, error) {
	return p.evaluate(ctx, caller, handle, inputs, &seed)
}

func (p Provider) evaluate(ctx context.Context, caller model.Caller, handle model.FitHandle, inputs data.Batch, seed *uint64) (data.Batch, error) {
	fit, err := p.read(ctx, caller, handle)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return data.Batch{}, fmt.Errorf("%w: %s", model.ErrNotFound, handle.ID)
		}
		return data.Batch{}, err
	}
	inputs, err = inputs.Match(inputs.IDs, fit.Arguments)
	if err != nil {
		return data.Batch{}, fmt.Errorf("%w: %v", model.ErrInvalidInput, err)
	}
	x := design(inputs, fit.Quadratic, fit.Center, fit.Scale)
	result := data.Batch{IDs: inputs.IDs}
	for _, response := range fit.Responses {
		column := data.Column{Name: response.Name, Unit: response.Unit, Values: make([]float64, len(inputs.IDs))}
		for row, id := range inputs.IDs {
			if err := ctx.Err(); err != nil {
				return data.Batch{}, err
			}
			value := fitted(x, response.Beta, row)
			if seed != nil {
				key, _ := json.Marshal([]any{*seed, id, response.Name})
				digest := sha256.Sum256(key)
				rng := rand.New(rand.NewPCG(binary.BigEndian.Uint64(digest[:8]), binary.BigEndian.Uint64(digest[8:16])))
				value += response.Scale * rng.NormFloat64()
			}
			column.Values[row] = value
		}
		result.Columns = append(result.Columns, column)
	}
	return result, result.Validate()
}

func (p Provider) ResidualScales(ctx context.Context, caller model.Caller, handle model.FitHandle) (map[string]float64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fit, err := p.read(ctx, caller, handle)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", model.ErrNotFound, handle.ID)
		}
		return nil, err
	}
	scales := make(map[string]float64, len(fit.Responses))
	for _, response := range fit.Responses {
		scales[response.Name] = response.Scale
	}
	return scales, nil
}

func hash(value []byte) string {
	digest := sha256.Sum256(value)
	return hex.EncodeToString(digest[:])
}

func (p Provider) artifactKey(caller model.Caller, handle model.FitHandle) (string, error) {
	if caller.ProjectID == "" || caller.UserID == "" || (p.Directory == "" && p.Store == nil && p.memory == nil) {
		return "", fmt.Errorf("%w: provider requires caller identity and an artifact store", model.ErrInvalidInput)
	}
	if err := handle.Validate(); err != nil {
		return "", fmt.Errorf("%w: %v", model.ErrInvalidInput, err)
	}
	key, _ := json.Marshal([]string{caller.ProjectID, handle.ConnectionID, handle.ID})
	return hash(key) + ".json", nil
}

func (p Provider) read(ctx context.Context, caller model.Caller, handle model.FitHandle) (artifact, error) {
	name, err := p.artifactKey(caller, handle)
	if err != nil {
		return artifact{}, err
	}
	if p.Store != nil {
		encoded, err := p.Store.Get(ctx, name)
		if err != nil {
			return artifact{}, err
		}
		var fit artifact
		if err := json.Unmarshal(encoded, &fit); err != nil {
			return artifact{}, err
		}
		return fit, nil
	}
	path := filepath.Join(p.Directory, name)
	if p.memory != nil {
		if value, ok := p.memory.Load(path); ok {
			return value.(artifact), nil
		}
		return artifact{}, fs.ErrNotExist
	}
	encoded, err := os.ReadFile(path)
	if err != nil {
		return artifact{}, err
	}
	var fit artifact
	if err := json.Unmarshal(encoded, &fit); err != nil {
		return artifact{}, err
	}
	return fit, nil
}

func (p Provider) write(ctx context.Context, caller model.Caller, handle model.FitHandle, fit artifact) error {
	name, err := p.artifactKey(caller, handle)
	if err != nil {
		return err
	}
	if p.Store != nil {
		encoded, err := json.Marshal(fit)
		if err != nil {
			return err
		}
		existingRaw, inserted, err := p.Store.PutIfAbsent(ctx, name, encoded)
		if err != nil {
			return err
		}
		if !inserted {
			var existing artifact
			if err := json.Unmarshal(existingRaw, &existing); err != nil {
				return err
			}
			if existing.RequestDigest != fit.RequestDigest {
				return fmt.Errorf("%w: fit request ID already used with different inputs", model.ErrConflict)
			}
		}
		return nil
	}
	path := filepath.Join(p.Directory, name)
	if p.memory != nil {
		value, loaded := p.memory.LoadOrStore(path, fit)
		if loaded && value.(artifact).RequestDigest != fit.RequestDigest {
			return fmt.Errorf("%w: fit request ID already used with different inputs", model.ErrConflict)
		}
		return nil
	}
	if err := os.MkdirAll(p.Directory, 0700); err != nil {
		return err
	}
	staging, err := os.CreateTemp(p.Directory, ".fit-")
	if err != nil {
		return err
	}
	defer os.Remove(staging.Name())
	err = json.NewEncoder(staging).Encode(fit)
	if err == nil {
		err = staging.Sync()
	}
	if closeErr := staging.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Link(staging.Name(), path); err != nil {
		if !errors.Is(err, fs.ErrExist) {
			return err
		}
		existing, err := p.read(ctx, caller, handle)
		if err != nil {
			return err
		}
		if existing.RequestDigest != fit.RequestDigest {
			return fmt.Errorf("%w: fit request ID already used with different inputs", model.ErrConflict)
		}
	}
	return nil
}
