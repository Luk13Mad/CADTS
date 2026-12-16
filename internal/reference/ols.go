package reference

import (
	"fmt"
	"math"

	"github.com/Luk13Mad/cadts/internal/data"
)

type response struct {
	Name  string    `json:"Name"`
	Unit  string    `json:"Unit"`
	Beta  []float64 `json:"Beta"`
	Scale float64   `json:"Scale"`
}

type artifact struct {
	RequestDigest string     `json:"RequestDigest"`
	Arguments     []string   `json:"Arguments"`
	Quadratic     bool       `json:"Quadratic"`
	Center        []float64  `json:"Center,omitempty"`
	Scale         []float64  `json:"Scale,omitempty"`
	Responses     []response `json:"Responses"`
}

func standardize(inputs data.Batch) (center, scale []float64, err error) {
	n := float64(len(inputs.IDs))
	center = make([]float64, len(inputs.Columns))
	scale = make([]float64, len(inputs.Columns))
	for j, column := range inputs.Columns {
		var sum float64
		for _, value := range column.Values {
			sum += value
		}
		mean := sum / n
		var ss float64
		for _, value := range column.Values {
			d := value - mean
			ss += d * d
		}
		sd := math.Sqrt(ss / n)
		if !(sd > 1e-12*max(math.Abs(mean), 1)) || math.IsInf(sd, 0) {
			return nil, nil, fmt.Errorf("design is rank deficient or ill-conditioned at term %d", j+1)
		}
		center[j] = mean
		scale[j] = sd
	}
	return center, scale, nil
}

func design(inputs data.Batch, quadratic bool, center, scale []float64) [][]float64 {
	columns := make([][]float64, 1, 1+len(inputs.Columns)+1)
	columns[0] = make([]float64, len(inputs.IDs))
	for i := range inputs.IDs {
		columns[0][i] = 1
	}
	for j, column := range inputs.Columns {
		if len(center) == len(inputs.Columns) && len(scale) == len(inputs.Columns) {
			standardized := make([]float64, len(inputs.IDs))
			c, s := center[j], scale[j]
			for i, value := range column.Values {
				standardized[i] = (value - c) / s
			}
			columns = append(columns, standardized)
		} else {
			columns = append(columns, column.Values)
		}
	}
	if quadratic {
		base := columns[1]
		squared := make([]float64, len(inputs.IDs))
		for i, value := range base {
			squared[i] = value * value
		}
		columns = append(columns, squared)
	}
	return columns
}

// fitOLS standardizes predictors, runs a reorthogonalized QR decomposition,
// and reuses it for every result.
func fitOLS(inputs, observations data.Batch, quadratic bool) (center, scale []float64, results []response, err error) {
	center, scale, err = standardize(inputs)
	if err != nil {
		return nil, nil, nil, err
	}
	x := design(inputs, quadratic, center, scale)
	n, p := len(inputs.IDs), len(x)
	if n <= p {
		return nil, nil, nil, fmt.Errorf("fit needs more than %d rows for positive residual degrees of freedom", p)
	}
	q := make([][]float64, p)
	r := make([][]float64, p)
	for j := range r {
		r[j] = make([]float64, p)
	}
	for j, column := range x {
		v := append([]float64(nil), column...)
		norm := math.Sqrt(dot(column, column))
		for range 2 {
			for k := 0; k < j; k++ {
				projection := dot(q[k], v)
				r[k][j] += projection
				for i := range v {
					v[i] -= projection * q[k][i]
				}
			}
		}
		r[j][j] = math.Sqrt(dot(v, v))
		if !(r[j][j] > 1e-12*norm) || math.IsInf(r[j][j], 0) {
			return nil, nil, nil, fmt.Errorf("design is rank deficient or ill-conditioned at term %d", j)
		}
		for i := range v {
			v[i] /= r[j][j]
		}
		q[j] = v
	}

	results = make([]response, 0, len(observations.Columns))
	for _, column := range observations.Columns {
		beta := make([]float64, p)
		for j := p - 1; j >= 0; j-- {
			value := dot(q[j], column.Values)
			for k := j + 1; k < p; k++ {
				value -= r[j][k] * beta[k]
			}
			beta[j] = value / r[j][j]
		}
		var rss float64
		for i, observed := range column.Values {
			residual := observed - fitted(x, beta, i)
			rss += residual * residual
		}
		resScale := math.Sqrt(rss / float64(n-p))
		if math.IsNaN(resScale) || math.IsInf(resScale, 0) {
			return nil, nil, nil, fmt.Errorf("non-finite scale for result %q", column.Name)
		}
		results = append(results, response{column.Name, column.Unit, beta, resScale})
	}
	return center, scale, results, nil
}

func dot(a, b []float64) float64 {
	var total float64
	for i := range a {
		total += a[i] * b[i]
	}
	return total
}

func fitted(columns [][]float64, beta []float64, row int) float64 {
	var total float64
	for j, column := range columns {
		total += column[row] * beta[j]
	}
	return total
}
