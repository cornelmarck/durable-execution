// The JSON tags are the stored format: changing them breaks existing rows.
package dbtypes

// RetryStrategy is the format of tasks.retry_strategy.
type RetryStrategy struct {
	Kind        string   `json:"kind"`
	BaseSeconds float64  `json:"base_seconds"`
	Factor      *float64 `json:"factor,omitempty"`
	MaxSeconds  *float64 `json:"max_seconds,omitempty"`
}

// StringMap is the format of tasks.headers and workflow_runs.tags.
type StringMap map[string]string
