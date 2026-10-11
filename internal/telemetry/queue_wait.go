package telemetry

import "math"

func (m *Metrics) ObserveAssignmentQueueWait(seconds float64, retry bool) {
	// Reject invalid observations rather than poisoning histogram sums. Kind is
	// derived from attempt generation, so identifiers cannot become labels.
	if seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return
	}
	kind := "initial"
	if retry {
		kind = "retry"
	}
	m.queueWait.WithLabelValues(kind).Observe(seconds)
}
