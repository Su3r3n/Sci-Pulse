// Package metrics defines the loadgen Prometheus metrics (§5.6).
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics holds the load generator gauges and counters.
type Metrics struct {
	OfferedRate  prometheus.Gauge
	AchievedRate prometheus.Gauge
	// ProduceErrors counts events that failed to be encoded or acknowledged by the broker.
	ProduceErrors prometheus.Counter
	// Sent counts events acknowledged by the broker (used by chaos: sent vs stored).
	Sent prometheus.Counter
}

// New registers the loadgen metrics on reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		OfferedRate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "loadgen_offered_rate",
			Help: "Events per second scheduled for production during the last second.",
		}),
		AchievedRate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "loadgen_achieved_rate",
			Help: "Events per second acknowledged by Kafka during the last second.",
		}),
		ProduceErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loadgen_produce_errors_total",
			Help: "Synthetic events that failed to encode or to be acknowledged by the broker.",
		}),
		Sent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "loadgen_sent_total",
			Help: "Synthetic events acknowledged by the broker.",
		}),
	}
	reg.MustRegister(m.OfferedRate, m.AchievedRate, m.ProduceErrors, m.Sent)
	return m
}
