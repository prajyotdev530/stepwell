package engine

import (
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus"
)

type metrics struct {
	registry *prometheus.Registry
	delay    *prometheus.HistogramVec
	step     *prometheus.HistogramVec
	retries  prometheus.Counter
	expired  *prometheus.CounterVec
}

func newMetrics() metrics {
	m := metrics{
		registry: prometheus.NewRegistry(),
		delay: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "stepwell_queue_delay_seconds",
			Help: "Time from a task being ready to a worker claiming it.", Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, []string{"kind"}),
		step: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "stepwell_step_seconds",
			Help: "Time from claiming a step to saving its result.", Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, []string{"step"}),
		retries: prometheus.NewCounter(prometheus.CounterOpts{Name: "stepwell_step_retries_total",
			Help: "Failed attempts that will be tried again."}),
		expired: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "stepwell_expired_leases_total",
			Help: "Claims that ran out before the worker reported."}, []string{"kind"}),
	}
	for _, kind := range []string{"workflow", "step"} { // so that each starts at zero instead of missing
		m.delay.WithLabelValues(kind)
		m.expired.WithLabelValues(kind)
	}
	m.registry.MustRegister(m.delay, m.step, m.retries, m.expired)
	return m
}

func (m metrics) claimed(kind string, ready, claimed pgtype.Timestamptz, expired bool) {
	m.delay.WithLabelValues(kind).Observe(claimed.Time.Sub(ready.Time).Seconds())
	if expired {
		m.expired.WithLabelValues(kind).Inc()
	}
}

func (e *Engine) Metrics() *prometheus.Registry { return e.met.registry }
