package webhook

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/toncenter/payment-processor/internal/metrics"
)

// Metrics of the receiver and the ledger.
type Metrics struct {
	batches      *prometheus.CounterVec
	duration     prometheus.Histogram
	skipped      *prometheus.CounterVec
	transactions *prometheus.CounterVec
	payments     prometheus.Counter
	anomalies    prometheus.Counter
	lastAnomaly  prometheus.Gauge
	chainBreaks  prometheus.Counter
}

// NewMetrics registers the metrics in reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		batches: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "webhook_deliveries_total",
			Help: "Webhook deliveries by result: applied, test, unauthorized, envelope_skipped, error, too_large, read_error, busy.",
		}, []string{"result"}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: metrics.Namespace, Name: "webhook_delivery_seconds",
			Help:    "Time to process one webhook delivery; ton-webhooks times out after 15 s.",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 15},
		}),
		skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "webhook_skipped_events_total",
			Help: "Events acknowledged without being applied, by reason.",
		}, []string{"reason"}),
		transactions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "ledger_transactions_total",
			Help: "Applied transactions by wallet role and kind.",
		}, []string{"wallet", "kind"}),
		payments: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "ledger_payments_recorded_total",
			Help: "New payments written to the feed.",
		}),
		anomalies: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "ledger_anomalies_total",
			Help: "Anomalous transactions, including transfers outside the configured deposit-to-hot and hot-to-cold paths.",
		}),
		chainBreaks: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "ledger_chain_breaks_total",
			Help: "Transactions that broke the chain of a wallet.",
		}),
		lastAnomaly: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Name: "ledger_last_anomaly_timestamp_seconds",
			Help: "Time of the last anomalous transaction, including one before the first scrape; zero if none.",
		}),
	}
	reg.MustRegister(m.batches, m.duration, m.skipped, m.transactions, m.payments, m.anomalies, m.lastAnomaly, m.chainBreaks)
	for _, result := range []string{"applied", "test", "unauthorized", "envelope_skipped", "error", "too_large", "read_error", "busy"} {
		m.batches.WithLabelValues(result)
	}
	return m
}
