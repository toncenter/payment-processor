package worker

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/toncenter/payment-processor/internal/metrics"
)

// Metrics of the worker. The gauges mirror the status report, so an
// alert and GET /v1/status never disagree.
type Metrics struct {
	pollErrors      prometheus.Counter
	sends           *prometheus.CounterVec
	synced          prometheus.Gauge
	notSynced       *prometheus.GaugeVec
	lag             prometheus.Gauge
	brokenChains    prometheus.Gauge
	sendFailing     prometheus.Gauge
	notInSub        prometheus.Gauge
	issuanceBlocked prometheus.Gauge
	quotaExceeded   prometheus.Gauge
	sendBlocked     prometheus.Gauge
	sendingEnabled  prometheus.Gauge
	statusUpdated   prometheus.Gauge
	hotBalance      prometheus.Gauge
	hotBelowMin     prometheus.Gauge
	uncollected     prometheus.Gauge
	reportErrors    prometheus.Counter
	// lastReasons are the reasons whose gauge is 1 now.
	lastReasons map[string]bool
}

// NewMetrics registers the metrics in reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Namespace: metrics.Namespace, Name: name, Help: help})
	}
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Namespace: metrics.Namespace, Name: name, Help: help})
	}
	m := &Metrics{
		pollErrors: counter("subscription_poll_errors_total", "Failed requests of the subscription resource."),
		sends: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: metrics.Namespace, Name: "sends_total",
			Help: "Messages by kind (sweep, withdrawal) and result (sent, error, expired).",
		}, []string{"kind", "result"}),
		synced: gauge("synced", "1 when is_synced is true."),
		notSynced: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: metrics.Namespace, Name: "not_synced",
			Help: "1 for every current reason of is_synced=false.",
		}, []string{"reason"}),
		lag:             gauge("subscription_lag_blocks", "head minus position of the working subscription, in masterchain blocks."),
		brokenChains:    gauge("broken_chains", "Wallets with a broken transaction chain."),
		sendFailing:     gauge("send_failing_wallets", "Wallets with three or more transfer attempts in a row without effect."),
		notInSub:        gauge("addresses_not_in_subscription", "Addresses not yet added to the working subscription."),
		issuanceBlocked: gauge("issuance_blocked", "1 when new addresses are not issued: the subscription has more addresses than the database, or a start-up check failed."),
		quotaExceeded:   gauge("address_quota_exceeded", "1 when the address quota of the ton-webhooks account is exhausted."),
		sendBlocked:     gauge("sending_blocked", "1 when a start-up check blocks sending."),
		sendingEnabled:  gauge("sending_enabled", "1 when automatic sending is enabled in configuration."),
		statusUpdated:   gauge("status_updated_timestamp_seconds", "Time of the last successful worker status update; zero until the first update."),
		hotBalance:      gauge("hot_wallet_balance_nano", "Balance of the hot wallet at the last check."),
		hotBelowMin:     gauge("hot_wallet_below_min", "1 when the hot wallet balance is below hot_wallet_min_balance."),
		uncollected:     gauge("uncollected_payments_nano", "Sum of payments not swept from deposits yet."),
		reportErrors:    counter("status_errors_total", "Failures to compute the status report."),
		lastReasons:     map[string]bool{},
	}
	reg.MustRegister(m.pollErrors, m.sends, m.synced, m.notSynced, m.lag, m.brokenChains, m.sendFailing,
		m.notInSub, m.issuanceBlocked, m.quotaExceeded, m.sendBlocked, m.hotBalance, m.hotBelowMin,
		m.uncollected, m.reportErrors, m.sendingEnabled, m.statusUpdated)
	return m
}

func boolGauge(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

// observe sets the gauges from the status report. It runs in the worker
// goroutine only.
func (w *Worker) observe(ctx context.Context) {
	r, err := w.Report(ctx)
	if err != nil {
		w.metrics.reportErrors.Inc()
		w.log.Warn("status report failed", "err", err)
		return
	}
	m := w.metrics
	m.synced.Set(boolGauge(r.IsSynced))
	current := map[string]bool{}
	for _, reason := range r.Reasons {
		current[reason] = true
		m.notSynced.WithLabelValues(reason).Set(1)
	}
	for reason := range m.lastReasons {
		if !current[reason] {
			m.notSynced.WithLabelValues(reason).Set(0)
		}
	}
	m.lastReasons = current
	if r.Subscription != nil && r.Subscription.LagBlocks != nil {
		m.lag.Set(float64(*r.Subscription.LagBlocks))
	}
	m.brokenChains.Set(float64(r.BrokenChains.Count))
	m.sendFailing.Set(float64(r.SendFailing.Count))
	m.notInSub.Set(float64(r.Addresses.NotInSubscription))
	m.issuanceBlocked.Set(boolGauge(r.Addresses.IssuanceBlocked))
	m.quotaExceeded.Set(boolGauge(r.Addresses.QuotaExceeded))
	m.sendBlocked.Set(boolGauge(r.Sending.Blocked != ""))
	m.sendingEnabled.Set(boolGauge(r.Sending.Enabled))
	m.statusUpdated.Set(float64(w.now().Unix()))
	if !r.IsSynced && !sameReasons(w.loggedReasons, r.Reasons) {
		w.log.Warn("not synced", "reasons", r.Reasons)
	}
	w.loggedReasons = r.Reasons
}

func sameReasons(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// observeUncollected sets the sum of payments that are still on deposits.
func (w *Worker) observeUncollected(ctx context.Context) {
	var sum float64
	err := w.db.QueryRow(ctx, `select coalesce(sum(p.amount), 0)::float8
		from payments p join wallets w on w.address = p.deposit_address
		where p.lt > w.deleted_lt`).Scan(&sum)
	if err != nil {
		w.log.Warn("uncollected payments not counted", "err", err)
		return
	}
	w.metrics.uncollected.Set(sum)
}
