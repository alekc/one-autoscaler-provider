package provider

import "github.com/prometheus/client_golang/prometheus"

// Metrics holds the server's Prometheus collectors.
type Metrics struct {
	Target              prometheus.Gauge
	Members             prometheus.Gauge
	Queued              prometheus.Gauge
	ForeignVMs          prometheus.Gauge
	OrphanLeases        prometheus.Gauge
	FailedVMs           prometheus.Gauge
	Placeholders        prometheus.Gauge
	LastRefresh         prometheus.Gauge
	RefreshErrors       prometheus.Counter
	LeaseErrors         prometheus.Counter
	PlaceholderExpiries prometheus.Counter
	BootstrapMinted     prometheus.Counter
	BootstrapErrors     prometheus.Counter
	Allocations         *prometheus.CounterVec
	Terminations        *prometheus.CounterVec
	ConfigPushes        *prometheus.CounterVec
	ConfigPushPending   prometheus.Gauge
}

// NewMetrics creates the collectors and registers them when reg is not nil.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	g := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
	}
	c := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	}
	m := &Metrics{
		Target:  g("one_autoscaler_target_size", "Target size of the node group."),
		Members: g("one_autoscaler_member_vms", "VMs in the node group."),
		Queued:  g("one_autoscaler_pending_requests", "Accepted VM requests not yet allocated."),
		ForeignVMs: g("one_autoscaler_foreign_vms",
			"VMs of the connected user without the name prefix (never touched)."),
		OrphanLeases: g("one_autoscaler_orphan_leases",
			"Used reservation leases minus member VMs (approximate)."),
		FailedVMs: g("one_autoscaler_failed_vms",
			"Member VMs in a failure state (old ones are reported running)."),
		Placeholders: g("one_autoscaler_failed_provisions",
			"Failed provisions still counted in the target size."),
		LastRefresh: g("one_autoscaler_last_refresh_timestamp_seconds",
			"Unix time of the last successful OpenNebula listing."),
		RefreshErrors: c("one_autoscaler_refresh_errors_total",
			"Failed OpenNebula listings."),
		LeaseErrors: c("one_autoscaler_lease_errors_total",
			"Failed reservation lease lookups."),
		PlaceholderExpiries: c("one_autoscaler_failed_provisions_expired_total",
			"Failed provisions dropped by the safety expiry."),
		BootstrapMinted: c("one_autoscaler_bootstrap_tokens_minted_total",
			"Bootstrap tokens minted for new VMs."),
		BootstrapErrors: c("one_autoscaler_bootstrap_token_errors_total",
			"Failed bootstrap token mints."),
		Allocations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "one_autoscaler_allocations_total",
			Help: "VM allocations by result."}, []string{"result"}),
		Terminations: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "one_autoscaler_terminations_total",
			Help: "VM terminations by result."}, []string{"result"}),
		ConfigPushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "one_autoscaler_config_pushes_total",
			Help: "Worker config push attempts by result: ok, not_ready, " +
				"configured, error, timeout."}, []string{"result"}),
		ConfigPushPending: g("one_autoscaler_config_push_pending",
			"Running member VMs that have no Node and no worker config yet."),
	}
	if reg != nil {
		reg.MustRegister(m.Target, m.Members, m.Queued, m.ForeignVMs,
			m.OrphanLeases, m.FailedVMs, m.Placeholders, m.LastRefresh,
			m.RefreshErrors, m.LeaseErrors, m.PlaceholderExpiries,
			m.BootstrapMinted, m.BootstrapErrors,
			m.Allocations, m.Terminations, m.ConfigPushes, m.ConfigPushPending)
	}
	return m
}
