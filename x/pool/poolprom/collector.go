package poolprom

import (
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tarantool/go-tarantool/v3/x/pool"
)

const (
	// DefaultNamespace is the default namespace of the metrics.
	DefaultNamespace = "tarantool"
	// DefaultSubsystem is the default subsystem of the metrics.
	DefaultSubsystem = "pool"
)

// healths are the reported values of the health label.
var healths = []pool.Health{
	pool.HealthConnecting,
	pool.HealthReady,
	pool.HealthDown,
	pool.HealthParked,
}

// roles are the reported values of the role label.
var roles = []pool.Role{
	pool.RoleUnknown,
	pool.RoleMaster,
	pool.RoleReplica,
}

// eventKinds are the reported values of the kind label.
var eventKinds = []pool.EventKind{
	pool.EventAdded,
	pool.EventReady,
	pool.EventRoleChanged,
	pool.EventMetaChanged,
	pool.EventDown,
	pool.EventParked,
	pool.EventRemoved,
}

// Opts configures a Collector.
type Opts struct {
	// Namespace is the first part of the metric names. It is "tarantool" if
	// empty.
	Namespace string
	// Subsystem is the second part of the metric names. It is "pool" if
	// empty.
	Subsystem string
	// ConstLabels are added to every metric, for example to tell several
	// pools apart.
	ConstLabels prometheus.Labels
}

// Collector is a prometheus.Collector for a pool. It reads the pool state on
// every Collect and counts pool events since its creation.
type Collector[M any] struct {
	pool   *pool.Pool[M]
	cancel func()

	health       *prometheus.Desc
	role         *prometheus.Desc
	inFlight     *prometheus.Desc
	checkLatency *prometheus.Desc
	attempts     *prometheus.Desc
	failures     *prometheus.Desc
	instances    *prometheus.Desc
	masters      *prometheus.Desc
	events       *prometheus.Desc

	// eventCounts holds a counter per event kind, indexed by the kind.
	eventCounts [pool.EventRemoved + 1]atomic.Uint64
}

var _ prometheus.Collector = (*Collector[struct{}])(nil)

// NewCollector creates a collector for the pool and subscribes to its
// events. Only the events sent after the call are counted, so create the
// collector before adding instances to count all of them. Call Close to
// cancel the subscription when the collector is not needed anymore.
func NewCollector[M any](p *pool.Pool[M], opts Opts) *Collector[M] {
	if opts.Namespace == "" {
		opts.Namespace = DefaultNamespace
	}
	if opts.Subsystem == "" {
		opts.Subsystem = DefaultSubsystem
	}
	desc := func(name, help string, labels ...string) *prometheus.Desc {
		return prometheus.NewDesc(
			prometheus.BuildFQName(opts.Namespace, opts.Subsystem, name),
			help, labels, opts.ConstLabels)
	}

	c := &Collector[M]{
		pool: p,
		health: desc("instance_health",
			"Whether the instance has the health given by the label (1) or not (0).",
			"instance", "health"),
		role: desc("instance_role",
			"Whether the instance has the role given by the label (1) or not (0).",
			"instance", "role"),
		inFlight: desc("instance_in_flight",
			"The number of requests sent to the instance and not completed yet.",
			"instance"),
		checkLatency: desc("instance_check_latency_seconds",
			"The duration of the last role check of the instance in seconds.",
			"instance"),
		attempts: desc("instance_connect_attempts_total",
			"The total number of connection attempts to the instance.",
			"instance"),
		failures: desc("instance_consecutive_failures",
			"The number of consecutive failed connection attempts or checks.",
			"instance"),
		instances: desc("instances",
			"The number of instances in the pool by health.",
			"health"),
		masters: desc("masters",
			"The number of ready masters. More than one is a reason to check the cluster."),
		events: desc("events_total",
			"The total number of pool events by kind since the collector was created.",
			"kind"),
	}
	c.cancel = p.Subscribe(c.count)
	return c
}

// Close cancels the subscription to pool events. The collector still reports
// the pool state, but the event counters stop.
func (c *Collector[M]) Close() {
	c.cancel()
}

func (c *Collector[M]) count(ev pool.Event[M]) {
	if int(ev.Kind) < len(c.eventCounts) {
		c.eventCounts[ev.Kind].Add(1)
	}
}

// Describe implements prometheus.Collector.
func (c *Collector[M]) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.health
	ch <- c.role
	ch <- c.inFlight
	ch <- c.checkLatency
	ch <- c.attempts
	ch <- c.failures
	ch <- c.instances
	ch <- c.masters
	ch <- c.events
}

// Collect implements prometheus.Collector. All the metrics of one call come
// from one snapshot of the pool, so the totals match the per-instance
// metrics.
func (c *Collector[M]) Collect(ch chan<- prometheus.Metric) {
	var (
		counts  [pool.HealthParked + 1]int
		masters int
	)
	for st := range c.pool.Instances() {
		c.collectInstance(ch, st)
		if int(st.Health) < len(counts) {
			counts[st.Health]++
		}
		if st.Health == pool.HealthReady && st.Role == pool.RoleMaster {
			masters++
		}
	}

	for _, h := range healths {
		ch <- prometheus.MustNewConstMetric(c.instances, prometheus.GaugeValue,
			float64(counts[h]), h.String())
	}
	ch <- prometheus.MustNewConstMetric(c.masters, prometheus.GaugeValue, float64(masters))

	for _, k := range eventKinds {
		ch <- prometheus.MustNewConstMetric(c.events, prometheus.CounterValue,
			float64(c.eventCounts[k].Load()), k.String())
	}
}

func (c *Collector[M]) collectInstance(ch chan<- prometheus.Metric, st pool.InstanceState[M]) {
	for _, h := range healths {
		ch <- prometheus.MustNewConstMetric(c.health, prometheus.GaugeValue,
			boolValue(st.Health == h), st.Name, h.String())
	}
	for _, r := range roles {
		ch <- prometheus.MustNewConstMetric(c.role, prometheus.GaugeValue,
			boolValue(st.Role == r), st.Name, r.String())
	}
	ch <- prometheus.MustNewConstMetric(c.inFlight, prometheus.GaugeValue,
		float64(st.InFlight), st.Name)
	ch <- prometheus.MustNewConstMetric(c.checkLatency, prometheus.GaugeValue,
		st.CheckLatency.Seconds(), st.Name)
	ch <- prometheus.MustNewConstMetric(c.attempts, prometheus.CounterValue,
		float64(st.Attempts), st.Name)
	ch <- prometheus.MustNewConstMetric(c.failures, prometheus.GaugeValue,
		float64(st.Failures), st.Name)
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
