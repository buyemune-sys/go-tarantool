package poolprom_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/poolprom"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

const waitTimeout = 5 * time.Second

// newPool creates an empty pool and a collector for it, then adds the
// instances, so the collector receives all their events.
func newPool(t *testing.T, opts poolprom.Opts,
	insts ...*pooltest.Instance) (*pool.Pool[struct{}], *poolprom.Collector[struct{}]) {
	t.Helper()

	p, err := pool.New(pool.Opts[struct{}]{
		Reconnect: pool.ExponentialBackoff{Min: 10 * time.Millisecond, Max: 20 * time.Millisecond},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Close() })

	c := poolprom.NewCollector(p, opts)
	t.Cleanup(c.Close)

	for _, inst := range insts {
		require.NoError(t, p.Add(pool.Instance[struct{}]{Name: inst.Name(), Dialer: inst.Dialer()}))
	}

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	require.NoError(t, p.WaitFor(ctx, pool.AllReady[struct{}]))
	return p, c
}

// eventCount returns the value of events_total for the kind.
func eventCount(t *testing.T, c prometheus.Collector, kind string) float64 {
	t.Helper()

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	families, err := reg.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "tarantool_pool_events_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "kind" && l.GetValue() == kind {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	t.Fatalf("no events_total for kind %q", kind)
	return 0
}

func TestCollector_State(t *testing.T) {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)
	p, c := newPool(t, poolprom.Opts{}, a, b)

	const healthHelp = `
# HELP tarantool_pool_instance_health Whether the instance has the health ` +
		`given by the label (1) or not (0).
# TYPE tarantool_pool_instance_health gauge
`
	const instancesHelp = `
# HELP tarantool_pool_instances The number of instances in the pool by health.
# TYPE tarantool_pool_instances gauge
`
	expected := healthHelp + `
tarantool_pool_instance_health{health="connecting",instance="a"} 0
tarantool_pool_instance_health{health="down",instance="a"} 0
tarantool_pool_instance_health{health="parked",instance="a"} 0
tarantool_pool_instance_health{health="ready",instance="a"} 1
tarantool_pool_instance_health{health="connecting",instance="b"} 0
tarantool_pool_instance_health{health="down",instance="b"} 0
tarantool_pool_instance_health{health="parked",instance="b"} 0
tarantool_pool_instance_health{health="ready",instance="b"} 1
# HELP tarantool_pool_instance_role Whether the instance has the role ` +
		`given by the label (1) or not (0).
# TYPE tarantool_pool_instance_role gauge
tarantool_pool_instance_role{instance="a",role="master"} 1
tarantool_pool_instance_role{instance="a",role="replica"} 0
tarantool_pool_instance_role{instance="a",role="unknown"} 0
tarantool_pool_instance_role{instance="b",role="master"} 0
tarantool_pool_instance_role{instance="b",role="replica"} 1
tarantool_pool_instance_role{instance="b",role="unknown"} 0
` + instancesHelp + `
tarantool_pool_instances{health="connecting"} 0
tarantool_pool_instances{health="down"} 0
tarantool_pool_instances{health="parked"} 0
tarantool_pool_instances{health="ready"} 2
# HELP tarantool_pool_masters The number of ready masters. More than one ` +
		`is a reason to check the cluster.
# TYPE tarantool_pool_masters gauge
tarantool_pool_masters 1
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(expected),
		"tarantool_pool_instance_health",
		"tarantool_pool_instance_role",
		"tarantool_pool_instances",
		"tarantool_pool_masters"))

	b.Down()
	require.Eventually(t, func() bool {
		st, _ := p.Instance("b")
		return st.Health == pool.HealthDown
	}, waitTimeout, 5*time.Millisecond)

	expected = healthHelp + `
tarantool_pool_instance_health{health="connecting",instance="a"} 0
tarantool_pool_instance_health{health="down",instance="a"} 0
tarantool_pool_instance_health{health="parked",instance="a"} 0
tarantool_pool_instance_health{health="ready",instance="a"} 1
tarantool_pool_instance_health{health="connecting",instance="b"} 0
tarantool_pool_instance_health{health="down",instance="b"} 1
tarantool_pool_instance_health{health="parked",instance="b"} 0
tarantool_pool_instance_health{health="ready",instance="b"} 0
` + instancesHelp + `
tarantool_pool_instances{health="connecting"} 0
tarantool_pool_instances{health="down"} 1
tarantool_pool_instances{health="parked"} 0
tarantool_pool_instances{health="ready"} 1
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(expected),
		"tarantool_pool_instance_health",
		"tarantool_pool_instances"))

	// Events are delivered asynchronously.
	assert.Eventually(t, func() bool {
		return eventCount(t, c, "added") >= 2 &&
			eventCount(t, c, "ready") >= 2 &&
			eventCount(t, c, "down") >= 1
	}, waitTimeout, 5*time.Millisecond)
}

func TestCollector_InstanceMetrics(t *testing.T) {
	a := pooltest.NewInstance("a")
	_, c := newPool(t, poolprom.Opts{}, a)

	// One metric per instance for each per-instance gauge or counter, one
	// per health and role value for the state gauges.
	for name, want := range map[string]int{
		"tarantool_pool_instance_health":                 4,
		"tarantool_pool_instance_role":                   3,
		"tarantool_pool_instance_in_flight":              1,
		"tarantool_pool_instance_check_latency_seconds":  1,
		"tarantool_pool_instance_connect_attempts_total": 1,
		"tarantool_pool_instance_consecutive_failures":   1,
		"tarantool_pool_instances":                       4,
		"tarantool_pool_masters":                         1,
		"tarantool_pool_events_total":                    7,
	} {
		assert.Equal(t, want, testutil.CollectAndCount(c, name), name)
	}
}

func TestCollector_Opts(t *testing.T) {
	a := pooltest.NewInstance("a")
	_, c := newPool(t, poolprom.Opts{
		Namespace:   "app",
		Subsystem:   "storage",
		ConstLabels: prometheus.Labels{"cluster": "main"},
	}, a)

	expected := `
# HELP app_storage_masters The number of ready masters. More than one ` +
		`is a reason to check the cluster.
# TYPE app_storage_masters gauge
app_storage_masters{cluster="main"} 1
`
	require.NoError(t, testutil.CollectAndCompare(c, strings.NewReader(expected),
		"app_storage_masters"))
}

func TestCollector_Lint(t *testing.T) {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)
	_, c := newPool(t, poolprom.Opts{}, a, b)

	problems, err := testutil.CollectAndLint(c)
	require.NoError(t, err)
	assert.Empty(t, problems)
}

func TestCollector_Register(t *testing.T) {
	a := pooltest.NewInstance("a")
	_, c := newPool(t, poolprom.Opts{}, a)

	// A pedantic registry checks that Collect matches Describe.
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(c))
	_, err := reg.Gather()
	require.NoError(t, err)
}

func TestCollector_Close(t *testing.T) {
	a := pooltest.NewInstance("a")
	p, c := newPool(t, poolprom.Opts{}, a)

	require.Eventually(t, func() bool {
		return eventCount(t, c, "ready") >= 1
	}, waitTimeout, 5*time.Millisecond)
	c.Close()
	c.Close()

	added := eventCount(t, c, "added")
	b := pooltest.NewInstance("b")
	require.NoError(t, p.Add(pool.Instance[struct{}]{Name: "b", Dialer: b.Dialer()}))
	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()
	require.NoError(t, p.WaitInstance(ctx, "b"))

	// The state is still reported, the events are not counted anymore.
	assert.InDelta(t, added, eventCount(t, c, "added"), 0)
	assert.Equal(t, 8, testutil.CollectAndCount(c, "tarantool_pool_instance_health"))
}
