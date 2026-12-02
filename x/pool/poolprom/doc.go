// Package poolprom exports the state of an experimental connection pool
// (github.com/tarantool/go-tarantool/v3/x/pool) as Prometheus metrics.
//
// Experimental: the package follows the experimental x/pool package. Its API
// may change or be removed in any release without notice. Do not use it in
// production code yet.
//
// The package is a separate Go module, so go-tarantool itself does not
// depend on the Prometheus client.
//
// A Collector reads the pool state on every scrape and counts pool events
// between scrapes:
//
//	c := poolprom.NewCollector(p, poolprom.Opts{})
//	defer c.Close()
//	prometheus.MustRegister(c)
//
// Metrics, with the default "tarantool_pool_" prefix:
//
//   - instance_health{instance,health}: 1 for the current health of the
//     instance and 0 for the other values (connecting, ready, down, parked);
//   - instance_role{instance,role}: 1 for the current role of the instance
//     and 0 for the other values (unknown, master, replica);
//   - instance_in_flight{instance}: requests in flight to the instance;
//   - instance_check_latency_seconds{instance}: the duration of the last
//     role check;
//   - instance_connect_attempts_total{instance}: connection attempts;
//   - instance_consecutive_failures{instance}: consecutive failed attempts
//     or checks;
//   - instances{health}: the number of instances by health;
//   - masters: the number of ready masters;
//   - events_total{kind}: pool events received by the collector.
package poolprom
