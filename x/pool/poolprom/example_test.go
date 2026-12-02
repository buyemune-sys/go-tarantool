package poolprom_test

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tarantool/go-tarantool/v3/x/pool"
	"github.com/tarantool/go-tarantool/v3/x/pool/poolprom"
	"github.com/tarantool/go-tarantool/v3/x/pool/pooltest"
)

// A collector is registered like any other Prometheus collector. Fake
// instances stand in for Tarantool here.
func Example() {
	a := pooltest.NewInstance("a")
	b := pooltest.NewInstance("b")
	b.SetReadOnly(true)

	p, err := pool.New(pool.Opts[struct{}]{},
		pool.Instance[struct{}]{Name: "a", Dialer: a.Dialer()},
		pool.Instance[struct{}]{Name: "b", Dialer: b.Dialer()},
	)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = p.Close() }()

	c := poolprom.NewCollector(p, poolprom.Opts{})
	defer c.Close()

	reg := prometheus.NewRegistry()
	reg.MustRegister(c)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.WaitFor(ctx, pool.AllReady[struct{}]); err != nil {
		fmt.Println(err)
		return
	}

	families, err := reg.Gather()
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, f := range families {
		switch f.GetName() {
		case "tarantool_pool_masters":
			fmt.Println("masters:", f.GetMetric()[0].GetGauge().GetValue())
		case "tarantool_pool_instances":
			for _, m := range f.GetMetric() {
				fmt.Printf("instances %s: %v\n",
					m.GetLabel()[0].GetValue(), m.GetGauge().GetValue())
			}
		}
	}

	// Output:
	// instances connecting: 0
	// instances down: 0
	// instances parked: 0
	// instances ready: 2
	// masters: 1
}
