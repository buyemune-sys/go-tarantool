package pool

import (
	"cmp"
	"iter"
	"slices"
	"sync/atomic"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

// Balancer builds a Picker for every new snapshot of ready instances.
//
// A balancer may keep state between snapshots, for example round-robin
// counters or a backoff list. Build is called under the pool lock and must
// not block.
type Balancer[M any] interface {
	// Build returns a picker for the snapshot.
	Build(s Snapshot[M]) Picker
}

// Reporter is an optional interface of a Balancer. Pool.Report forwards
// application-level outcomes to it.
type Reporter interface {
	// Report receives an outcome of a request to the instance.
	Report(name string, o Outcome)
}

// Picker selects instances for requests. It must be immutable and safe for
// concurrent use.
type Picker interface {
	// Plan returns candidates for a single call in the preferred order.
	// Pool.Do uses the first candidate with a live connection; a caller
	// that retries a request goes on along the same plan.
	Plan(info PickInfo) iter.Seq[Candidate]
}

// FirstPicker is an optional fast path of a Picker for the first candidate
// of a plan. Pool.Do uses it if the picker implements it and falls back to
// Plan when the first candidate has no live connection. Plan allocates
// because its iterator escapes through the interface; First does not have
// to.
type FirstPicker interface {
	// First returns the candidate that Plan would yield first.
	First(info PickInfo) (Candidate, bool)
}

// Snapshot is a set of ready instances.
type Snapshot[M any] struct {
	// Instances are the ready instances sorted by name.
	Instances []InstanceState[M]
}

// PickInfo describes a request to route.
type PickInfo struct {
	// Route is the requested route.
	Route Route
	// Request is the request to send. It may be nil.
	Request tarantool.Request
}

// Candidate is an instance proposed by a Picker.
type Candidate struct {
	// Name is the instance name.
	Name string
	// Done is an optional callback with the result of an attempt.
	//
	// The prototype does not call it yet: tarantool.Future has no
	// completion hook, see the design document, question Q5.
	Done func(DoneInfo)
}

// DoneInfo is a result of an attempt.
type DoneInfo struct {
	// Err is the attempt error, if any.
	Err error
	// Latency is the attempt duration.
	Latency time.Duration
}

// RoundRobin returns a balancer that sends requests to matching instances
// in turn.
func RoundRobin[M any]() Balancer[M] {
	return Priority(func(InstanceState[M]) int { return 0 })
}

// Priority returns a balancer that sends requests to the matching instances
// with the highest priority in turn and falls back to lower priorities only
// when no instance of a higher priority is ready.
//
// For example, it sends requests to the local data center and uses the other
// one only when the local data center is unavailable.
func Priority[M any](prio func(InstanceState[M]) int) Balancer[M] {
	return &priorityBalancer[M]{prio: prio}
}

type priorityBalancer[M any] struct {
	prio     func(InstanceState[M]) int
	counters roleCounters
}

// roleCounters are round-robin counters shared by all pickers of a balancer,
// so the rotation continues across snapshots.
type roleCounters struct {
	masters  atomic.Uint64
	replicas atomic.Uint64
	all      atomic.Uint64
}

func (b *priorityBalancer[M]) Build(s Snapshot[M]) Picker {
	type ranked struct {
		name string
		prio int
	}

	var masters, replicas, all []ranked
	for _, st := range s.Instances {
		r := ranked{name: st.Name, prio: b.prio(st)}
		all = append(all, r)
		switch st.Role {
		case RoleMaster:
			masters = append(masters, r)
		case RoleReplica:
			replicas = append(replicas, r)
		case RoleUnknown:
		}
	}

	levels := func(rs []ranked) [][]string {
		slices.SortStableFunc(rs, func(a, b ranked) int {
			return cmp.Compare(b.prio, a.prio)
		})
		var out [][]string
		for i, r := range rs {
			if i == 0 || r.prio != rs[i-1].prio {
				out = append(out, nil)
			}
			out[len(out)-1] = append(out[len(out)-1], r.name)
		}
		return out
	}

	return &levelPicker{
		masters:  levelList{levels: levels(masters), counter: &b.counters.masters},
		replicas: levelList{levels: levels(replicas), counter: &b.counters.replicas},
		all:      levelList{levels: levels(all), counter: &b.counters.all},
	}
}

type levelList struct {
	levels  [][]string
	counter *atomic.Uint64
}

// yield walks the levels in order and rotates instances inside a level. It
// returns false if the consumer stopped the iteration.
//
// The counter advances once per plan, and every level rotates from the same
// start: advancing it per level would make the rotation of a level depend on
// the number of levels, and with two levels of two instances the first level
// would always start with the same instance.
func (l levelList) yield(yield func(Candidate) bool) bool {
	if len(l.levels) == 0 {
		return true
	}
	start := l.counter.Add(1) - 1
	for _, level := range l.levels {
		n := uint64(len(level))
		for i := range n {
			if !yield(Candidate{Name: level[(start+i)%n]}) {
				return false
			}
		}
	}
	return true
}

// first returns the next instance of the first non-empty level.
func (l levelList) first() (Candidate, bool) {
	for _, level := range l.levels {
		if len(level) > 0 {
			i := (l.counter.Add(1) - 1) % uint64(len(level))
			return Candidate{Name: level[i]}, true
		}
	}
	return Candidate{}, false
}

type levelPicker struct {
	masters  levelList
	replicas levelList
	all      levelList
}

var _ FirstPicker = (*levelPicker)(nil)

func (p *levelPicker) First(info PickInfo) (Candidate, bool) {
	switch info.Route.Mode {
	case ModeAny:
		return p.all.first()
	case ModeRW:
		return p.masters.first()
	case ModeRO:
		return p.replicas.first()
	case ModePreferRW:
		if c, ok := p.masters.first(); ok {
			return c, true
		}
		return p.replicas.first()
	case ModePreferRO:
		if c, ok := p.replicas.first(); ok {
			return c, true
		}
		return p.masters.first()
	default:
		return Candidate{}, false
	}
}

func (p *levelPicker) Plan(info PickInfo) iter.Seq[Candidate] {
	return func(yield func(Candidate) bool) {
		switch info.Route.Mode {
		case ModeAny:
			p.all.yield(yield)
		case ModeRW:
			p.masters.yield(yield)
		case ModeRO:
			p.replicas.yield(yield)
		case ModePreferRW:
			if p.masters.yield(yield) {
				p.replicas.yield(yield)
			}
		case ModePreferRO:
			if p.replicas.yield(yield) {
				p.masters.yield(yield)
			}
		}
	}
}
