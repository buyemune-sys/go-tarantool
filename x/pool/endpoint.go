package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tarantool/go-tarantool/v3"
)

var errConnectionClosed = errors.New("pool: connection closed")

// closableDialer remembers the dialed connection so it can be closed while
// tarantool.Connect still uses it.
type closableDialer struct {
	inner tarantool.Dialer

	mu     sync.Mutex
	conn   tarantool.Conn
	closed bool
}

func (d *closableDialer) Dial(ctx context.Context,
	opts tarantool.DialOpts) (tarantool.Conn, error) {
	conn, err := d.inner.Dial(ctx, opts)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		_ = conn.Close()
		return nil, errConnectionClosed
	}
	d.conn = conn
	return conn, nil
}

func (d *closableDialer) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	if d.conn != nil {
		_ = d.conn.Close()
	}
}

type exitReason uint8

const (
	// exitStop means that the endpoint is removed or the pool is closed.
	exitStop exitReason = iota
	// exitPark means that the pool is deactivated.
	exitPark
	// exitFail means that the connection or a role check failed.
	exitFail
)

// run serves an endpoint until it is removed or the pool is closed.
func (p *Pool[M]) run(e *endpoint[M]) {
	defer p.wg.Done()
	defer close(e.done)
	defer func() {
		p.mu.Lock()
		delete(p.running, e)
		p.mu.Unlock()
	}()

	failures := 0
	for {
		if !p.waitActive(e) {
			return
		}

		conn, notify, err := p.connect(e)
		if err != nil {
			if e.ctx.Err() != nil {
				return
			}
			failures++
			p.markDown(e, err)
			if !p.pause(e, failures) {
				return
			}
			continue
		}

		reason, wasReady := p.serve(e, conn, notify)
		switch reason {
		case exitStop:
			return
		case exitPark:
			failures = 0
		case exitFail:
			if wasReady {
				failures = 0
			}
			failures++
			if !p.pause(e, failures) {
				return
			}
		}
	}
}

// waitActive blocks while the pool is parked. It returns false if the
// endpoint must stop.
func (p *Pool[M]) waitActive(e *endpoint[M]) bool {
	for {
		if e.ctx.Err() != nil {
			return false
		}

		p.mu.Lock()
		state, changed := p.state, p.stateCh
		switch state {
		case stateClosed:
			p.mu.Unlock()
			return false
		case stateActive:
			if e.st.Health == HealthParked {
				p.updateLocked(e, 0, func(st *InstanceState[M]) {
					st.Health = HealthConnecting
				})
			}
			p.mu.Unlock()
			return true
		case stateParked:
			if e.st.Health != HealthParked {
				p.detachLocked(e, HealthParked, nil, EventParked)
			}
			p.mu.Unlock()
		}

		select {
		case <-changed:
		case <-e.ctx.Done():
			return false
		}
	}
}

func (p *Pool[M]) connect(e *endpoint[M]) (*tarantool.Connection, chan tarantool.ConnEvent, error) {
	p.mu.Lock()
	p.updateLocked(e, 0, func(st *InstanceState[M]) { st.Attempts++ })
	p.mu.Unlock()

	opts := e.inst.Opts
	notify := make(chan tarantool.ConnEvent, 16)
	opts.Notify = notify
	if opts.Logger == nil {
		opts.Logger = p.connLogger
	}

	ctx, cancel := context.WithTimeout(e.ctx, p.opts.ConnectTimeout)
	defer cancel()

	// tarantool.Connect limits only dialing by the context: the schema is
	// loaded after it without a deadline if Opts.Timeout is zero. To bound
	// the whole attempt, close the dialed connection when the context is
	// done before Connect returns.
	dialer := &closableDialer{inner: e.inst.Dialer}
	stop := context.AfterFunc(ctx, dialer.close)
	conn, err := tarantool.Connect(ctx, dialer, opts)
	if !stop() {
		// The context is done and the dialed connection is closed or is
		// being closed: the attempt has failed even if Connect succeeded.
		if err == nil {
			_ = conn.Close()
			err = fmt.Errorf("connect: %w", context.Cause(ctx))
		} else {
			err = fmt.Errorf("connect: %w: %w", context.Cause(ctx), err)
		}
	}
	if err != nil {
		return nil, nil, err
	}

	p.mu.Lock()
	e.liveConn = conn
	p.mu.Unlock()
	return conn, notify, nil
}

// serve keeps a connection until it fails, the pool is parked or the
// endpoint stops. wasReady reports whether the instance became ready.
func (p *Pool[M]) serve(e *endpoint[M], conn *tarantool.Connection,
	notify <-chan tarantool.ConnEvent) (reason exitReason, wasReady bool) {
	closeConn := func(graceful bool) {
		if graceful {
			_ = conn.CloseGraceful()
		} else {
			_ = conn.Close()
		}
		p.mu.Lock()
		if e.liveConn == conn {
			e.liveConn = nil
		}
		p.mu.Unlock()
	}

	if p.opts.OnConnect != nil {
		if err := p.opts.OnConnect(e.ctx, e.inst.Name, conn); err != nil {
			closeConn(false)
			p.markDown(e, err)
			return exitFail, false
		}
	}

	role, latency, err := p.detect(e, conn)
	if err != nil {
		closeConn(false)
		p.markDown(e, err)
		return exitFail, false
	}
	p.markReady(e, conn, role, latency)
	p.syncWatchers(e, conn)
	// Runs after the connection is closed: deferred calls run in reverse
	// order.
	defer p.unwatchAll(conn)

	if w, ok := p.opts.Detector.(RoleWatcher); ok {
		stopWatch, err := w.WatchRole(conn, func(role Role, err error) {
			p.onPushedRole(e, conn, role, err)
		})
		switch {
		case errors.Is(err, ErrWatchUnsupported):
		case err != nil:
			p.log.Warn("Failed to watch the instance role",
				"instance", e.inst.Name, "error", err)
		default:
			defer stopWatch()
		}
	}

	ticker := time.NewTicker(p.opts.CheckInterval)
	defer ticker.Stop()

	// stop closes the connection when the endpoint is removed or the pool
	// is closed. Remove, Close and Shutdown set graceful before they cancel
	// the context, so it is read here, after the cancellation is seen.
	stop := func() (exitReason, bool) {
		p.mu.Lock()
		graceful := e.graceful
		p.detachLocked(e, HealthDown, errConnectionClosed, 0)
		p.mu.Unlock()
		closeConn(graceful)
		return exitStop, true
	}

	// check runs a role check. It returns false with the reason to exit if
	// the endpoint must leave the serve loop.
	check := func() (exitReason, bool) {
		p.mu.Lock()
		seq := e.pushSeq
		p.mu.Unlock()

		role, latency, err := p.detect(e, conn)
		if err != nil {
			if e.ctx.Err() != nil {
				// The check is interrupted by the stop of the endpoint,
				// it has not failed by itself.
				reason, _ := stop()
				return reason, false
			}
			p.markDown(e, err)
			closeConn(false)
			return exitFail, false
		}
		if p.setRole(e, conn, role, latency, seq) {
			p.syncWatchers(e, conn)
		}
		return 0, true
	}

	for {
		p.mu.Lock()
		state, changed := p.state, p.stateCh
		p.mu.Unlock()

		if state == stateParked {
			p.mu.Lock()
			p.detachLocked(e, HealthParked, nil, EventParked)
			p.mu.Unlock()
			closeConn(true)
			return exitPark, true
		}

		select {
		case <-e.ctx.Done():
			return stop()
		case <-changed:
		case <-notify:
			if conn.ClosedNow() {
				p.markDown(e, errConnectionClosed)
				closeConn(false)
				return exitFail, true
			}
		case <-ticker.C:
			if conn.ClosedNow() {
				p.markDown(e, errConnectionClosed)
				closeConn(false)
				return exitFail, true
			}
			if reason, ok := check(); !ok {
				return reason, true
			}
		case <-e.refresh:
			if reason, ok := check(); !ok {
				return reason, true
			}
		case <-e.rewatch:
			p.syncWatchers(e, conn)
		}
	}
}

// detect runs a role check limited by Opts.CheckTimeout. It is never called
// with the pool lock held.
func (p *Pool[M]) detect(e *endpoint[M], conn *tarantool.Connection) (Role, time.Duration, error) {
	ctx, cancel := context.WithTimeout(e.ctx, p.opts.CheckTimeout)
	defer cancel()

	start := time.Now()
	role, err := p.opts.Detector.Detect(ctx, conn)
	return role, time.Since(start), err
}

// pause sleeps before the next attempt. It returns false if the endpoint
// must stop and wakes up early if the pool state changes.
func (p *Pool[M]) pause(e *endpoint[M], failures int) bool {
	p.mu.Lock()
	changed := p.stateCh
	p.mu.Unlock()

	timer := time.NewTimer(p.opts.Reconnect.Next(failures))
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-changed:
	case <-e.ctx.Done():
		return false
	}
	return true
}

func (p *Pool[M]) onPushedRole(e *endpoint[M], conn *tarantool.Connection, role Role, err error) {
	if err != nil {
		// For example, the instance is not running anymore: let the serve
		// loop recheck it and decide.
		select {
		case e.refresh <- struct{}{}:
		default:
		}
		return
	}

	p.mu.Lock()
	var changed bool
	if e.conn == conn {
		e.pushSeq++
		changed = e.st.Role != role
		if changed {
			p.updateLocked(e, EventRoleChanged, func(st *InstanceState[M]) { st.Role = role })
		}
	}
	p.mu.Unlock()

	if changed {
		// Watchers must not be registered from a watch callback of the
		// same connection: let the serve loop do it.
		select {
		case e.rewatch <- struct{}{}:
		default:
		}
	}
}

//
// State transitions. All of them publish a new view.
//

// updateLocked changes the endpoint state, publishes a view and emits an
// event of the kind if it is not zero.
func (p *Pool[M]) updateLocked(e *endpoint[M], kind EventKind, fn func(st *InstanceState[M])) {
	old := e.st
	fn(&e.st)
	if e.st.Health != old.Health || e.st.Role != old.Role {
		e.st.Since = time.Now()
	}
	if e.removed {
		return
	}
	p.publishLocked()
	if kind != 0 {
		p.emitLocked(Event[M]{Name: e.inst.Name, Kind: kind, Old: old, New: e.st})
	}
}

// detachLocked stops routing requests to the endpoint.
func (p *Pool[M]) detachLocked(e *endpoint[M], health Health, err error, kind EventKind) {
	e.conn = nil
	p.updateLocked(e, kind, func(st *InstanceState[M]) {
		st.Health = health
		st.Role = RoleUnknown
		st.Err = err
	})
}

func (p *Pool[M]) markDown(e *endpoint[M], err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	wasDown := e.st.Health == HealthDown
	e.conn = nil
	kind := EventDown
	if wasDown {
		kind = 0
	}
	p.updateLocked(e, kind, func(st *InstanceState[M]) {
		st.Health = HealthDown
		st.Role = RoleUnknown
		st.Err = err
		st.Failures++
	})

	if !wasDown {
		p.log.Warn("Instance is unavailable", "instance", e.inst.Name, "error", err)
	} else {
		p.log.Debug("Instance is still unavailable", "instance", e.inst.Name,
			"failures", e.st.Failures, "error", err)
	}
}

func (p *Pool[M]) markReady(e *endpoint[M], conn *tarantool.Connection, role Role,
	latency time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	e.conn = conn
	e.checkLatency.Store(int64(latency))
	p.updateLocked(e, EventReady, func(st *InstanceState[M]) {
		st.Health = HealthReady
		st.Role = role
		st.Err = nil
		st.Failures = 0
		st.ConnectedAt = time.Now()
		st.CheckLatency = latency
		st.Server = ServerInfo{Protocol: conn.ProtocolInfo()}
	})
}

// setRole updates the role after a periodic check that started when the
// push counter was seq. It reports whether the role has changed. A push
// received during the check is newer than its result, so the result is
// dropped.
func (p *Pool[M]) setRole(e *endpoint[M], conn *tarantool.Connection, role Role,
	latency time.Duration, seq uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if e.conn != conn {
		return false
	}
	e.checkLatency.Store(int64(latency))
	if e.pushSeq != seq || e.st.Role == role {
		// Nothing readers need to see in a new view.
		return false
	}
	p.updateLocked(e, EventRoleChanged, func(st *InstanceState[M]) {
		st.Role = role
		st.CheckLatency = latency
	})
	return true
}
