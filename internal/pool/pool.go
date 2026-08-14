package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrClosed      = errors.New("redis: client is closed")
	ErrPoolTimeout = errors.New("redis: connection pool timeout")
)

var errQueueFull = errors.New("redis: connection pool queue full")

type Stats struct {
	Hits     uint32
	Misses   uint32
	Timeouts uint32

	TotalConns uint32
	IdleConns  uint32
	StaleConns uint32
}

type Pooler interface {
	NewConn(context.Context) (*Conn, error)
	CloseConn(*Conn) error

	Get(context.Context) (*Conn, error)
	Put(context.Context, *Conn)
	Remove(context.Context, *Conn, error)

	Len() int
	IdleLen() int
	Stats() *Stats

	Close() error
}

type Options struct {
	Dialer           func(context.Context) (net.Conn, error)
	OnClose          func(*Conn) error
	PoolSize         int
	MinIdleConns     int
	MaxIdleConns     int
	ConnMaxIdleTime  time.Duration
	ConnMaxLifetime  time.Duration
	PoolTimeout      time.Duration
	IdleTimeout      time.Duration
}

type ConnPool struct {
	opt *Options

	dialErrorsNum uint32 // atomic

	lastDialErrorMu sync.RWMutex
	lastDialError   error

	queue chan struct{}

	connsMu sync.Mutex
	conns   []*Conn

	idleConns   []*Conn
	idleConnsMu sync.Mutex

	stats Stats

	_closed uint32 // atomic
}

var _ Pooler = (*ConnPool)(nil)

func NewConnPool(opt *Options) *ConnPool {
	p := &ConnPool{
		opt: opt,

		queue:     make(chan struct{}, opt.PoolSize),
		conns:     make([]*Conn, 0, opt.PoolSize),
		idleConns: make([]*Conn, 0, opt.PoolSize),
	}

	p.checkMinIdleConns()

	return p
}

func (p *ConnPool) checkMinIdleConns() {
	if p.opt.MinIdleConns == 0 {
		return
	}
	for p.connsLen() < p.opt.MinIdleConns {
		p.queue <- struct{}{}
		go func() {
			ctx := context.Background()
			cn, err := p.newConn(ctx, true)
			if err != nil {
				p.freeTurn()
				return
			}
			p.putIdle(ctx, cn)
		}()
	}
}

func (p *ConnPool) NewConn(ctx context.Context) (*Conn, error) {
	return p.newConn(ctx, false)
}

func (p *ConnPool) newConn(ctx context.Context, pooled bool) (*Conn, error) {
	cn, err := p.dial(ctx)
	if err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		_ = cn.Close()
		return nil, ctx.Err()
	default:
	}

	p.connsMu.Lock()
	p.conns = append(p.conns, cn)
	if pooled {
		if len(p.conns) > p.opt.PoolSize {
			p.connsMu.Unlock()
			_ = p.removeConn(cn)
			return nil, errQueueFull
		}
	}
	p.connsMu.Unlock()

	return cn, nil
}

func (p *ConnPool) dial(ctx context.Context) (*Conn, error) {
	if p.closed() {
		return nil, ErrClosed
	}

	if atomic.LoadUint32(&p.dialErrorsNum) >= 3 {
		return nil, p.getLastDialError()
	}

	netConn, err := p.opt.Dialer(ctx)
	if err != nil {
		p.setLastDialError(err)
		if atomic.AddUint32(&p.dialErrorsNum, 1) == 3 {
			go p.resetDialErrorsNum()
		}
		return nil, err
	}

	cn := NewConn(netConn)
	return cn, nil
}

func (p *ConnPool) resetDialErrorsNum() {
	time.Sleep(time.Second)
	atomic.StoreUint32(&p.dialErrorsNum, 0)
}

func (p *ConnPool) getLastDialError() error {
	p.lastDialErrorMu.RLock()
	err := p.lastDialError
	p.lastDialErrorMu.RUnlock()
	return err
}

func (p *ConnPool) setLastDialError(err error) {
	p.lastDialErrorMu.Lock()
	p.lastDialError = err
	p.lastDialErrorMu.Unlock()
}

func (p *ConnPool) Get(ctx context.Context) (*Conn, error) {
	if p.closed() {
		return nil, ErrClosed
	}

	if err := p.waitTurn(ctx); err != nil {
		return nil, err
	}

	for {
		cn := p.popIdle()
		if cn == nil {
			break
		}

		if p.isStale(cn) {
			_ = p.CloseConn(cn)
			continue
		}

		return cn, nil
	}

	atomic.AddUint32(&p.stats.Misses, 1)

	newcn, err := p.newConn(ctx, true)
	if err != nil {
		p.freeTurn()
		return nil, err
	}

	return newcn, nil
}

func (p *ConnPool) waitTurn(ctx context.Context) error {
	select {
	case <-ctx.Done():
		atomic.AddUint32(&p.stats.Timeouts, 1)
		return ctx.Err()
	default:
	}

	select {
	case p.queue <- struct{}{}:
		return nil
	default:
	}

	timer := timers.Get()
	timer.Reset(p.opt.PoolTimeout)

	select {
	case <-ctx.Done():
		timers.Put(timer)
		atomic.AddUint32(&p.stats.Timeouts, 1)
		return ctx.Err()
	case p.queue <- struct{}{}:
		timers.Put(timer)
		return nil
	case <-timer.C:
		timers.Put(timer)
		atomic.AddUint32(&p.stats.Timeouts, 1)
		return ErrPoolTimeout
	}
}

func (p *ConnPool) freeTurn() {
	<-p.queue
}

func (p *ConnPool) popIdle() *Conn {
	p.idleConnsMu.Lock()
	n := len(p.idleConns)
	if n == 0 {
		p.idleConnsMu.Unlock()
		return nil
	}
	cn := p.idleConns[0]
	copy(p.idleConns, p.idleConns[1:])
	p.idleConns = p.idleConns[:n-1]
	p.idleConnsMu.Unlock()
	return cn
}

func (p *ConnPool) putIdle(ctx context.Context, cn *Conn) {
	p.idleConnsMu.Lock()
	p.idleConns = append(p.idleConns, cn)
	p.idleConnsMu.Unlock()
}

func (p *ConnPool) Put(ctx context.Context, cn *Conn) {
	if p.closed() {
		_ = p.CloseConn(cn)
		return
	}
	p.putIdle(ctx, cn)
}

func (p *ConnPool) Remove(ctx context.Context, cn *Conn, err error) {
	_ = p.CloseConn(cn)
}

func (p *ConnPool) CloseConn(cn *Conn) error {
	p.connsMu.Lock()
	for i, c := range p.conns {
		if c == cn {
			p.conns = append(p.conns[:i], p.conns[i+1:]...)
			break
		}
	}
	p.connsMu.Unlock()

	return p.closeConn(cn)
}

func (p *ConnPool) closeConn(cn *Conn) error {
	if p.opt.OnClose != nil {
		_ = p.opt.OnClose(cn)
	}
	return cn.Close()
}

func (p *ConnPool) removeConn(cn *Conn) error {
	p.connsMu.Lock()
	for i, c := range p.conns {
		if c == cn {
			p.conns = append(p.conns[:i], p.conns[i+1:]...)
			break
		}
	}
	p.connsMu.Unlock()
	return p.closeConn(cn)
}

func (p *ConnPool) Close() error {
	if !atomic.CompareAndSwapUint32(&p._closed, 0, 1) {
		return ErrClosed
	}

	p.connsMu.Lock()
	for _, cn := range p.conns {
		_ = p.closeConn(cn)
	}
	p.conns = nil
	p.idleConns = nil
	p.connsMu.Unlock()

	return nil
}

func (p *ConnPool) closed() bool {
	return atomic.LoadUint32(&p._closed) == 1
}

func (p *ConnPool) Len() int {
	p.connsMu.Lock()
	n := len(p.conns)
	p.connsMu.Unlock()
	return n
}

func (p *ConnPool) IdleLen() int {
	p.idleConnsMu.Lock()
	n := len(p.idleConns)
	p.idleConnsMu.Unlock()
	return n
}

func (p *ConnPool) Stats() *Stats {
	idleLen := p.IdleLen()
	return &Stats{
		Hits:       atomic.LoadUint32(&p.stats.Hits),
		Misses:     atomic.LoadUint32(&p.stats.Misses),
		Timeouts:   atomic.LoadUint32(&p.stats.Timeouts),
		TotalConns: uint32(p.Len()),
		IdleConns:  uint32(idleLen),
		StaleConns: atomic.LoadUint32(&p.stats.StaleConns),
	}
}

func (p *ConnPool) connsLen() int {
	p.connsMu.Lock()
	n := len(p.conns)
	p.connsMu.Unlock()
	return n
}

func (p *ConnPool) isStale(cn *Conn) bool {
	if p.opt.ConnMaxIdleTime > 0 && time.Since(cn.UsedAt()) > p.opt.ConnMaxIdleTime {
		return true
	}
	if p.opt.ConnMaxLifetime > 0 && time.Since(cn.CreatedAt()) > p.opt.ConnMaxLifetime {
		return true
	}
	return false
}
