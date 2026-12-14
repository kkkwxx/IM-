package main

import (
	"context"
	"fmt"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/auth"
	"im/internal/route"
)

type device struct {
	index int
	uid   string
	ws    *websocket.Conn
	done  chan struct{}
	syncs chan *imv1.SyncResponse
	busy  atomic.Bool
}

type pool struct {
	lab     *lab
	devices []*device
	dual    bool
	opened  int
	active  atomic.Int64
	trial   atomic.Pointer[trial]
}

func newPool(l *lab, names []string, dual bool) *pool {
	p := &pool{lab: l, dual: dual, devices: make([]*device, len(names))}
	for i, name := range names {
		p.devices[i] = &device{index: i, uid: name, done: make(chan struct{}), syncs: make(chan *imv1.SyncResponse, 1)}
	}
	return p
}

func (p *pool) connectAll() error {
	return p.connectUntil(len(p.devices))
}

func (p *pool) connectUntil(n int) error {
	first := p.opened
	p.opened = n
	var failed atomic.Int64
	parallel(n-first, 32, func(i int) {
		if err := p.connect(p.devices[first+i]); err != nil {
			failed.Add(1)
		}
	})
	if count := failed.Load(); count != 0 {
		return fmt.Errorf("opened %d of %d sockets, %d handshakes or route checks failed in this step", p.active.Load(), n, count)
	}
	return nil
}

func (p *pool) connect(d *device) error {
	l := p.lab
	gw := 0
	if p.dual {
		gw = d.index % len(l.addresses)
	}
	token, err := auth.IssueAccessToken(d.uid, []byte(l.cfg.JWTSecret), 4*time.Hour)
	if err != nil {
		return err
	}
	u := url.URL{Scheme: "ws", Host: l.addresses[gw], Path: "/ws", RawQuery: url.Values{"token": {token}}.Encode()}
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	ws, response, err := dialer.DialContext(l.ctx, u.String(), nil)
	if err != nil {
		if response != nil {
			response.Body.Close()
		}
		return fmt.Errorf("Gateway handshake failed")
	}
	d.ws = ws
	p.active.Add(1)
	go p.receive(d)

	routes := route.New(l.rdb, route.DefaultTTL)
	ctx, cancel := context.WithTimeout(l.ctx, 5*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		targets, err := routes.Lookup(ctx, d.uid)
		if err == nil && len(targets) == 1 && targets[0] == l.ids[gw] {
			return nil
		}
		if err := sleepUntil(ctx, time.Now().Add(15*time.Millisecond)); err != nil {
			break
		}
	}
	return fmt.Errorf("route not registered")
}

func (p *pool) receive(d *device) {
	defer close(d.done)
	defer p.active.Add(-1)
	for {
		kind, data, err := d.ws.ReadMessage()
		if err != nil || kind != websocket.BinaryMessage {
			return
		}
		at := time.Now()
		f := &imv1.Frame{}
		if err := proto.Unmarshal(data, f); err != nil {
			return
		}
		if resp := f.GetSyncResp(); resp != nil {
			select {
			case d.syncs <- resp:
			default:
				return
			}
		}
		if current := p.trial.Load(); current != nil {
			current.observe(d.index, f.GetMessage(), at)
		}
	}
}

func (p *pool) close() {
	for _, d := range p.devices[:p.opened] {
		if d.ws != nil {
			d.ws.Close()
		}
	}
	for _, d := range p.devices[:p.opened] {
		if d.ws != nil {
			<-d.done
		}
	}
}

func (d *device) write(f *imv1.Frame, timeout time.Duration) error {
	data, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	if err := d.ws.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	return d.ws.WriteMessage(websocket.BinaryMessage, data)
}

func (d *device) sync(ctx context.Context, conv string, since uint64, timeout time.Duration) (*imv1.SyncResponse, error) {
	if err := d.write(&imv1.Frame{Payload: &imv1.Frame_SyncReq{SyncReq: &imv1.SyncRequest{ConvId: conv, Since: since}}}, time.Second); err != nil {
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case page := <-d.syncs:
		if page.GetConvId() != conv {
			return nil, fmt.Errorf("SYNC returned an unexpected conversation")
		}
		return page, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-d.done:
		return nil, fmt.Errorf("device disconnected during SYNC")
	case <-timer.C:
		return nil, fmt.Errorf("SYNC timed out")
	}
}

func parallel(n, workers int, fn func(int)) {
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(n, workers) {
		wg.Go(func() {
			for i := range jobs {
				fn(i)
			}
		})
	}
	for i := range n {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
}
