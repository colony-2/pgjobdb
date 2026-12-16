package workhint

import (
	"context"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	core "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

type scope struct {
	tenant string
	route  jobdb.Route
}

type subscription struct {
	ctx   context.Context
	keys  map[scope]struct{}
	hints chan core.WorkHint
	stop  func() bool
}

// Source belongs to one runtime. A queued hint already causes a full recheck,
// so a second hint need not wait for space in that subscriber's queue.
type Source struct {
	mu     sync.Mutex
	closed bool
	all    map[*subscription]struct{}
	scoped map[string]map[jobdb.Route]map[*subscription]struct{}
}

func (source *Source) SubscribeWorkHints(ctx context.Context) (<-chan core.WorkHint, error) {
	return source.subscribe(ctx, nil), nil
}

func (source *Source) SubscribeRoutes(ctx context.Context, tenants []string, routes []jobdb.Route) <-chan core.WorkHint {
	keys := make(map[scope]struct{})
	for _, tenant := range tenants {
		for _, route := range routes {
			keys[scope{tenant, route}] = struct{}{}
		}
	}
	return source.subscribe(ctx, keys)
}

func (*Source) NextEligibleAt(context.Context, string, []jobdb.Route, time.Time) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

func (source *Source) subscribe(ctx context.Context, keys map[scope]struct{}) <-chan core.WorkHint {
	sub := &subscription{ctx: ctx, keys: keys, hints: make(chan core.WorkHint, 1)}
	if source == nil {
		close(sub.hints)
		return sub.hints
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if source.closed || ctx.Err() != nil || keys != nil && len(keys) == 0 {
		close(sub.hints)
		return sub.hints
	}
	if source.all == nil {
		source.all = make(map[*subscription]struct{})
		source.scoped = make(map[string]map[jobdb.Route]map[*subscription]struct{})
	}
	if keys == nil {
		source.all[sub] = struct{}{}
	}
	for key := range keys {
		routes := source.scoped[key.tenant]
		if routes == nil {
			routes = make(map[jobdb.Route]map[*subscription]struct{})
			source.scoped[key.tenant] = routes
		}
		if routes[key.route] == nil {
			routes[key.route] = make(map[*subscription]struct{})
		}
		routes[key.route][sub] = struct{}{}
	}
	sub.stop = context.AfterFunc(ctx, func() {
		source.mu.Lock()
		defer source.mu.Unlock()
		if !source.closed {
			source.remove(sub)
		}
	})
	return sub.hints
}

func (source *Source) remove(sub *subscription) {
	sub.stop()
	delete(source.all, sub)
	for key := range sub.keys {
		routes := source.scoped[key.tenant]
		delete(routes[key.route], sub)
		if len(routes[key.route]) == 0 {
			delete(routes, key.route)
		}
		if len(routes) == 0 {
			delete(source.scoped, key.tenant)
		}
	}
	close(sub.hints)
}

func (source *Source) Close() {
	if source == nil {
		return
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	source.closed = true
	for sub := range source.all {
		source.remove(sub)
	}
	for _, routes := range source.scoped {
		for _, subscribers := range routes {
			for sub := range subscribers {
				source.remove(sub)
			}
		}
	}
}

func (source *Source) Interested(tenant string, route jobdb.Route) bool {
	if source == nil {
		return false
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	return len(source.all) != 0 || len(source.scoped[tenant][route]) != 0
}

func (source *Source) Routes(tenant string, limit int) ([]jobdb.Route, bool) {
	if source == nil {
		return nil, false
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	var routes []jobdb.Route
	for route := range source.scoped[tenant] {
		if len(routes) == limit {
			break
		}
		routes = append(routes, route)
	}
	return routes, len(routes) != 0 || len(source.all) != 0
}

func (source *Source) Publish(tenant string, route jobdb.Route) {
	if source == nil {
		return
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	hint := core.WorkHint{TenantID: tenant, Route: route}
	for _, subscribers := range []map[*subscription]struct{}{source.all, source.scoped[tenant][route]} {
		for sub := range subscribers {
			if sub.ctx.Err() == nil {
				select {
				case sub.hints <- hint:
				default:
				}
			}
		}
	}
}

type contextKey struct{}

func WithSource(ctx context.Context, source *Source) context.Context {
	if source == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, source)
}

func FromContext(ctx context.Context) *Source {
	if ctx == nil {
		return nil
	}
	source, _ := ctx.Value(contextKey{}).(*Source)
	return source
}
