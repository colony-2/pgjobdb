package projectgate

import (
	"context"
	"sync"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type setupKey struct{}

// Gate lets the integration fixture inject denials before normal admission.
// A successful callback never bypasses the real PostgreSQL control.
type Gate struct {
	mu   sync.RWMutex
	deny func(context.Context, string) error
}

func WithGate(ctx context.Context, gate *Gate) context.Context {
	return context.WithValue(ctx, setupKey{}, gate)
}

func (gate *Gate) Set(deny func(context.Context, string) error) {
	gate.mu.Lock()
	defer gate.mu.Unlock()
	gate.deny = deny
}

func Wrap(ctx context.Context, control jobdb.ProjectControl) jobdb.ProjectControl {
	if gate, ok := ctx.Value(setupKey{}).(*Gate); ok && gate != nil {
		return guardedControl{ProjectControl: control, gate: gate}
	}
	return control
}

type guardedControl struct {
	jobdb.ProjectControl
	gate *Gate
}

func (control guardedControl) AdmitWrite(ctx context.Context, id string) error {
	control.gate.mu.RLock()
	deny := control.gate.deny
	control.gate.mu.RUnlock()
	if deny != nil {
		if err := deny(ctx, id); err != nil {
			return err
		}
	}
	return control.ProjectControl.AdmitWrite(ctx, id)
}
