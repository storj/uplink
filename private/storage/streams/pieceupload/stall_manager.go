// Copyright (C) 2025 Storj Labs, Inc.
// See LICENSE for copying information.

package pieceupload

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// StallManager is a type that helps manage stalls with backoff logic.
type StallManager struct {
	maxDuration atomic.Int64

	// pending holds the watches started before the max duration was set.
	// Once it is set, each of them gets a timer and pending is no longer used.
	mu      sync.Mutex
	pending map[*stallWatch]struct{}
}

type stallWatch struct {
	start  time.Time
	scale  int // the watch lasts scale times the max duration
	cancel context.CancelFunc
	timer  *time.Timer // protected by StallManager.mu
}

// NewStallManager makes a new stall manager.
func NewStallManager() *StallManager {
	return &StallManager{pending: map[*stallWatch]struct{}{}}
}

// SetMaxDuration sets the max duration any child context is allowed to go. Can only be set once per upload.
func (manager *StallManager) SetMaxDuration(duration time.Duration) {
	if duration <= 0 {
		return
	}

	manager.mu.Lock()
	defer manager.mu.Unlock()

	// Only set if not already set
	if !manager.maxDuration.CompareAndSwap(0, int64(duration)) {
		return
	}

	for w := range manager.pending {
		remaining := duration*time.Duration(w.scale) - time.Since(w.start)
		if remaining <= 0 {
			w.cancel()
			continue
		}
		w.timer = time.AfterFunc(remaining, w.cancel)
	}
	manager.pending = nil
}

// Watch makes sure the current context doesn't go longer than SetMaxDuration.
// If no SetMaxDuration is set, the time limit starts when SetMaxDuration is called later.
// cleanup should be called when the context is no longer needed.
func (manager *StallManager) Watch(parent context.Context) (ctx context.Context, cleanup func()) {
	return manager.watch(parent, 1)
}

// watch is like Watch, but allows scale times the max duration.
func (manager *StallManager) watch(parent context.Context, scale int) (ctx context.Context, cleanup func()) {
	if duration := time.Duration(manager.maxDuration.Load()); duration > 0 {
		return context.WithTimeout(parent, duration*time.Duration(scale))
	}

	ctx, cancel := context.WithCancel(parent)
	w := &stallWatch{start: time.Now(), scale: scale, cancel: cancel}

	manager.mu.Lock()
	if duration := time.Duration(manager.maxDuration.Load()); duration > 0 {
		// SetMaxDuration was called after the check above.
		manager.mu.Unlock()
		cancel()
		return context.WithTimeout(parent, duration*time.Duration(scale))
	}
	manager.pending[w] = struct{}{}
	manager.mu.Unlock()

	return ctx, func() {
		manager.mu.Lock()
		delete(manager.pending, w)
		timer := w.timer
		manager.mu.Unlock()

		if timer != nil {
			timer.Stop()
		}
		cancel()
	}
}
