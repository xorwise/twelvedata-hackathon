package controller

import (
	"context"
	"errors"
	"sync"

	"github.com/xorwise/twelvedata-hackathon/app/engine"
)

const mergeLimit = 4096

var errIncompleteCommit = errors.New("commit interrupted")

type evalCall struct {
	ctx   context.Context
	ticks []engine.Tick
	err   error
}

type evalGroup struct {
	calls  []*evalCall
	size   int
	done   chan struct{}
	sealed bool
}

type evalWriter struct {
	core    *engine.Engine
	mu      sync.Mutex
	tail    *evalGroup
	scratch []engine.Tick
}

func (writer *evalWriter) submit(ctx context.Context, ticks []engine.Tick) error {
	call := &evalCall{ctx: ctx, ticks: ticks, err: errIncompleteCommit}
	writer.mu.Lock()
	prior := writer.tail
	if prior != nil && !prior.sealed && prior.size+len(ticks) <= mergeLimit {
		prior.calls = append(prior.calls, call)
		prior.size += len(ticks)
		writer.mu.Unlock()
		<-prior.done
		return call.err
	}
	group := &evalGroup{calls: []*evalCall{call}, size: len(ticks), done: make(chan struct{}), sealed: prior == nil}
	writer.tail = group
	writer.mu.Unlock()
	if prior != nil {
		<-prior.done
		writer.mu.Lock()
		group.sealed = true
		writer.mu.Unlock()
	}
	defer func() {
		writer.mu.Lock()
		if writer.tail == group {
			writer.tail = nil
		}
		close(group.done)
		writer.mu.Unlock()
	}()
	writer.commit(group.calls)
	return call.err
}

func (writer *evalWriter) commit(calls []*evalCall) {
	if len(calls) > 1 {
		if writer.scratch == nil {
			writer.scratch = make([]engine.Tick, 0, mergeLimit)
		}
		batch := writer.scratch
		for _, call := range calls {
			if err := call.ctx.Err(); err != nil {
				call.err = err
			} else {
				batch = append(batch, call.ticks...)
			}
		}
		defer clear(batch)
		if len(batch) == 0 {
			return
		}
		err := writer.core.Apply(engine.Eval, batch)
		if !errors.Is(err, engine.ErrInvalid) {
			for _, call := range calls {
				if call.err == nil || call.err == errIncompleteCommit {
					call.err = err
				}
			}
			return
		}
	}
	for _, call := range calls {
		if err := call.ctx.Err(); err != nil {
			call.err = err
		} else {
			call.err = writer.core.Apply(engine.Eval, call.ticks)
		}
	}
}
