package engine

import (
	"errors"
	"fmt"

	"github.com/xorwise/twelvedata-hackathon/app/engine/repository"
)

type commitWitness struct {
	symbol string
	before uint64
	after  *state
}

func (engine *Engine) Fault() <-chan error { return engine.fault }

func (engine *Engine) lockWriter() error {
	engine.writer.Lock()
	if engine.failed != nil {
		engine.writer.Unlock()
		return engine.failed
	}
	return nil
}

func (engine *Engine) commit(write *repository.Write, witness commitWitness) error {
	err := write.Commit()
	if err == nil || !errors.Is(err, repository.ErrCommit) {
		return err
	}
	if witness.after != nil {
		var durable struct {
			Seq uint64 `json:"seq"`
		}
		probe, readErr := engine.db.Begin()
		if readErr == nil {
			readErr = errors.Join(repository.Read(probe, witness.symbol, &durable), probe.Rollback())
		}
		if readErr != nil {
			err = errors.Join(err, readErr)
		} else if durable.Seq == witness.after.Seq {
			return nil
		} else if durable.Seq == witness.before {
			return err
		}
	}
	engine.failed = fmt.Errorf("unconfirmed transaction; refusing new writes until restart: %w", err)
	engine.fault <- engine.failed
	return engine.failed
}
