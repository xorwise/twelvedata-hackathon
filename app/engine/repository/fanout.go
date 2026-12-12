package repository

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	blockSize    = 128
	blockV1      = 1
	maxBuffered  = 8 << 20
	maxBlockSize = 64 << 10
)

type Mailbox struct {
	owner string
	slot  int
}

func NewMailbox(owner string) *Mailbox { return &Mailbox{owner: owner} }

type block struct {
	box   *Mailbox
	first string
	count int
	data  []byte
	proof *proofColumns
}

type BlockPool struct {
	free [][]byte
	size int
}

func (pool *BlockPool) take() []byte {
	if pool == nil || len(pool.free) == 0 {
		return make([]byte, 0, 128)
	}
	pos := len(pool.free) - 1
	data := pool.free[pos]
	pool.free[pos] = nil
	pool.free = pool.free[:pos]
	pool.size -= cap(data)
	return data
}

func (pool *BlockPool) put(data []byte) {
	if pool != nil && cap(data) <= maxBlockSize && pool.size+cap(data) <= maxBuffered && len(pool.free) < 16384 {
		pool.free = append(pool.free, data[:0])
		pool.size += cap(data)
	}
}

type fanout struct {
	pool            *BlockPool
	blocks          []block
	buffered, total int
	previous, price float64
	symbol          string
	trigger         time.Time
	detect          time.Time
}

func (write *Write) Reuse(pool *BlockPool) { write.event.pool = pool }

func (write *Write) EvidenceBytes() int { return write.event.total }

func (write *Write) Stream(box *Mailbox, symbol string, triggered, detected time.Time, plan *rule.Plan, prev, current rule.Frame) error {
	var proof rule.Evidence
	proof.Reset(prev, current)
	return write.Fired(box, symbol, triggered, detected, plan, &proof)
}

func (write *Write) Fired(box *Mailbox, symbol string, triggered, detected time.Time, plan *rule.Plan, proof *rule.Evidence) error {
	prev, current := proof.Frames()
	event := &write.event
	if len(event.blocks) != 0 && (event.detect != detected || event.trigger != triggered || event.symbol != symbol ||
		current.Price != event.price || prev.Valid && event.previous != 0 && prev.Price != event.previous) {
		if err := write.flush(); err != nil {
			return err
		}
	}
	if len(event.blocks) == 0 {
		event.symbol, event.trigger, event.detect = symbol, triggered, detected
		event.previous, event.price = 0, current.Price
	}
	if prev.Valid && event.previous == 0 {
		event.previous = prev.Price
	}
	if box.slot >= len(event.blocks) || event.blocks[box.slot].box != box {
		box.slot = len(event.blocks)
		event.blocks = append(event.blocks, block{box: box, data: event.pool.take()})
	}
	entry := &event.blocks[box.slot]
	before := len(entry.data)
	if entry.count == 0 {
		entry.first = plan.Rule.ID
		entry.data = append(entry.data, blockV1)
		entry.data = binary.LittleEndian.AppendUint64(entry.data, 0)
		entry.data = binary.LittleEndian.AppendUint64(entry.data, math.Float64bits(current.Price))
	} else {
		entry.data = appendText(entry.data, plan.Rule.ID)
	}
	if gate, simple := plan.Gate(); simple {
		entry.data = encodeGate(entry.data, gate, plan.Rule.Name, prev.Valid)
	} else {
		if entry.proof == nil {
			entry.proof = &proofColumns{}
		}
		entry.data = entry.proof.encode(entry.data, plan, proof)
	}
	entry.count++
	event.buffered += len(entry.data) - before
	event.total += len(entry.data) - before
	if entry.count >= blockSize || len(entry.data) >= maxBlockSize || entry.proof != nil && entry.proof.expanded >= maxExpansion {
		if err := write.seal(entry); err != nil {
			return err
		}
	}
	if event.buffered >= maxBuffered || len(event.blocks) >= 16384 {
		return write.flush()
	}
	return nil
}

func appendText(dst []byte, text string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(text)))
	return append(dst, text...)
}

func encodeGate(dst []byte, gate rule.PriceGate, name string, previous bool) []byte {
	flags := byte(len(gate.Op) << 2)
	if previous {
		flags |= 1
	}
	if gate.Reversed {
		flags |= 2
	}
	dst = append(dst, flags)
	dst = append(dst, gate.Op...)
	dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(gate.Level))
	return appendText(dst, name)
}

func (write *Write) seal(entry *block) error {
	event := &write.event
	binary.LittleEndian.PutUint64(entry.data[1:], math.Float64bits(event.previous))
	err := write.insert(entry.box.owner, entry.first, event.symbol, event.trigger, event.detect, entry.data, entry.count)
	entry.count = 0
	entry.data = entry.data[:0]
	entry.proof = nil
	return err
}

func (write *Write) flush() error {
	event := &write.event
	for index := range event.blocks {
		entry := &event.blocks[index]
		if entry.count != 0 {
			if err := write.seal(entry); err != nil {
				return err
			}
		}
		event.pool.put(entry.data)
	}
	clear(event.blocks)
	event.blocks, event.buffered = event.blocks[:0], 0
	return nil
}

var ErrCommit = errors.New("commit outcome requires confirmation")

func (write *Write) Commit() error {
	if err := write.flush(); err != nil {
		return err
	}
	if err := write.Tx.Commit(); err != nil {
		return fmt.Errorf("%w: %w", ErrCommit, err)
	}
	return nil
}
