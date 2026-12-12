package main

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash"
	"slices"
	"time"
)

type fingerprint struct {
	Blocks     int    `json:"blocks"`
	Receipts   int64  `json:"receipts"`
	SHA256     string `json:"rows_sha256"`
	Checkpoint string `json:"checkpoint_sha256"`
}

type digest struct {
	result fingerprint
	rows   hash.Hash
}

func newDigest(snapshot []byte) *digest {
	checksum := sha256.Sum256(snapshot)
	return &digest{result: fingerprint{Checkpoint: hex.EncodeToString(checksum[:])}, rows: sha256.New()}
}

func (digest *digest) add(item row) error {
	if item.Amount < 1 || item.ID < 1 || item.Symbol != symbol || len(item.Details) == 0 {
		return fmt.Errorf("invalid block %d", item.ID)
	}
	header := make([]byte, 0, 64)
	for _, number := range []int64{item.ID, item.Triggered, item.Detected, item.Amount} {
		header = binary.BigEndian.AppendUint64(header, uint64(number))
	}
	for _, size := range []int{len(item.Owner), len(item.RuleID), len(item.Symbol), len(item.Details)} {
		header = binary.BigEndian.AppendUint64(header, uint64(size))
	}
	for _, data := range [][]byte{header, []byte(item.Owner), []byte(item.RuleID), []byte(item.Symbol), item.Details} {
		_, _ = digest.rows.Write(data)
	}
	digest.result.Blocks++
	digest.result.Receipts += item.Amount
	return nil
}

func (digest *digest) sum() fingerprint {
	digest.result.SHA256 = hex.EncodeToString(digest.rows.Sum(nil))
	return digest.result
}

func (data input) expected() (fingerprint, error) {
	var all []row
	var last []byte
	err := data.replay(func(_ string, rows []row, snapshot []byte) error {
		all = append(all, rows...)
		last = snapshot
		return nil
	})
	if err != nil {
		return fingerprint{}, err
	}
	slices.SortFunc(all, func(left, right row) int {
		return cmp.Or(cmp.Compare(left.Owner, right.Owner), cmp.Compare(left.Detected, right.Detected), cmp.Compare(left.ID, right.ID))
	})
	digest := newDigest(last)
	for _, item := range all {
		if err := digest.add(item); err != nil {
			return fingerprint{}, err
		}
	}
	return digest.sum(), nil
}

func verify(db store, body []byte, expected fingerprint) error {
	digest := newDigest(body)
	if err := db.scan("", digest.add); err != nil {
		return err
	}
	if got := digest.sum(); got != expected {
		return fmt.Errorf("full scan: got %+v, want %+v", got, expected)
	}
	return nil
}

type timings struct {
	Samples int     `json:"samples"`
	P50     float64 `json:"p50_ms"`
	P95     float64 `json:"p95_ms"`
	Max     float64 `json:"max_ms"`
	Total   float64 `json:"total_ms"`
}

func millis(duration time.Duration) float64 { return float64(duration) / float64(time.Millisecond) }

func summarize(samples []time.Duration) timings {
	slices.Sort(samples)
	var total time.Duration
	for _, sample := range samples {
		total += sample
	}
	count := len(samples)
	return timings{count, millis(samples[(count*50-1)/100]), millis(samples[(count*95-1)/100]), millis(samples[count-1]), millis(total)}
}

type writes struct {
	Blocks   int   `json:"blocks_per_tx"`
	Receipts int64 `json:"receipts_per_tx"`
	timings
}

type measurements struct {
	Commits map[string]writes `json:"commits"`
	Reads   timings           `json:"owner_reads"`
}

func measure(db store, data input, expected fingerprint) (measurements, error) {
	result := measurements{Commits: make(map[string]writes)}
	samples := make(map[string][]time.Duration)
	err := data.replay(func(name string, rows []row, snapshot []byte) error {
		batch := prebuild(rows, snapshot)
		start := time.Now()
		err := db.commit(batch)
		elapsed := time.Since(start)
		if err != nil {
			return fmt.Errorf("commit %s: %w", name, err)
		}
		samples[name] = append(samples[name], elapsed)
		return nil
	})
	if err != nil {
		return result, err
	}
	for _, part := range data.Phases {
		result.Commits[part.Name] = writes{len(part.Template), receipts(part.Template), summarize(samples[part.Name])}
	}
	body, err := db.checkpoint()
	if err != nil {
		return result, err
	}
	digest := newDigest(body)
	var reads []time.Duration
	for _, owner := range data.Owners {
		var inbox []row
		start := time.Now()
		err := db.scan(owner, func(item row) error {
			inbox = append(inbox, item)
			return nil
		})
		reads = append(reads, time.Since(start))
		if err != nil {
			return result, err
		}
		for _, item := range inbox {
			if item.Owner != owner {
				return result, fmt.Errorf("owner %s received block %d for %s", owner, item.ID, item.Owner)
			}
			if err := digest.add(item); err != nil {
				return result, err
			}
		}
	}
	result.Reads = summarize(reads)
	if got := digest.sum(); got != expected {
		return result, fmt.Errorf("owner scans: got %+v, want %+v", got, expected)
	}
	return result, verify(db, body, expected)
}
