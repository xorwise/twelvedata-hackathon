package repository

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strconv"

	"github.com/xorwise/twelvedata-hackathon/app/rule"
)

const (
	compoundProof = 1
	maxExpansion  = 512 << 10
	maxColumn     = 16 << 20
)

type proofColumns struct {
	condition, current, previous, tests []byte
	expanded                            int
}

func delta(dst, base, next []byte) []byte {
	shared := min(len(base), len(next))
	head, tail := 0, 0
	for head+64 <= shared && bytes.Equal(base[head:head+64], next[head:head+64]) {
		head += 64
	}
	for head < shared && base[head] == next[head] {
		head++
	}
	for head+tail+64 <= shared && bytes.Equal(base[len(base)-tail-64:len(base)-tail], next[len(next)-tail-64:len(next)-tail]) {
		tail += 64
	}
	for head+tail < shared && base[len(base)-tail-1] == next[len(next)-tail-1] {
		tail++
	}
	dst = binary.AppendUvarint(dst, uint64(head))
	dst = binary.AppendUvarint(dst, uint64(tail))
	dst = binary.AppendUvarint(dst, uint64(len(next)-head-tail))
	return append(dst, next[head:len(next)-tail]...)
}

func (record *proofColumns) encode(dst []byte, plan *rule.Plan, proof *rule.Evidence) []byte {
	dst = appendText(append(dst, compoundProof), plan.Rule.Name)
	dst = delta(dst, record.condition, plan.Rule.Condition)
	record.condition = plan.Rule.Condition
	columns := proof.Columns(plan)
	for index, base := range [3]*[]byte{&record.current, &record.previous, &record.tests} {
		dst = delta(dst, *base, columns[index])
		*base = append((*base)[:0], columns[index]...)
	}
	record.expanded += len(record.condition) + len(record.current) + len(record.previous) + len(record.tests)
	return dst
}

func (body *payload) number() (int, bool) {
	value, width := binary.Uvarint(*body)
	if width <= 0 || value > maxColumn {
		return 0, false
	}
	*body = (*body)[width:]
	return int(value), true
}

func (body *payload) expand(dst []byte, base *[]byte) ([]byte, error) {
	head, headOK := body.number()
	tail, tailOK := body.number()
	length, lengthOK := body.number()
	if !headOK || !tailOK || !lengthOK || head+tail > len(*base) || length > len(*body) || head+tail+length > maxColumn {
		return nil, errBlock
	}
	start := len(dst)
	dst = append(dst, (*base)[:head]...)
	dst = append(dst, (*body)[:length]...)
	dst = append(dst, (*base)[len(*base)-tail:]...)
	*body = (*body)[length:]
	*base = dst[start:len(dst):len(dst)]
	return dst, nil
}

func (record *proofColumns) decode(body *payload, price float64) ([]byte, error) {
	name := body.field()
	if name == nil || record.expanded >= maxExpansion {
		return nil, errBlock
	}
	quoted, err := json.Marshal(string(name))
	if err != nil {
		return nil, err
	}
	last := len(record.condition) + len(record.current) + len(record.previous) + len(record.tests)
	dst := make([]byte, 0, last+len(quoted)+192)
	dst = append(dst, `{"name":`...)
	dst = append(dst, quoted...)
	dst = append(dst, `,"price":`...)
	dst = strconv.AppendFloat(dst, price, 'g', -1, 64)
	for _, column := range []struct {
		key  string
		base *[]byte
	}{{`,"condition":`, &record.condition}, {`,"current":`, &record.current}, {`,"previous":`, &record.previous}, {`,"tests":`, &record.tests}} {
		dst = append(dst, column.key...)
		dst, err = body.expand(dst, column.base)
		if err != nil {
			return nil, err
		}
		record.expanded += len(*column.base)
	}
	dst = append(dst, '}')
	if !json.Valid(dst) {
		return nil, errBlock
	}
	return dst, nil
}
