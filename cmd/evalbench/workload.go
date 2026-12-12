package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

func symbol(client, index int) string {
	return fmt.Sprintf("EVAL:C%02dS%03d", client, index)
}

func (load workload) instrument(pair int) int {
	reserved := pairs * load.hot / 100
	return max(0, pair-reserved) % load.symbols
}

func stamp(batch, position int) time.Time {
	return time.UnixMilli(1_700_000_000_000 + int64(batch*batchSize+position)).UTC()
}

func (load workload) names(client int) []string {
	names := make([]string, load.symbols)
	for index := range names {
		names[index] = symbol(client, index)
	}
	return names
}

func (load workload) batch(names []string, number int) []byte {
	body := make([]byte, 0, 80*batchSize)
	body = append(body, `{"ticks":[`...)
	for pair := range pairs {
		name := names[load.instrument(pair)]
		for offset := range 2 {
			if pair != 0 || offset != 0 {
				body = append(body, ',')
			}
			body = append(body, `{"symbol":"`...)
			body = append(body, name...)
			body = append(body, `","timestamp":"`...)
			body = stamp(number, pair*2+offset).AppendFormat(body, time.RFC3339Nano)
			switch {
			case offset == 0:
				body = append(body, `","price":100}`...)
			case (pair+1)*load.alerts/pairs > pair*load.alerts/pairs:
				body = append(body, `","price":101}`...)
			default:
				body = append(body, `","price":99}`...)
			}
		}
	}
	return append(body, ']', '}')
}

func (load workload) register(server api, client int) (string, error) {
	encoded, err := json.Marshal(load.names(client))
	if err != nil {
		return "", err
	}
	body := fmt.Appendf(nil, `{"name":"gate","symbols":%s,"condition":{"left":{"price":{}},"op":"gt","right":{"value":100}}}`, encoded)
	var result struct {
		ID string `json:"rule_id"`
	}
	err = server.request(fmt.Sprintf("/users/%d/rules", client), body, 201, &result)
	return result.ID, err
}

type measurement struct {
	samples []time.Duration
	elapsed time.Duration
}

func (load workload) measure(server api, rules []string) (measurement, error) {
	bodies := make([][][]byte, load.clients)
	for client := range bodies {
		names := load.names(client)
		bodies[client] = make([][]byte, load.calls)
		for number := range load.calls {
			if err := server.ctx.Err(); err != nil {
				return measurement{}, err
			}
			bodies[client][number] = load.batch(names, number)
		}
	}
	clients := make([]api, load.clients)
	seen := make(map[string]bool)
	for client := range clients {
		clients[client] = newAPI(server.ctx, server.base)
		defer clients[client].client.CloseIdleConnections()
		id, err := load.register(clients[client], client)
		if err != nil {
			return measurement{}, err
		}
		if id == "" || seen[id] {
			return measurement{}, fmt.Errorf("client %d: missing or duplicate rule ID", client)
		}
		rules[client], seen[id] = id, true
	}
	return load.dispatch(clients, bodies)
}

func (load workload) dispatch(clients []api, bodies [][][]byte) (measurement, error) {
	samples := make([]time.Duration, load.clients*load.calls)
	failures := make([]error, load.clients)
	start := make(chan struct{})
	var ready, workers sync.WaitGroup
	ready.Add(load.clients)
	for client, endpoint := range clients {
		workers.Go(func() {
			ready.Done()
			<-start
			for number, body := range bodies[client] {
				var reply struct{ Accepted int }
				sent := time.Now()
				err := endpoint.request("/eval/ticks", body, 200, &reply)
				samples[client*load.calls+number] = time.Since(sent)
				if err != nil {
					failures[client] = fmt.Errorf("client %d batch %d: %w", client, number, err)
					return
				}
				if reply.Accepted != batchSize {
					failures[client] = fmt.Errorf("client %d batch %d: accepted %d of %d ticks", client, number, reply.Accepted, batchSize)
					return
				}
			}
		})
	}
	ready.Wait()
	started := time.Now()
	close(start)
	workers.Wait()
	return measurement{samples, time.Since(started)}, errors.Join(failures...)
}

func (result measurement) percentile(rank int) int64 {
	return result.samples[(len(result.samples)*rank-1)/100].Microseconds()
}

func (result measurement) report(clients int) {
	slices.Sort(result.samples)
	count := len(result.samples)
	rate := float64(count) / result.elapsed.Seconds()
	fmt.Printf("clients=%d requests=%d ticks=%d elapsed=%s requests/s=%.1f ticks/s=%.1f request_us p50=%d p95=%d p99=%d max=%d\n",
		clients, count, count*batchSize, result.elapsed, rate, rate*batchSize,
		result.percentile(50), result.percentile(95), result.percentile(99), result.percentile(100))
}
