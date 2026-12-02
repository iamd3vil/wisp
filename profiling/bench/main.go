// Measures completed fanout deliveries, plus sequential request/reply RTT.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	nats "github.com/nats-io/nats.go"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	url := flag.String("url", "nats://127.0.0.1:4222", "server")
	pubs := flag.Int("pubs", 1, "publisher connections")
	subs := flag.Int("subs", 1, "subscriber connections, each receives all messages")
	msgs := flag.Int("msgs", 1000000, "total published messages")
	size := flag.Int("size", 64, "payload bytes")
	topics := flag.Int("topics", 1, "distinct subjects matched by one wildcard subscription per subscriber")
	mode := flag.String("mode", "throughput", "throughput or rtt")
	suburl := flag.String("suburl", "", "server for subscribers and the RTT responder (default -url); another cluster node measures the route path")
	flag.Parse()
	if *suburl == "" {
		suburl = url
	}
	// Subscription interest reaches other servers asynchronously; a flush
	// on the subscriber's own connection does not order it.
	settle := func() {
		if *suburl != *url {
			time.Sleep(500 * time.Millisecond)
		}
	}
	var errors atomic.Int64
	closed := make(chan struct{}, 1)
	connectTo := func(server string) *nats.Conn {
		nc, err := nats.Connect(server, nats.NoReconnect(), nats.ClosedHandler(func(_ *nats.Conn) {
			select {
			case closed <- struct{}{}:
			default:
			}
		}), nats.Timeout(5*time.Second), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { errors.Add(1); fmt.Fprintln(os.Stderr, err) }))
		check(err)
		return nc
	}
	connect := func() *nats.Conn { return connectTo(*url) }
	subConnect := func() *nats.Conn { return connectTo(*suburl) }
	if *mode == "rtt" {
		responder := subConnect()
		defer responder.Close()
		_, err := responder.Subscribe("bench.echo", func(m *nats.Msg) { check(m.Respond(m.Data)) })
		check(err)
		check(responder.FlushTimeout(5 * time.Second))
		requester := connect()
		defer requester.Close()
		// Reuse a fixed inbox; measure transport and server dispatch without subscription churn.
		reply, err := requester.SubscribeSync("bench.reply")
		check(err)
		check(requester.FlushTimeout(5 * time.Second))
		settle()
		payload := make([]byte, *size)
		samples := make([]float64, 0, *msgs)
		for i := 0; i < *msgs+100; i++ {
			start := time.Now()
			check(requester.PublishRequest("bench.echo", "bench.reply", payload))
			m, err := reply.NextMsg(5 * time.Second)
			check(err)
			if len(m.Data) != *size {
				panic("bad reply size")
			}
			if i >= 100 {
				samples = append(samples, float64(time.Since(start).Nanoseconds())/1000)
			}
		}
		sort.Float64s(samples)
		check(json.NewEncoder(os.Stdout).Encode(map[string]any{"mode": *mode, "samples": len(samples), "p50_us": samples[len(samples)/2], "p99_us": samples[(len(samples)-1)*99/100], "max_us": samples[len(samples)-1], "errors": errors.Load()}))
		return
	}
	subject := "bench.data"
	subjects := make([]string, *topics)
	for i := range subjects {
		if *topics == 1 {
			subjects[i] = subject
		} else {
			subjects[i] = fmt.Sprintf("bench.data.%d", i)
		}
	}
	if *topics > 1 {
		subject = "bench.data.*"
	}
	done := make(chan struct{}, *subs)
	counts := make([]int64, *subs)
	for i := 0; i < *subs; i++ {
		nc := subConnect()
		defer nc.Close()
		sub, err := nc.Subscribe(subject, func(m *nats.Msg) {
			if len(m.Data) != *size {
				errors.Add(1)
			}
			counts[i]++
			if counts[i] == int64(*msgs) {
				done <- struct{}{}
			}
		})
		check(err)
		// A bounded backlog; any slow-consumer error invalidates the run.
		check(sub.SetPendingLimits(2_000_000, 512*1024*1024))
		check(nc.FlushTimeout(5 * time.Second))
	}
	settle()
	publishers := make([]*nats.Conn, *pubs)
	for i := range publishers {
		publishers[i] = connect()
		defer publishers[i].Close()
	}
	payload := make([]byte, *size)
	var wg sync.WaitGroup
	start := time.Now()
	for p, nc := range publishers {
		wg.Add(1)
		go func(p int, nc *nats.Conn) {
			defer wg.Done()
			for i := p; i < *msgs; i += *pubs {
				check(nc.Publish(subjects[i%*topics], payload))
			}
			check(nc.FlushTimeout(60 * time.Second))
		}(p, nc)
	}
	wg.Wait()
	pubSeconds := time.Since(start).Seconds()
	for i := 0; i < *subs; i++ {
		select {
		case <-done:
		case <-closed:
			panic("connection closed before all deliveries")
		case <-time.After(60 * time.Second):
			panic("incomplete deliveries")
		}
	}
	elapsed := time.Since(start).Seconds()
	if errors.Load() != 0 {
		panic("client errors invalidate result")
	}
	check(json.NewEncoder(os.Stdout).Encode(map[string]any{"mode": *mode, "pubs": *pubs, "subs": *subs, "msgs": *msgs, "size": *size, "topics": *topics, "seconds": elapsed, "pub_flush_seconds": pubSeconds, "input_mps": float64(*msgs) / elapsed, "delivery_mps": float64(*msgs**subs) / elapsed, "errors": errors.Load()}))
}
