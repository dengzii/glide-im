package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func main() {
	config, err := parseConfig(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "configuration: %v\n", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	result, err := execute(ctx, config)
	fmt.Println(result.summary())
	for _, sample := range result.ErrorSamples {
		fmt.Fprintf(os.Stderr, "error sample: %s\n", sample)
	}
	if config.Output != "" {
		data, jsonErr := result.json()
		if jsonErr == nil {
			jsonErr = os.WriteFile(config.Output, append(data, '\n'), 0644)
		}
		if jsonErr != nil {
			fmt.Fprintf(os.Stderr, "write JSON report: %v\n", jsonErr)
			if err == nil {
				err = jsonErr
			}
		} else {
			fmt.Printf("JSON report: %s\n", config.Output)
		}
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "load test: %v\n", err)
		os.Exit(1)
	}
}

func execute(ctx context.Context, config config) (report, error) {
	generator := &loadGenerator{
		config:  config,
		metrics: newMetrics(config.MaxErrorSamples),
	}
	started := time.Now()
	specs, err := createClientSpecs(config)
	if err != nil {
		return generator.metrics.report(config, started, 0, 0), err
	}
	clients := connectAll(ctx, generator, specs)
	activeClients := make([]*loadClient, 0, config.Users)
	for index := 0; index < len(clients); index += 2 {
		if clients[index] != nil && clients[index+1] != nil {
			activeClients = append(activeClients, clients[index], clients[index+1])
			continue
		}
		if clients[index] != nil {
			clients[index].close()
			clients[index] = nil
		}
		if clients[index+1] != nil {
			clients[index+1].close()
			clients[index+1] = nil
		}
	}
	activePairs := len(activeClients) / 2
	if activePairs == 0 {
		result := generator.metrics.report(config, started, time.Since(started), 0)
		return result, errors.New("no complete user pair connected")
	}
	fmt.Printf("starting load: pairs=%d target_rate=%.2f msg/s/client duration=%s\n",
		activePairs, config.Rate, config.Duration)

	started = time.Now()
	sendContext, cancelSend := context.WithCancel(ctx)
	sendTimer := time.AfterFunc(config.Duration, cancelSend)
	progressContext, stopProgress := context.WithCancel(context.Background())
	if config.ReportInterval > 0 {
		go reportProgress(progressContext, generator.metrics, config.ReportInterval)
	}

	var senders sync.WaitGroup
	for _, client := range activeClients {
		senders.Add(1)
		go func(client *loadClient) {
			defer senders.Done()
			client.sendLoop(sendContext)
		}(client)
	}
	senders.Wait()
	sendTimer.Stop()
	cancelSend()
	stopProgress()

	drained := make(chan struct{})
	go func() {
		generator.inflight.Wait()
		close(drained)
	}()
	drainTimer := time.NewTimer(config.DrainTimeout)
	select {
	case <-drained:
		if !drainTimer.Stop() {
			<-drainTimer.C
		}
	case <-drainTimer.C:
		if atomic.LoadInt64(&generator.metrics.counters.Outstanding) > 0 {
			generator.metrics.recordError("drain_timeout", errors.New("messages still outstanding after drain timeout"))
		}
	case <-ctx.Done():
		if !drainTimer.Stop() {
			<-drainTimer.C
		}
	}
	for _, client := range clients {
		if client != nil {
			client.close()
		}
	}
	result := generator.metrics.report(config, started, time.Since(started), activePairs)
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	return result, nil
}

func connectAll(ctx context.Context, generator *loadGenerator, specs []clientSpec) []*loadClient {
	clients := make([]*loadClient, len(specs))
	jobs := make(chan int)
	workers := generator.config.ConnectConcurrency
	if workers > len(specs) {
		workers = len(specs)
	}
	rampStart := time.Now()
	var wait sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for index := range jobs {
				// Sleep until the index's absolute ramp deadline, not for the
				// full delay on pickup; otherwise later jobs accumulate the
				// delays of earlier ones and the ramp grows quadratically.
				deadline := rampStart.Add(time.Duration(index) * generator.config.ConnectRamp / time.Duration(len(specs)))
				if delay := time.Until(deadline); delay > 0 {
					timer := time.NewTimer(delay)
					select {
					case <-timer.C:
					case <-ctx.Done():
						if !timer.Stop() {
							<-timer.C
						}
						return
					}
				}
				client, err := connectClient(ctx, generator, specs[index])
				if err != nil {
					atomic.AddUint64(&generator.metrics.counters.ConnectErrors, 1)
					generator.metrics.recordError("connect", err)
					continue
				}
				clients[index] = client
			}
		}()
	}
	for index := range specs {
		select {
		case jobs <- index:
		case <-ctx.Done():
			close(jobs)
			wait.Wait()
			return clients
		}
	}
	close(jobs)
	wait.Wait()
	return clients
}

func reportProgress(ctx context.Context, metrics *metrics, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			counters := snapshotCounters(&metrics.counters)
			ack := metrics.Ack.snapshot()
			delivery := metrics.Delivery.snapshot()
			fmt.Printf(
				"progress connected=%d sent=%d ack=%d received=%d delivered=%d errors=%d outstanding=%d ack_p99=%.1fms delivery_p99=%.1fms\n",
				counters.CurrentConnections,
				counters.SendSuccess,
				counters.ServerAcks,
				counters.Received,
				counters.Delivered,
				counters.SendErrors,
				counters.Outstanding,
				ack.P99MS,
				delivery.P99MS,
			)
			if errorCounts := metrics.sortedErrorCounts(); len(errorCounts) > 0 {
				fmt.Printf("progress errors: %s\n", strings.Join(errorCounts, " "))
			}
		case <-ctx.Done():
			return
		}
	}
}
