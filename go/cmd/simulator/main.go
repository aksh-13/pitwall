// Command simulator pretends to be a fleet of cars. Each car connects to a
// gateway and sends telemetry until the run ends, then the simulator writes a
// report of how many messages each car had acknowledged.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"pitwall/internal/sim"
)

func main() {
	cars := flag.Int("cars", 1000, "number of simulated cars")
	rate := flag.Float64("rate", 1, "messages per car per second")
	duration := flag.Duration("duration", 120*time.Second, "how long cars keep creating messages")
	faultShare := flag.Float64("fault-share", 0.02, "share of cars (0 to 1) with an overheating battery")
	seed := flag.Int64("seed", 1, "random seed; the same seed gives the same fleet")
	gateways := flag.String("gateways", "ws://localhost:8081/ws,ws://localhost:8082/ws", "comma-separated gateway addresses")
	reportPath := flag.String("report", "out/report.json", "where to write the end-of-run report")
	drain := flag.Duration("drain-timeout", 30*time.Second, "how long to wait for outstanding acks after the run")
	flag.Parse()

	// The run ends when the duration passes or on Ctrl-C, whichever is first.
	// Either way the cars drain and the report is written.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *duration)
	defer cancel()

	cfg := sim.Config{
		Gateways:     strings.Split(*gateways, ","),
		Rate:         *rate,
		DrainTimeout: *drain,
	}

	faultRng := rand.New(rand.NewPCG(uint64(*seed), 0xFA17))
	boxes := make(map[string]*sim.Outbox, *cars)
	var wg sync.WaitGroup
	for i := 1; i <= *cars; i++ {
		car := sim.NewCar(i, *seed, faultRng.Float64() < *faultShare)
		box := sim.NewOutbox()
		boxes[car.VIN()] = box

		carCfg := cfg
		// Spread the first connections over one second so 1,000 cars do not
		// all dial in the same instant.
		carCfg.StartDelay = time.Duration(float64(time.Second) * float64(i) / float64(*cars))

		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sim.RunCar(ctx, car, box, carCfg); err != nil {
				log.Printf("%s: %v", car.VIN(), err)
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	fmt.Printf("simulating %d cars at %g msg/s each for %s\n", *cars, *rate, *duration)
	progress := time.NewTicker(time.Second)
	defer progress.Stop()
	start := time.Now()
loop:
	for {
		select {
		case <-done:
			break loop
		case <-progress.C:
			r := sim.BuildReport(boxes)
			fmt.Printf("t=%3.0fs  acked=%d  waiting-for-ack=%d\n", time.Since(start).Seconds(), r.TotalAcked, r.TotalUnacked)
		}
	}

	report := sim.BuildReport(boxes)
	if err := sim.WriteReport(*reportPath, report); err != nil {
		log.Fatalf("writing report: %v", err)
	}
	fmt.Printf("done: acked=%d unacked=%d, report written to %s\n", report.TotalAcked, report.TotalUnacked, *reportPath)
}
