// Command verify checks a finished run: for every car, the number of messages
// the simulator had acknowledged must equal the number of events the
// processor applied. It exits 0 only when they all match.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"pitwall/internal/api"
	"pitwall/internal/verify"
)

func getJSON(client *http.Client, url string, into any) error {
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(into)
}

// waitUntilCaughtUp blocks until the processors have nothing left to read and
// the totals have stopped moving, checked three times a second apart.
func waitUntilCaughtUp(client *http.Client, apiURL string, timeout time.Duration) (api.Stats, error) {
	deadline := time.Now().Add(timeout)
	calm, lastApplied := 0, uint64(0)
	var last api.Stats
	for time.Now().Before(deadline) {
		var st api.Stats
		if err := getJSON(client, apiURL+"/api/stats", &st); err != nil {
			fmt.Printf("  waiting for the API: %v\n", err)
			calm = 0
		} else {
			last = st
			if st.Lag == 0 && st.Processors > 0 && st.AppliedTotal == lastApplied {
				calm++
			} else {
				calm = 0
				fmt.Printf("  waiting: lag %d, processors %d, applied %d\n", st.Lag, st.Processors, st.AppliedTotal)
			}
			lastApplied = st.AppliedTotal
			if calm >= 3 {
				return st, nil
			}
		}
		time.Sleep(time.Second)
	}
	return last, fmt.Errorf("processors did not catch up within %s (lag %d, processors %d)", timeout, last.Lag, last.Processors)
}

func run(reportPath, apiURL string, timeout time.Duration) error {
	report, err := verify.LoadReport(reportPath)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}

	fmt.Println("waiting for the processors to catch up...")
	stats, err := waitUntilCaughtUp(client, apiURL, timeout)
	if err != nil {
		return err
	}

	var vehicles []api.Vehicle
	if err := getJSON(client, apiURL+"/api/vehicles", &vehicles); err != nil {
		return err
	}

	res := verify.Compare(report, vehicles).WithDuplicateAlerts(stats.DuplicateAlerts)
	fmt.Println(res.Summary())
	for _, line := range res.Details(20) {
		fmt.Println(line)
	}
	if !res.OK {
		return fmt.Errorf("verification failed")
	}
	return nil
}

func main() {
	reportPath := flag.String("report", "out/report.json", "the simulator's report file")
	apiURL := flag.String("api", "http://localhost:8090", "address of the Pitwall API")
	timeout := flag.Duration("timeout", 120*time.Second, "how long to wait for the processors to catch up")
	flag.Parse()

	if err := run(*reportPath, *apiURL, *timeout); err != nil {
		fmt.Fprintln(os.Stderr, "verify:", err)
		os.Exit(1)
	}
}
