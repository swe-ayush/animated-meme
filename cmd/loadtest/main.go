// Command loadtest sends payments to a running API and reports throughput and latency.
// A share of requests are retries of an earlier key, which must return the same payment.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"time"
)

type sample struct {
	latency time.Duration
	status  string
}

func main() {
	url := flag.String("url", "http://localhost:8080", "API base URL")
	clients := flag.Int("clients", 32, "concurrent clients")
	duration := flag.Duration("duration", 15*time.Second, "test length")
	retryEvery := flag.Int("retry-every", 10, "retry every Nth payment with the same key (0 disables)")
	flag.Parse()

	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *clients}}
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	run := time.Now().UnixNano()
	results := make([][]sample, *clients)
	mismatches := make([]int, *clients)
	var group sync.WaitGroup
	started := time.Now()
	for c := range *clients {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := 1; ctx.Err() == nil; i++ {
				key := fmt.Sprintf("load-%d-%d-%d", run, c, i)
				id, first := pay(client, *url, key)
				results[c] = append(results[c], first)
				if *retryEvery > 0 && i%*retryEvery == 0 && id != "" {
					retryID, retry := pay(client, *url, key)
					results[c] = append(results[c], retry)
					if retryID != id {
						mismatches[c]++
					}
				}
			}
		}()
	}
	group.Wait()
	elapsed := time.Since(started)

	var all []sample
	mismatched := 0
	for c := range results {
		all = append(all, results[c]...)
		mismatched += mismatches[c]
	}
	if len(all) == 0 {
		fmt.Fprintln(os.Stderr, "no requests were sent")
		os.Exit(1)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].latency < all[j].latency })
	percentile := func(p float64) time.Duration {
		return all[int(p*float64(len(all)-1))].latency.Round(10 * time.Microsecond)
	}
	counts := map[string]int{}
	for _, s := range all {
		counts[s.status]++
	}
	fmt.Printf("requests    %d in %s (%d clients)\n", len(all), elapsed.Round(time.Millisecond), *clients)
	fmt.Printf("throughput  %.0f requests/s\n", float64(len(all))/elapsed.Seconds())
	fmt.Printf("latency     p50 %s  p95 %s  p99 %s\n", percentile(.50), percentile(.95), percentile(.99))
	fmt.Printf("results     %v\n", counts)
	fmt.Printf("retries that returned a different payment: %d\n", mismatched)
	if mismatched > 0 {
		os.Exit(1)
	}
}

// pay returns the payment ID, or an empty ID when the request failed.
func pay(client *http.Client, url, key string) (string, sample) {
	body, _ := json.Marshal(map[string]any{"merchant_id": "loadtest", "ref_id": key, "idempotency_key": key, "amount": 1200, "currency": "INR", "payment_mode": "UPI"})
	started := time.Now()
	response, err := client.Post(url+"/api/pay", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", sample{time.Since(started), "CONNECTION_ERROR"}
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	latency := time.Since(started)
	if err != nil || response.StatusCode != http.StatusOK {
		return "", sample{latency, fmt.Sprintf("HTTP_%d", response.StatusCode)}
	}
	var payment struct {
		ID     string `json:"txn_id"`
		Status string `json:"payment_status"`
	}
	if err := json.Unmarshal(data, &payment); err != nil {
		return "", sample{latency, "BAD_RESPONSE"}
	}
	return payment.ID, sample{latency, payment.Status}
}
