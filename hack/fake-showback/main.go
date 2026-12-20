// fake-showback: the ingest side of showback's POST /v1/usage and of the child reader contract
// (POST /v1/resources, GET /v1/resources?open=true, POST /v1/observed, POST /v1/heartbeat), for the
// kind proofs. It validates like showback does (unknown fields refused, required fields) and writes
// every well-formed request, whatever the answer, to a JSON-lines log for the proof to assert on.
// -fail-first N answers the first N usage requests 503, to force a retry of the same records.
// The ledger is kept in memory: the latest revision per (tenant, resource_id, metric) is what
// GET /v1/resources?open=true answers with, while it has no ended_at.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18081", "listen address")
	logPath := flag.String("log", "showback.jsonl", "request log (JSON lines)")
	failFirst := flag.Int("fail-first", 0, "answer the first N POSTs with 503")
	flag.Parse()
	f, err := os.Create(*logPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var mu sync.Mutex
	posts := 0
	enc := json.NewEncoder(f)
	// What showback announces to a writer that sends pieces (GET /v1/capabilities).
	http.HandleFunc("/v1/capabilities", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]bool{"usagePieces": true, "usagePieceEpoch": true, "usageSamples": true})
	})
	http.HandleFunc("/v1/usage", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		posts++
		var recs []showback.UsageRecord
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&recs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for i, rec := range recs {
			if err := rec.Validate(); err != nil {
				http.Error(w, fmt.Sprintf("record %d: %v", i, err), http.StatusBadRequest)
				return
			}
		}
		status := http.StatusAccepted
		if posts <= *failFirst {
			status = http.StatusServiceUnavailable
		}
		_ = enc.Encode(map[string]any{"post": posts, "status": status, "records": recs})
		w.WriteHeader(status)
	})
	ledger := map[string]showback.ResourceRevision{}
	http.HandleFunc("/v1/resources", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodGet {
			tenant := r.URL.Query().Get("tenant")
			out := []showback.ResourceRevision{}
			for _, rev := range ledger {
				if rev.Tenant == tenant && rev.EndedAt == nil && r.URL.Query().Get("open") == "true" {
					out = append(out, rev)
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"revisions": out})
			return
		}
		var body struct {
			Revisions []showback.ResourceRevision `json:"revisions"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for i, rev := range body.Revisions {
			if err := rev.Validate(); err != nil {
				http.Error(w, fmt.Sprintf("revision %d: %v", i, err), http.StatusBadRequest)
				return
			}
		}
		for _, rev := range body.Revisions {
			ledger[rev.Tenant+"\x00"+rev.Key()] = rev
		}
		_ = enc.Encode(map[string]any{"endpoint": "resources", "status": http.StatusAccepted, "revisions": body.Revisions})
		w.WriteHeader(http.StatusAccepted)
	})
	http.HandleFunc("/v1/observed", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var body struct {
			Rows []showback.ObservedRow `json:"rows"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = enc.Encode(map[string]any{"endpoint": "observed", "status": http.StatusAccepted, "rows": body.Rows})
		w.WriteHeader(http.StatusAccepted)
	})
	http.HandleFunc("/v1/samples", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var body struct {
			Rows []showback.SampleRow `json:"rows"`
		}
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = enc.Encode(map[string]any{"endpoint": "samples", "status": http.StatusAccepted, "rows": body.Rows})
		w.WriteHeader(http.StatusAccepted)
	})
	http.HandleFunc("/v1/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var hb showback.Heartbeat
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&hb); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = enc.Encode(map[string]any{"endpoint": "heartbeat", "status": http.StatusAccepted, "heartbeat": hb})
		w.WriteHeader(http.StatusAccepted)
	})
	http.HandleFunc("/v1/roster", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		var ro showback.Roster
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&ro); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = enc.Encode(map[string]any{"endpoint": "roster", "status": http.StatusAccepted, "roster": ro})
		w.WriteHeader(http.StatusAccepted)
	})
	fmt.Fprintln(os.Stderr, "fake-showback listening on", *addr)
	srv := &http.Server{Addr: *addr, ReadHeaderTimeout: 10 * time.Second}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
