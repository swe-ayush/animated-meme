package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"payment-orch/internal/domain"
	"payment-orch/internal/infrastructure"
	"payment-orch/internal/provider"
	"payment-orch/internal/service"
)

type api struct {
	db             *sql.DB
	paymentService service.PaymentService
}

type createRequest struct {
	MerchantID     string `json:"merchant_id"`
	ReferenceID    string `json:"ref_id"`
	IdempotencyKey string `json:"idempotency_key"`
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	PaymentMode    string `json:"payment_mode"`
}

func main() {
	loadEnvFile(".env")
	db, err := infrastructure.NewPostgresConnection()
	if err != nil {
		log.Fatal(err)
	}
	infrastructure.ConfigureDatabasePool(db)
	defer db.Close()
	migrationCtx, migrationCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err = infrastructure.RunMigrations(migrationCtx, db, infrastructure.MigrationDirectory()); err != nil {
		migrationCancel()
		log.Fatal(err)
	}
	migrationCancel()
	partitionCtx, partitionCancel := context.WithTimeout(context.Background(), 30*time.Second)
	err = infrastructure.EnsureFutureLedgerPartitions(partitionCtx, db, time.Now(), 12)
	partitionCancel()
	if err != nil {
		log.Fatal(err)
	}
	providerRepository := &infrastructure.ProviderStore{DB: db}
	seedCtx, seedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err = providerRepository.SeedMockProviders(seedCtx); err != nil {
		seedCancel()
		log.Fatal(err)
	}
	if weights, weightErr := providerRepository.RoutingWeights(seedCtx); weightErr == nil {
		_ = infrastructure.RedisSeedRoutingWeights(seedCtx, env("REDIS_ADDR", "localhost:6379"), weights)
	}
	seedCancel()
	payments := &infrastructure.PaymentStore{DB: db}
	providers := []provider.Provider{provider.NewMockRazorpay(mockBehavior("MOCK_RAZORPAY")), provider.NewMockStripe(mockBehavior("MOCK_STRIPE"))}
	providerInterval := envMillis("PROVIDER_MIN_INTERVAL_MS", 100*time.Millisecond)
	limiter := service.NewProviderRateLimiter(map[string]time.Duration{"RAZORPAY": providerInterval, "STRIPE": providerInterval})
	redisAddress := env("REDIS_ADDR", "localhost:6379")
	routingSignals := infrastructure.RedisRoutingStore{Address: redisAddress}
	paymentService := service.NewPaymentService(payments, providerRepository, service.NewProviderRoutingService(), service.NewProviderExecutionService(providers), limiter, routingSignals)
	a := &api{db: db, paymentService: paymentService}
	workerCtx, stopWorkers := context.WithCancel(context.Background())
	reconciler := service.NewReconciliationWorker(payments, providerRepository, providerRepository, providers, service.NewProviderRoutingService(), limiter, routingSignals, routingSignals)
	reconciler.Interval = envMillis("RECONCILE_INTERVAL_MS", 30*time.Second)
	workerDone := make(chan struct{})
	go func() { defer close(workerDone); reconciler.Run(workerCtx) }()
	partitionWorkerDone := make(chan struct{})
	go func() { defer close(partitionWorkerDone); infrastructure.RunLedgerPartitionMaintenance(workerCtx, db) }()
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/pay", a.createPayment)
	mux.HandleFunc("GET /api/pay/{id}", a.getPayment)
	mux.HandleFunc("GET /healthz", a.health)
	server := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Printf("payment API listening on %s", server.Addr)
	serverErr := make(chan error, 1)
	go func() { serverErr <- server.ListenAndServe() }()
	signalCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	select {
	case <-signalCtx.Done():
		stopWorkers()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("HTTP shutdown: %v", err)
		}
		<-workerDone
		<-partitionWorkerDone
	case err := <-serverErr:
		stopWorkers()
		<-workerDone
		<-partitionWorkerDone
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}
}

func loadEnvFile(path string) {
	file, err := os.Open(path)
	if err != nil {
		return
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(key) == "" {
			continue
		}
		key = strings.TrimSpace(key)
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, strings.TrimSpace(value))
		}
	}
}

func (a *api) createPayment(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	var in createRequest
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request")
		return
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request must contain one JSON object")
		return
	}
	p, err := a.paymentService.CreatePayment(r.Context(), &domain.Payment{MerchantID: in.MerchantID, ReferenceID: in.ReferenceID, IdempotencyKey: in.IdempotencyKey, Amount: in.Amount, Currency: in.Currency, Mode: in.PaymentMode})
	if errors.Is(err, infrastructure.ErrIdempotencyConflict) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if errors.Is(err, service.ErrInvalidPayment) {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "payment processing failed")
		return
	}
	writePayment(w, p)
}
func (a *api) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := a.paymentService.GetPayment(r.Context(), r.PathValue("id"))
	if err != nil {
		if errors.Is(err, service.ErrInvalidTransactionID) {
			writeError(w, http.StatusBadRequest, err.Error())
		} else if errors.Is(err, sql.ErrNoRows) {
			writeError(w, http.StatusNotFound, "payment not found")
		} else {
			writeError(w, http.StatusInternalServerError, "payment lookup failed")
		}
		return
	}
	writePayment(w, p)
}

func (a *api) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := a.db.PingContext(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
func writePayment(w http.ResponseWriter, p *domain.Payment) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"txn_id": p.ID, "ref_id": p.ReferenceID, "payment_status": p.Status, "amount": p.Amount, "currency": strings.TrimSpace(p.Currency), "payment_mode": p.Mode})
}
func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}
func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

// envMillis reads a duration in milliseconds. Zero is valid and disables provider pacing.
func envMillis(key string, fallback time.Duration) time.Duration {
	if millis, err := strconv.Atoi(os.Getenv(key)); err == nil && millis >= 0 {
		return time.Duration(millis) * time.Millisecond
	}
	return fallback
}

func mockBehavior(prefix string) provider.MockBehavior {
	latency := time.Duration(0)
	if millis, err := strconv.Atoi(os.Getenv(prefix + "_LATENCY_MS")); err == nil && millis > 0 {
		latency = time.Duration(millis) * time.Millisecond
	}
	return provider.MockBehavior{PaymentOutcome: env(prefix+"_OUTCOME", provider.OutcomeSuccess), StatusOutcome: os.Getenv(prefix + "_STATUS_OUTCOME"), Latency: latency}
}
