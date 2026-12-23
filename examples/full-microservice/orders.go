package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/holligen/gmsf/middleware"
	"github.com/holligen/gmsf/resilience"
)

const (
	defaultMaxOrderBodyBytes = 1 << 20 // 1 MiB
	maxStoredOrders          = 10_000
)

var errOrderStoreFull = errors.New("order store capacity reached")

// Order represents a simplified domain entity managed by the example service.
type Order struct {
	ID         string    `json:"id"`
	Item       string    `json:"item"`
	Quantity   int       `json:"quantity"`
	Status     string    `json:"status"`
	RequestID  string    `json:"request_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	Reconciled bool      `json:"reconciled"`
}

type orderStore struct {
	mu     sync.RWMutex
	seq    atomic.Int64
	orders map[string]Order
}

func newOrderStore() *orderStore {
	return &orderStore{
		orders: make(map[string]Order),
	}
}

func (s *orderStore) create(item string, qty int, reqID string) (Order, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.orders) >= maxStoredOrders {
		evicted := false
		for k, existing := range s.orders {
			if existing.Reconciled {
				delete(s.orders, k)
				evicted = true
				break
			}
		}
		if !evicted {
			return Order{}, errOrderStoreFull
		}
	}

	id := fmt.Sprintf("ord-%04d", s.seq.Add(1))
	ord := Order{
		ID:        id,
		Item:      item,
		Quantity:  qty,
		Status:    "confirmed",
		RequestID: reqID,
		CreatedAt: time.Now().UTC(),
	}
	s.orders[id] = ord
	return ord, nil
}

func (s *orderStore) get(id string) (Order, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ord, ok := s.orders[id]
	return ord, ok
}

func (s *orderStore) list() []Order {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Order, 0, len(s.orders))
	for _, ord := range s.orders {
		out = append(out, ord)
	}
	return out
}

func (s *orderStore) reconcilePending() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	updated := 0
	for id, ord := range s.orders {
		if !ord.Reconciled {
			ord.Reconciled = true
			s.orders[id] = ord
			updated++
		}
	}
	return updated
}

func registerOrderRoutes(
	mux *http.ServeMux,
	store *orderStore,
	limiter *resilience.RateLimiter,
	breaker *resilience.CircuitBreaker,
	retryer *resilience.Retryer,
) {
	type createOrderRequest struct {
		Item     string `json:"item"`
		Quantity int    `json:"quantity"`
	}

	mux.HandleFunc("POST /api/orders", func(w http.ResponseWriter, r *http.Request) {
		if !limiter.Allow() {
			writeJSONError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}

		var req createOrderRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			var maxBytesErr *http.MaxBytesError
			if errors.As(err, &maxBytesErr) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
				return
			}
			writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
			return
		}
		req.Item = strings.TrimSpace(req.Item)
		if req.Item == "" || req.Quantity <= 0 {
			writeJSONError(w, http.StatusBadRequest, "item and positive quantity are required")
			return
		}

		var created Order
		err := breaker.Execute(r.Context(), func(ctx context.Context) error {
			return retryer.Do(ctx, func(ctx context.Context) error {
				var storeErr error
				created, storeErr = store.create(req.Item, req.Quantity, middleware.RequestIDFromContext(ctx))
				if errors.Is(storeErr, errOrderStoreFull) {
					return resilience.Permanent(storeErr)
				}
				return storeErr
			})
		})
		if errors.Is(err, errOrderStoreFull) {
			writeJSONError(w, http.StatusInsufficientStorage, err.Error())
			return
		}
		if errors.Is(err, resilience.ErrCircuitOpen) {
			writeJSONError(w, http.StatusServiceUnavailable, "downstream payment circuit open")
			return
		}
		if err != nil {
			writeJSONError(w, http.StatusBadGateway, err.Error())
			return
		}

		writeJSON(w, http.StatusCreated, created)
	})

	mux.HandleFunc("GET /api/orders", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"orders":        store.list(),
			"breaker_state": breaker.State().String(),
		})
	})

	mux.HandleFunc("GET /api/orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		ord, ok := store.get(r.PathValue("id"))
		if !ok {
			writeJSONError(w, http.StatusNotFound, "order not found")
			return
		}
		writeJSON(w, http.StatusOK, ord)
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
