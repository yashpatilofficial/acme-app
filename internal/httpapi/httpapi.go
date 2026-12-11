// Package httpapi is acme-api's HTTP surface: a tiny items API with RED metrics.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/yashpatilofficial/acme-app/internal/store"
)

// Items is the persistence the handlers need; *store.Store implements it.
type Items interface {
	CreateItem(ctx context.Context, name string, quantity int) (store.Item, error)
	GetItem(ctx context.Context, id int64) (store.Item, error)
	ListItems(ctx context.Context, limit int) ([]store.Item, error)
}

// Publisher emits the item.created event after a successful insert.
type Publisher interface {
	PublishItemCreated(ctx context.Context, it store.Item) error
}

type API struct {
	items   Items
	pub     Publisher
	version string
	log     *slog.Logger

	requests *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	publishF prometheus.Counter
}

func New(items Items, pub Publisher, version string, log *slog.Logger, reg prometheus.Registerer) *API {
	a := &API{
		items: items, pub: pub, version: version, log: log,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "acme_http_requests_total", Help: "HTTP requests by route, method and status code.",
		}, []string{"route", "method", "code"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "acme_http_request_duration_seconds",
			Help:    "HTTP request latency by route.",
			Buckets: []float64{.005, .01, .025, .05, .1, .2, .3, .5, 1, 2.5},
		}, []string{"route", "method"}),
		publishF: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "acme_event_publish_failures_total", Help: "item.created events that could not be published.",
		}),
	}
	reg.MustRegister(a.requests, a.latency, a.publishF)
	return a
}

func (a *API) Router() http.Handler {
	r := chi.NewRouter()
	r.Use(middleware.RequestID, middleware.Recoverer, a.observe) // no RealIP: client IPs come from the mesh, never from headers
	r.Use(middleware.Timeout(10 * time.Second))
	r.Get("/version", a.getVersion)
	r.Route("/items", func(r chi.Router) {
		r.Get("/", a.listItems)
		r.Post("/", a.createItem)
		r.Get("/{id}", a.getItem)
	})
	return r
}

// observe records RED metrics and adds the serving version (visible during canaries) and request ID headers.
func (a *API) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		ww.Header().Set("X-Acme-Version", a.version)
		ww.Header().Set("X-Request-Id", middleware.GetReqID(r.Context()))
		next.ServeHTTP(ww, r)

		route := chi.RouteContext(r.Context()).RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		a.requests.WithLabelValues(route, r.Method, strconv.Itoa(ww.Status())).Inc()
		a.latency.WithLabelValues(route, r.Method).Observe(time.Since(start).Seconds())
	})
}

type createRequest struct {
	Name     string `json:"name"`
	Quantity int    `json:"quantity"`
}

func (a *API) createItem(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" || len(req.Name) > 200 {
		writeError(w, http.StatusBadRequest, "name must be 1-200 characters")
		return
	}
	if req.Quantity < 0 {
		writeError(w, http.StatusBadRequest, "quantity must be >= 0")
		return
	}

	it, err := a.items.CreateItem(r.Context(), req.Name, req.Quantity)
	if err != nil {
		a.log.Error("create item", "err", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "could not store item")
		return
	}
	// The row is committed; a publish failure is counted and alerted on rather than failing the request.
	if err := a.pub.PublishItemCreated(r.Context(), it); err != nil {
		a.publishF.Inc()
		a.log.Error("publish item.created", "id", it.ID, "err", err, "request_id", middleware.GetReqID(r.Context()))
	}
	writeJSON(w, http.StatusCreated, it)
}

func (a *API) getItem(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "id must be a positive integer")
		return
	}
	it, err := a.items.GetItem(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "item not found")
		return
	}
	if err != nil {
		a.log.Error("get item", "id", id, "err", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "could not read item")
		return
	}
	writeJSON(w, http.StatusOK, it)
}

func (a *API) listItems(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 500 {
			writeError(w, http.StatusBadRequest, "limit must be 1-500")
			return
		}
		limit = n
	}
	items, err := a.items.ListItems(r.Context(), limit)
	if err != nil {
		a.log.Error("list items", "err", err, "request_id", middleware.GetReqID(r.Context()))
		writeError(w, http.StatusInternalServerError, "could not list items")
		return
	}
	if items == nil {
		items = []store.Item{}
	}
	writeJSON(w, http.StatusOK, items)
}

func (a *API) getVersion(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"service": "acme-api", "version": a.version})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
