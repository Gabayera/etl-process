package health

import (
	"context"
	"fmt"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type Handler struct {
	Pinger   func(context.Context) error
	Registry *prometheus.Registerer
}

func (h *Handler) Routes() *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "ok")
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if h.Pinger == nil {
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "ready")
			return
		}

		if err := h.Pinger(r.Context()); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprintf(w, "not ready: %v", err)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprint(w, "ready")
	})

	var gatherer prometheus.Gatherer
	if h.Registry != nil {
		gatherer, _ = (*h.Registry).(prometheus.Gatherer)
	}

	mux.Handle("GET /metrics", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if gatherer == nil {
			http.Error(w, "metrics registry does not implement prometheus.Gatherer",
				http.StatusInternalServerError)
			return
		}

		promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}).ServeHTTP(w, r)
	}))

	return mux
}
