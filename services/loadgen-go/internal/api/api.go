// Package api implements the loadgen control API of §5.6:
//
//	POST   /api/v1/stress-test?rate=...&duration=...&profile=steady|burst  -> 202, 409 if a run is active
//	GET    /api/v1/status
//	DELETE /api/v1/stress-test                                             -> stop, back to background load
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/scipulse/scipulse/services/loadgen-go/internal/gen"
)

// Profiles accepted by POST /api/v1/stress-test.
const (
	ProfileSteady = gen.ProfileSteady
	ProfileBurst  = gen.ProfileBurst
)

// Controller is the generator as seen by the control API.
type Controller interface {
	// StartRun returns gen.ErrBusy while another run is active.
	StartRun(rate int, duration time.Duration, profile string) (gen.RunInfo, error)
	// StopRun stops the active run and flushes the producer buffer within ctx; false if none ran.
	StopRun(ctx context.Context) (bool, error)
	Status() gen.Status
}

// StressRequest is a validated POST /api/v1/stress-test request.
type StressRequest struct {
	Rate     int
	Duration time.Duration
	Profile  string
}

// ParseStressRequest validates the query parameters of POST /api/v1/stress-test.
func ParseStressRequest(q func(string) string) (StressRequest, error) {
	rate, err := strconv.Atoi(q("rate"))
	if err != nil || rate <= 0 {
		return StressRequest{}, fmt.Errorf("rate must be a positive integer (events per second), got %q", q("rate"))
	}
	duration, err := time.ParseDuration(q("duration"))
	if err != nil || duration <= 0 {
		return StressRequest{}, fmt.Errorf("duration must be a positive Go duration such as 60s, got %q", q("duration"))
	}
	profile := q("profile")
	if profile == "" {
		profile = ProfileSteady
	}
	if profile != ProfileSteady && profile != ProfileBurst {
		return StressRequest{}, fmt.Errorf("profile must be %q or %q, got %q", ProfileSteady, ProfileBurst, profile)
	}
	return StressRequest{Rate: rate, Duration: duration, Profile: profile}, nil
}

// Register adds the control routes to mux. flushTimeout bounds the producer flush on DELETE.
func Register(mux *http.ServeMux, ctrl Controller, flushTimeout time.Duration, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	mux.HandleFunc("POST /api/v1/stress-test", func(w http.ResponseWriter, r *http.Request) {
		req, err := ParseStressRequest(func(k string) string { return r.URL.Query().Get(k) })
		if err != nil {
			writeProblem(w, http.StatusBadRequest, "Invalid stress-test parameters", err.Error())
			return
		}
		info, err := ctrl.StartRun(req.Rate, req.Duration, req.Profile)
		switch {
		case errors.Is(err, gen.ErrBusy):
			writeProblem(w, http.StatusConflict, "Stress test already running", "stop it with DELETE /api/v1/stress-test or wait for it to finish")
		case err != nil:
			logger.Error("start stress test", "error", err)
			writeProblem(w, http.StatusInternalServerError, "Cannot start stress test", err.Error())
		default:
			writeJSON(w, http.StatusAccepted, info)
		}
	})
	mux.HandleFunc("GET /api/v1/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, ctrl.Status())
	})
	// DELETE is idempotent: it always answers 200 {"stopped": bool}; stopped=false means no run was
	// active. A flush failure (timeout) is reported as 500 but the run is stopped regardless.
	mux.HandleFunc("DELETE /api/v1/stress-test", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), flushTimeout)
		defer cancel()
		stopped, err := ctrl.StopRun(ctx)
		if err != nil {
			logger.Error("flush after stop", "error", err)
			writeProblem(w, http.StatusInternalServerError, "Run stopped, buffer flush failed", err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"stopped": stopped})
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeProblem writes an RFC 7807 problem document, the error format used across SciPulse services.
func writeProblem(w http.ResponseWriter, code int, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":   "about:blank",
		"title":  title,
		"status": code,
		"detail": detail,
	})
}
