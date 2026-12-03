// Package ingest implements the batch ingest API (ADR-0003).
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Jason-Omondi/fleet-stream/internal/ping"
	"github.com/Jason-Omondi/fleet-stream/internal/service"
)

// Producer is the part of *kgo.Client the handler uses.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Handler serves POST /pings. A batch is all or nothing: one invalid ping rejects it, and the reply
// comes only after the broker has acknowledged every record.
type Handler struct {
	Producer       Producer
	Topic          string
	MaxBatch       int
	MaxBodyBytes   int64
	ProduceTimeout time.Duration
	Log            *slog.Logger
	Now            func() time.Time // receiver clock for the clock-skew check
}

type pingProblems struct {
	Index  int               `json:"index"`
	Errors []ping.FieldError `json:"errors"`
}

type errorResponse struct {
	Error string         `json:"error"`
	Pings []pingProblems `json:"pings,omitempty"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	code := h.serve(w, r)
	requestsTotal.WithLabelValues(strconv.Itoa(code)).Inc()
	requestDuration.Observe(time.Since(start).Seconds())
}

// serve handles one request and returns the status code it wrote.
func (h *Handler) serve(w http.ResponseWriter, r *http.Request) int {
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/json" {
		return h.reject(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json", nil, 0)
	}

	raws, err := decodeArray(http.MaxBytesReader(w, r.Body, h.MaxBodyBytes))
	if err != nil {
		if maxErr := (*http.MaxBytesError)(nil); errors.As(err, &maxErr) {
			return h.reject(w, http.StatusRequestEntityTooLarge,
				fmt.Sprintf("request body is larger than %d bytes", h.MaxBodyBytes), nil, 0)
		}
		return h.reject(w, http.StatusBadRequest, "body must be a JSON array of pings: "+err.Error(), nil, 0)
	}
	switch {
	case len(raws) == 0:
		return h.reject(w, http.StatusBadRequest, "batch is empty", nil, 0)
	case len(raws) > h.MaxBatch:
		return h.reject(w, http.StatusBadRequest,
			fmt.Sprintf("batch has %d pings, the maximum is %d", len(raws), h.MaxBatch), nil, len(raws))
	}

	records, problems, err := h.toRecords(raws)
	if err != nil {
		h.Log.Error("encoding ping", "err", err)
		return h.reject(w, http.StatusInternalServerError, "internal error", nil, len(raws))
	}
	if len(problems) > 0 {
		return h.reject(w, http.StatusBadRequest,
			fmt.Sprintf("%d of %d pings are invalid", len(problems), len(raws)), problems, len(raws))
	}

	// A partial failure may leave some records stored; the client retries the whole batch and the
	// consumer dedupes on event_id.
	ctx, cancel := context.WithTimeout(r.Context(), h.ProduceTimeout)
	defer cancel()
	produceStart := time.Now()
	err = h.Producer.ProduceSync(ctx, records...).FirstErr()
	produceDuration.Observe(time.Since(produceStart).Seconds())
	if err != nil {
		h.Log.Warn("produce failed, batch rejected with 503", "pings", len(records), "err", err)
		w.Header().Set("Retry-After", "1")
		return h.reject(w, http.StatusServiceUnavailable, "the event log did not acknowledge the batch; retry", nil, len(raws))
	}

	pingsTotal.WithLabelValues("accepted").Add(float64(len(records)))
	service.WriteJSON(w, http.StatusOK, map[string]int{"accepted": len(records)})
	return http.StatusOK
}

// toRecords validates every ping and re-encodes the valid ones, so the topic holds only the canonical form.
func (h *Handler) toRecords(raws []json.RawMessage) ([]*kgo.Record, []pingProblems, error) {
	now := h.Now()
	records := make([]*kgo.Record, 0, len(raws))
	var problems []pingProblems
	for i, raw := range raws {
		p, err := ping.Decode(raw)
		if err == nil {
			err = p.ValidateAt(now)
		}
		if err != nil {
			problems = append(problems, pingProblems{Index: i, Errors: fieldErrors(err)})
			continue
		}
		value, err := json.Marshal(p)
		if err != nil {
			return nil, nil, err
		}
		records = append(records, &kgo.Record{Topic: h.Topic, Key: p.Key(), Value: value})
	}
	return records, problems, nil
}

// reject writes an error response and logs counts and reasons, never the body.
func (h *Handler) reject(w http.ResponseWriter, code int, msg string, problems []pingProblems, batchSize int) int {
	if batchSize > 0 {
		pingsTotal.WithLabelValues("rejected").Add(float64(batchSize))
	}
	if code != http.StatusServiceUnavailable { // 503 is logged with its cause
		h.Log.Info("batch rejected", "code", code, "reason", msg, "pings", batchSize, "invalid", len(problems))
	}
	service.WriteJSON(w, code, errorResponse{Error: msg, Pings: problems})
	return code
}

// decodeArray reads one JSON array and rejects anything after it.
func decodeArray(r io.Reader) ([]json.RawMessage, error) {
	dec := json.NewDecoder(r)
	var raws []json.RawMessage
	if err := dec.Decode(&raws); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("unexpected data after the array")
	}
	return raws, nil
}

func fieldErrors(err error) []ping.FieldError {
	if verr := (*ping.ValidationError)(nil); errors.As(err, &verr) {
		return verr.Problems
	}
	return []ping.FieldError{{Message: err.Error()}}
}
