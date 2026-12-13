package push

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	domain "github.com/Kirill1705/m3305_vikhrenko_go/internal/domain/trip"
)

type Client struct {
	endpoint string
	http     *http.Client
	tracer   trace.Tracer
}

type request struct {
	RequestID   uuid.UUID         `json:"request_id"`
	RecipientID uuid.UUID         `json:"recipient_id"`
	Kind        string            `json:"kind"`
	Data        map[string]string `json:"data"`
}

func New(baseURL string, timeout time.Duration, tracer trace.Tracer) *Client {
	client := &http.Client{
		Transport:     &http.Transport{},
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{endpoint: strings.TrimRight(baseURL, "/") + "/api/v1/push", http: client, tracer: tracer}
}

func (client *Client) RequestPosition(ctx context.Context, trip domain.StaleTrip) (err error) {
	ctx, span := client.tracer.Start(ctx, "POST /api/v1/push", trace.WithSpanKind(trace.SpanKindClient))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()
	id, err := uuid.NewRandom()
	if err != nil {
		return fmt.Errorf("generate push request ID: %w", err)
	}
	body, err := json.Marshal(request{
		RequestID: id, RecipientID: trip.DriverID, Kind: "REQUEST_POSITION",
		Data: map[string]string{"trip_id": trip.TripID.String()},
	})
	if err != nil {
		return fmt.Errorf("encode push request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, client.endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build push request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	propagation.TraceContext{}.Inject(ctx, propagation.HeaderCarrier(req.Header))
	resp, err := client.http.Do(req)
	if err != nil {
		return fmt.Errorf("send push request: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			err = errors.Join(err, fmt.Errorf("close push response: %w", closeErr))
		}
	}()
	span.SetAttributes(attribute.Int("http.response.status_code", resp.StatusCode))
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 4096)); err != nil {
		return fmt.Errorf("read push response: %w", err)
	}
	switch {
	case resp.StatusCode == http.StatusAccepted:
		return nil
	case resp.StatusCode >= 500:
		return fmt.Errorf("push service failure: HTTP %d", resp.StatusCode)
	case resp.StatusCode >= 400:
		return fmt.Errorf("push request rejected: HTTP %d", resp.StatusCode)
	default:
		return fmt.Errorf("unexpected push response: HTTP %d", resp.StatusCode)
	}
}

func (client *Client) Close() {
	client.http.CloseIdleConnections()
}
