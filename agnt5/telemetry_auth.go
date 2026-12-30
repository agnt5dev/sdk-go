package agnt5

import (
	"context"
	"net/url"
	"strings"

	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// telemetryAuth puts the worker's runtime token on its telemetry. Traces and
// logs go to AGNT5 through the host the worker's runtime calls go to, so they
// carry the same short-lived token. It never goes to another host, such as a
// collector of the user's own, or over plaintext.
type telemetryAuth struct{ worker *Worker }

// GetRequestMetadata implements credentials.PerRPCCredentials. An export that
// can't have the token still goes out, for the collector to judge.
func (a telemetryAuth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	request, ok := credentials.RequestInfoFromContext(ctx)
	if !ok || request.AuthInfo == nil || credentials.CheckSecurityLevel(request.AuthInfo, credentials.PrivacyAndIntegrity) != nil {
		return nil, nil
	}
	// One set in OTEL_EXPORTER_OTLP_HEADERS is the user's choice.
	if headers, ok := metadata.FromOutgoingContext(ctx); ok && len(headers.Get("authorization")) > 0 {
		return nil, nil
	}
	if len(uri) == 0 {
		return nil, nil
	}
	collector, err := url.Parse(uri[0])
	if err != nil {
		return nil, nil
	}
	token := a.worker.runtimeTokenFor(collector.Hostname())
	if token == nil {
		return nil, nil
	}
	header, err := token.GetRequestMetadata(ctx, uri...)
	if err != nil {
		return nil, nil
	}
	return header, nil
}

// RequireTransportSecurity returns false so a plaintext collector still works;
// GetRequestMetadata gives it no token.
func (telemetryAuth) RequireTransportSecurity() bool { return false }

// runtimeTokenFor returns what signs the worker's runtime calls if they go to
// host, or nil. A worker still getting its first token holds the lock, so the
// first exports wait for it.
func (w *Worker) runtimeTokenFor(host string) credentials.PerRPCCredentials {
	w.externalMu.Lock()
	defer w.externalMu.Unlock()
	runtime, err := coordinatorDialConfigFromEndpoint(w.coordinatorEndpoint)
	// The port may differ: AGNT5 serves the runtime and telemetry on several
	// ports of one host.
	if err != nil || host == "" || !strings.EqualFold(runtime.serverName, host) {
		return nil
	}
	if session := w.externalSession; session != nil {
		session.mu.Lock()
		defer session.mu.Unlock()
		// A token bound to the worker's certificate is good only on the
		// connection that presents it.
		if session.identity != nil {
			return nil
		}
		return session
	}
	if w.hostedToken != nil {
		return w.hostedToken
	}
	return nil
}
