package agnt5

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

func TestOTLPExportNeedsTheGenericEndpoint(t *testing.T) {
	env := func(vars map[string]string) func(string) string {
		return func(name string) string { return vars[name] }
	}
	cases := []struct {
		name     string
		vars     map[string]string
		endpoint string
		off      otlpExportOff
	}{
		{"unset", nil, "", otlpExportNoEndpoint},
		{"blank", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "  "}, "", otlpExportNoEndpoint},
		{"per-signal only", map[string]string{"OTEL_EXPORTER_OTLP_LOGS_ENDPOINT": "http://c:4317", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://c:4317"}, "", otlpExportNoEndpoint},
		{"set", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": " http://c:4317 "}, "http://c:4317", otlpExportOn},
		{"disabled", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://c:4317", "OTEL_SDK_DISABLED": "true"}, "", otlpExportDisabled},
		{"disabled upper case", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://c:4317", "OTEL_SDK_DISABLED": "TRUE"}, "", otlpExportDisabled},
		{"disabled mixed case", map[string]string{"OTEL_SDK_DISABLED": " True "}, "", otlpExportDisabled},
		// The OpenTelemetry spec treats anything other than "true" as false.
		{"disabled false", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://c:4317", "OTEL_SDK_DISABLED": "false"}, "http://c:4317", otlpExportOn},
		{"disabled one", map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://c:4317", "OTEL_SDK_DISABLED": "1"}, "http://c:4317", otlpExportOn},
	}
	for _, tc := range cases {
		endpoint, off := otlpExportEndpoint(env(tc.vars))
		if endpoint != tc.endpoint || off != tc.off {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", tc.name, endpoint, off, tc.endpoint, tc.off)
		}
	}
}

func TestTelemetryExportsNothingWithoutAnEndpoint(t *testing.T) {
	clearOTLPEndpointEnv(t)
	t.Setenv("OTEL_SDK_DISABLED", "")
	// A per-signal endpoint alone does not turn export on.
	collector := startLocalTraceCollector(t)
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://"+collector.addr)
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "http://"+collector.addr)
	warnings := &bytes.Buffer{}
	worker := NewWorker("service")
	worker.warnWriter = warnings
	worker.initializeTelemetry(context.Background())
	worker.initializeTelemetry(context.Background())
	t.Cleanup(worker.shutdownTelemetry)
	if worker.telemetry != nil {
		t.Fatal("telemetry export started with no OTEL_EXPORTER_OTLP_ENDPOINT")
	}
	lines := strings.Split(strings.TrimSpace(warnings.String()), "\n")
	if len(lines) != 1 || !strings.HasPrefix(lines[0], "[WARN] agnt5 ") || !strings.Contains(lines[0], "OTEL_EXPORTER_OTLP_ENDPOINT is not set") {
		t.Fatalf("warnings = %q, want one line saying export is off", warnings.String())
	}
}

func TestTelemetryOTELSDKDisabledTurnsExportOff(t *testing.T) {
	collector := startLocalTraceCollector(t)
	clearOTLPEndpointEnv(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://"+collector.addr)
	t.Setenv("OTEL_SDK_DISABLED", "True")
	warnings := &bytes.Buffer{}
	worker := NewWorker("service")
	worker.warnWriter = warnings
	worker.initializeTelemetry(context.Background())
	t.Cleanup(worker.shutdownTelemetry)
	if worker.telemetry != nil {
		t.Fatal("telemetry export started with OTEL_SDK_DISABLED=true")
	}
	if warnings.Len() != 0 {
		t.Fatalf("turning export off on purpose warned: %q", warnings.String())
	}
}

// firstBytesFromExport points the worker at a raw TCP listener, emits a log
// and returns the first bytes the exporter sends, which show whether it
// speaks TLS or plaintext HTTP/2.
func firstBytesFromExport(t *testing.T, scheme string) []byte {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan []byte, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		buf := make([]byte, 16)
		n, _ := io.ReadAtLeast(conn, buf, 3)
		received <- buf[:n]
	}()
	clearOTLPEndpointEnv(t)
	t.Setenv("OTEL_SDK_DISABLED", "")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", scheme+"://"+listener.Addr().String())
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	worker := NewWorker("service")
	worker.warnWriter = io.Discard
	worker.initializeTelemetry(context.Background())
	if worker.telemetry == nil {
		_ = listener.Close()
		t.Fatalf("telemetry export did not start for a %s endpoint", scheme)
	}
	worker.telemetry.emit(context.Background(), "INFO", "hello", "run-1", nil)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = worker.telemetry.provider.ForceFlush(ctx)
	}()
	var first []byte
	select {
	case first = <-received:
	case <-time.After(10 * time.Second):
		t.Fatalf("exporter never connected to the %s endpoint", scheme)
	}
	_ = listener.Close()
	// The export cannot succeed, so give shutdown only a moment to give up.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_ = worker.telemetry.provider.Shutdown(ctx)
	return first
}

func TestTelemetryHTTPSEndpointUsesTLS(t *testing.T) {
	first := firstBytesFromExport(t, "https")
	// A TLS record starts with content type 22 (handshake), version 3.x.
	if len(first) < 2 || first[0] != 0x16 || first[1] != 0x03 {
		t.Fatalf("first bytes to an https endpoint = %q, want a TLS handshake", first)
	}
}

func TestTelemetryHTTPEndpointStaysPlaintext(t *testing.T) {
	first := firstBytesFromExport(t, "http")
	if !bytes.HasPrefix(first, []byte("PRI * HTTP/2.0")) {
		t.Fatalf("first bytes to an http endpoint = %q, want the plaintext HTTP/2 preface", first)
	}
}
