package agnt5

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	collectorlogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

// startAuthCollector serves OTLP on 127.0.0.1, over TLS when secure, and
// reports each export's authorization values by signal.
func startAuthCollector(t *testing.T, secure bool) (endpoint string, received chan [2]string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	received = make(chan [2]string, 10)
	record := func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		signal := "logs"
		if _, ok := request.(*collectortrace.ExportTraceServiceRequest); ok {
			signal = "traces"
		}
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) > 1 {
			t.Errorf("%s export carries %d authorization values", signal, len(values))
		}
		received <- [2]string{signal, append(values, "")[0]}
		return handler(ctx, request)
	}
	options, scheme := []grpc.ServerOption{grpc.UnaryInterceptor(record)}, "http"
	if secure {
		certificate := trustedLoopbackCertificate(t)
		options, scheme = append(options, grpc.Creds(credentials.NewServerTLSFromCert(&certificate))), "https"
	}
	server := grpc.NewServer(options...)
	collectorlogs.RegisterLogsServiceServer(server, &localLogCollector{received: make(chan *collectorlogs.ExportLogsServiceRequest, 10)})
	collectortrace.RegisterTraceServiceServer(server, &localTraceCollector{received: make(chan *collectortrace.ExportTraceServiceRequest, 10)})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return scheme + "://" + listener.Addr().String(), received
}

// trustedLoopbackCertificate makes a certificate for 127.0.0.1 that the
// exporters trust through the standard OTLP setting.
func trustedLoopbackCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "collector"}, IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", file)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestTelemetryCarriesTheRuntimeToken(t *testing.T) {
	hosted := func(w *Worker) {
		w.hostedToken = &hostedWorkloadTokenSource{now: time.Now, token: "hosted", expiresAt: time.Now().Add(time.Hour)}
	}
	selfHosted := func(w *Worker) {
		w.externalSession = &externalWorkerSession{token: "self-hosted", expiresAt: time.Now().Add(time.Hour)}
	}
	for _, test := range []struct {
		name    string
		secure  bool
		runtime string
		headers string
		sign    func(*Worker)
		want    string
	}{
		{name: "hosted worker", secure: true, runtime: "https://127.0.0.1", sign: hosted, want: "Bearer hosted"},
		{name: "self-hosted worker", secure: true, runtime: "https://127.0.0.1", sign: selfHosted, want: "Bearer self-hosted"},
		{name: "runtime on another port", secure: true, runtime: "http://127.0.0.1:3418", sign: hosted, want: "Bearer hosted"},
		{name: "collector on another host", secure: true, runtime: "https://runtime.example.com", sign: hosted},
		{name: "plaintext collector", runtime: "http://127.0.0.1", sign: hosted},
		{name: "worker without a token", secure: true, runtime: "https://127.0.0.1", sign: func(*Worker) {}},
		{name: "expired token", secure: true, runtime: "https://127.0.0.1", sign: func(w *Worker) {
			w.hostedToken = &hostedWorkloadTokenSource{now: time.Now, token: "old", expiresAt: time.Now().Add(-time.Minute)}
		}},
		{name: "certificate-bound token", secure: true, runtime: "https://127.0.0.1", sign: func(w *Worker) {
			w.externalSession = &externalWorkerSession{token: "bound", expiresAt: time.Now().Add(time.Hour), identity: &externalWorkerIdentity{}}
		}},
		{name: "user's own authorization", secure: true, runtime: "https://127.0.0.1", headers: "authorization=Basic%20mine", sign: hosted, want: "Basic mine"},
	} {
		t.Run(test.name, func(t *testing.T) {
			clearOTLPEndpointEnv(t)
			t.Setenv("OTEL_SDK_DISABLED", "")
			t.Setenv("OTEL_TRACES_EXPORTER", "")
			endpoint, received := startAuthCollector(t, test.secure)
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint)
			t.Setenv("OTEL_EXPORTER_OTLP_HEADERS", test.headers)
			worker := NewWorker("service", WithCoordinatorEndpoint(test.runtime))
			worker.initializeTelemetry(context.Background())
			// The token arrives after telemetry starts, as a hosted worker's does.
			test.sign(worker)
			worker.telemetry.emit(context.Background(), "INFO", "hello", "run-1", nil)
			_, span := worker.telemetry.tracer.Start(context.Background(), "span")
			span.End()
			worker.shutdownTelemetry()
			got := map[string]string{}
			for range 2 {
				select {
				case export := <-received:
					got[export[0]] = export[1]
				default:
				}
			}
			if len(got) != 2 || got["logs"] != test.want || got["traces"] != test.want {
				t.Fatalf("authorization by signal = %q, want %q on logs and traces", got, test.want)
			}
		})
	}
}
