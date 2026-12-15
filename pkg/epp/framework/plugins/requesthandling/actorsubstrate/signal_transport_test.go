/*
Copyright 2026 The llm-d Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package actorsubstrate

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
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

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

type topology2SignalTestServer interface{}

type failingSignalTransport struct {
	err      error
	attempts chan time.Time
}

func (f *failingSignalTransport) Publish(context.Context, *Topology2SignalRequest) (*Topology2SignalResponse, error) {
	f.attempts <- time.Now()
	return nil, f.err
}

func TestQueuedSignalTransportBacksOffPermanentFailure(t *testing.T) {
	transport := &failingSignalTransport{
		err:      status.Error(codes.PermissionDenied, "not authorized"),
		attempts: make(chan time.Time, 3),
	}
	queued := newQueuedSignalTransport(transport, time.Second)
	queued.retryMin = time.Millisecond
	queued.retryMax = 25 * time.Millisecond
	require.True(t, queued.enqueue(&Topology2SignalRequest{Id: "signal-a", Sequence: 1}))

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	go queued.run(ctx, func(error) {})
	first := <-transport.attempts
	second := <-transport.attempts
	cancel()
	require.GreaterOrEqual(t, second.Sub(first), 20*time.Millisecond)
}

func TestPermanentSignalErrorClassification(t *testing.T) {
	require.True(t, isPermanentSignalError(status.Error(codes.Unauthenticated, "expired")))
	require.True(t, isPermanentSignalError(status.Error(codes.InvalidArgument, "bad signal")))
	require.False(t, isPermanentSignalError(status.Error(codes.Unavailable, "retry")))
	require.False(t, isPermanentSignalError(context.DeadlineExceeded))
}

func TestGRPCSignalTransportUsesMutualTLSAndRoundTrips(t *testing.T) {
	ca, caKey, caPEM := testCA(t)
	serverCert, _ := testLeaf(t, ca, caKey, "ate-api.test", true)
	clientCert, clientBundle := testLeaf(t, ca, caKey, "router.test", false)
	_ = clientCert
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.pem")
	bundleFile := filepath.Join(dir, "client.pem")
	require.NoError(t, os.WriteFile(caFile, caPEM, 0o600))
	require.NoError(t, os.WriteFile(bundleFile, clientBundle, 0o600))

	clientCAs := x509.NewCertPool()
	require.True(t, clientCAs.AppendCertsFromPEM(caPEM))
	serverTLS := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{serverCert},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCAs,
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(serverTLS)))
	server.RegisterService(&grpc.ServiceDesc{
		ServiceName: "substrate.ateapi.v1.Control",
		HandlerType: (*topology2SignalTestServer)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "ApplyTopology2Signal", Handler: func(_ any, ctx context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			request := new(Topology2SignalRequest)
			if err := decode(request); err != nil {
				return nil, err
			}
			return &Topology2SignalResponse{ExpectedSequence: request.GetSequence() + 1}, nil
		}}},
	}, struct{}{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	clientTLS, err := clientTLSConfig(caFile, "ate-api.test", bundleFile)
	require.NoError(t, err)
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(clientTLS)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	response, err := (&grpcSignalTransport{conn: conn}).Publish(t.Context(), &Topology2SignalRequest{Id: "signal-a", Sequence: 7})
	require.NoError(t, err)
	require.EqualValues(t, 8, response.GetExpectedSequence())
}

func testCA(t *testing.T) (*x509.Certificate, *rsa.PrivateKey, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func testLeaf(t *testing.T, ca *x509.Certificate, caKey *rsa.PrivateKey, name string, server bool) (tls.Certificate, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	usage := []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	if server {
		usage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name}, DNSNames: []string{name}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: usage}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER := x509.MarshalPKCS1PrivateKey(key)
	bundle := append(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: keyDER})...)
	certificate, err := tls.X509KeyPair(bundle, bundle)
	require.NoError(t, err)
	return certificate, bundle
}
