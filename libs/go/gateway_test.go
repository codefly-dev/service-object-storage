package objectstorage_test

import (
	"context"
	"net"
	"testing"

	"github.com/codefly-dev/core/resources"

	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	objectstorage "github.com/codefly-dev/service-object-storage/libs/go"
)

// recordingGateway is a real gRPC ObjectStorage server that reports the auth
// metadata it was called with, so the dial's credentials are observed on the
// wire rather than inspected in the seam.
type recordingGateway struct {
	storagev1.UnimplementedObjectStorageServer
	got chan []string
}

func (g *recordingGateway) Delete(ctx context.Context, _ *storagev1.DeleteRequest) (*storagev1.DeleteResult, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	g.got <- md.Get("x-codefly-token")
	return &storagev1.DeleteResult{}, nil
}

func serveGateway(t *testing.T) (addr string, tokens <-chan []string) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gw := &recordingGateway{got: make(chan []string, 1)}
	srv := grpc.NewServer()
	storagev1.RegisterObjectStorageServer(srv, gw)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String(), gw.got
}

// The gateway rejects every call that carries no token, so the credential has to
// ride on the RPC itself, not just on the handshake.
func TestOpenGatewayPresentsTheTokenOnEveryCall(t *testing.T) {
	addr, tokens := serveGateway(t)
	t.Setenv(resources.EnvironmentPrefix, resources.LocalEnvironment().Name)
	client, cc, err := objectstorage.OpenGateway(context.Background(), addr, "s3cret")
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	if _, err := client.Delete(context.Background(), &storagev1.DeleteRequest{Key: "k"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := <-tokens; len(got) != 1 || got[0] != "s3cret" {
		t.Fatalf("x-codefly-token = %v, want [s3cret]", got)
	}
}

// A deployed cell publishes no token and runs the gateway anonymous, so an empty
// token must send no header rather than an empty one the gateway would reject.
func TestOpenGatewayWithoutATokenSendsNoHeader(t *testing.T) {
	addr, tokens := serveGateway(t)
	t.Setenv(resources.EnvironmentPrefix, resources.LocalEnvironment().Name)
	client, cc, err := objectstorage.OpenGateway(context.Background(), addr, "")
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })

	if _, err := client.Delete(context.Background(), &storagev1.DeleteRequest{Key: "k"}); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if got := <-tokens; len(got) != 0 {
		t.Fatalf("x-codefly-token = %v, want none", got)
	}
}

// Stored bytes and the token cross this connection, so it is held to the
// authority client library's transport rule: plaintext to a routable address
// is refused by the rule's reason, and loopback only in the local environment.
func TestOpenGatewayRefusesPlaintextOutsideTheTransportRule(t *testing.T) {
	t.Setenv(resources.EnvironmentPrefix, "production")
	for _, addr := range []string{"203.0.113.7:9000", "127.0.0.1:9000"} {
		if _, cc, err := objectstorage.OpenGateway(context.Background(), addr, "s3cret"); err == nil {
			_ = cc.Close()
			t.Fatalf("Dial(%s) outside local was admitted in plaintext", addr)
		}
	}
}
