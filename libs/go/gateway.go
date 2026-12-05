package objectstorage

import (
	"context"
	"io"

	"github.com/codefly-dev/authority/libraries/authority-client/go/host"
	"github.com/codefly-dev/core/callertoken"
	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
	"google.golang.org/grpc"
)

// OpenGateway opens a generated object-storage client for an SDK-resolved
// endpoint. The shared host policy selects verified TLS or an admitted
// local/mesh transport. A nonempty gateway token accompanies each RPC.
// Close the returned connection when finished with the client.
func OpenGateway(ctx context.Context, endpoint, token string) (storagev1.ObjectStorageClient, io.Closer, error) {
	target, transport, err := host.Endpoint(ctx, endpoint)
	if err != nil {
		return nil, nil, err
	}
	options := host.DialOptions(transport)
	if token != "" {
		options = append(options, callertoken.DialOption(token))
	}
	conn, err := grpc.NewClient(target, options...)
	if err != nil {
		return nil, nil, err
	}
	return storagev1.NewObjectStorageClient(conn), conn, nil
}
