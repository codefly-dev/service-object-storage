package objectstorage

import (
	"context"
	"io"

	"github.com/codefly-dev/authority/libraries/authority-client/go/host"
	"github.com/codefly-dev/core/callertoken"
	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
)

// OpenGateway opens a generated object-storage client for an SDK-resolved
// endpoint. The shared host policy selects verified TLS or an admitted
// local/mesh transport. A nonempty gateway token accompanies each RPC.
// Close the returned connection when finished with the client.
func OpenGateway(ctx context.Context, endpoint, token string) (storagev1.ObjectStorageClient, io.Closer, error) {
	var options host.RPCOptions
	if token != "" {
		options.Credentials = callertoken.PerRPCCredentials(token)
	}
	conn, err := host.DialEndpoint(ctx, endpoint, options)
	if err != nil {
		return nil, nil, err
	}
	return storagev1.NewObjectStorageClient(conn), conn, nil
}
