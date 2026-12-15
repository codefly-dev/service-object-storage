// Command peer-read is a wire-level test consumer on the local Docker bridge.
// The parent sends its disposable caller token on stdin, never in the command.
package main

import (
	"context"
	"io"
	"log"
	"os"
	"time"

	"github.com/codefly-dev/core/callertoken"
	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	token, err := io.ReadAll(os.Stdin)
	if err != nil || len(token) == 0 {
		log.Fatal("missing gateway credential")
	}
	conn, err := grpc.NewClient(os.Args[1], grpc.WithTransportCredentials(insecure.NewCredentials()), callertoken.DialOption(string(token)))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := storagev1.NewObjectStorageClient(conn).Get(ctx, &storagev1.GetRequest{Key: os.Args[2]})
	if err != nil {
		log.Fatal(err)
	}
	for {
		msg, err := stream.Recv()
		if err == io.EOF {
			return
		}
		if err != nil {
			log.Fatal(err)
		}
		if _, err = os.Stdout.Write(msg.GetData()); err != nil {
			log.Fatal(err)
		}
	}
}
