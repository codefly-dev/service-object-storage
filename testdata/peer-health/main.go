// Command peer-health checks the gateway from a separate Docker network using
// core's gRPC health check. A routing test needs no bucket credentials.
package main

import (
	"context"
	"log"
	"os"

	basev1 "github.com/codefly-dev/core/generated/go/codefly/base/v1"
	"github.com/codefly-dev/core/readiness"
	"github.com/codefly-dev/core/resources"
	"github.com/codefly-dev/core/standards"
	storagev1 "github.com/codefly-dev/service-object-storage/gen/codefly/storage/v1"
)

func main() {
	probe := &resources.Probe{Kind: resources.ProbeKindGRPCHealth, Service: storagev1.ObjectStorage_ServiceDesc.ServiceName}
	wire, err := probe.Proto(standards.GRPC)
	if err != nil {
		log.Fatal(err)
	}
	req := &resources.ReadinessRequirement{Endpoint: standards.GRPC, API: standards.GRPC, Probe: wire, Declared: true}
	result := readiness.Check(context.Background(), req, readiness.Target{Address: os.Args[1]})
	if result.GetOutcome() != basev1.ProbeOutcome_PROBE_OUTCOME_PASSED {
		log.Fatal(result)
	}
}
