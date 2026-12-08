package iceberg

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/datazip-inc/olake/destination/destinationtest"
	"github.com/datazip-inc/olake/destination/iceberg/proto"
)

// sharedJVM connects a test to the writer JVM every unit test shares, with the client options startServer uses. Get
// the JVM ready first with testhandler's Destination(destinationtest.IcebergJVM), which also gives the test a namespace.
func sharedJVM(t *testing.T) *serverInstance {
	conn, err := grpc.NewClient(destinationtest.IcebergJVMAddr(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return &serverInstance{
		client:           proto.NewRecordIngestServiceClient(conn),
		arrowClient:      proto.NewArrowIngestServiceClient(conn),
		tableIndexClient: proto.NewTableIndexServiceClient(conn),
		conn:             conn,
		defaultServerID:  "shared",
	}
}
