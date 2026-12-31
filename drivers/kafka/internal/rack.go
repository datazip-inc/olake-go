package driver

import (
	"sync"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils/logger"
	"github.com/twmb/franz-go/pkg/kgo"
)

// rackReporter logs the rack each partition is read from, and warns when it is not client_rack.
type rackReporter struct {
	clientRack string
	brokers    sync.Map // partition -> broker it was last read from
}

func (r *rackReporter) OnFetchBatchRead(broker kgo.BrokerMetadata, topic string, partition int32, _ kgo.FetchBatchMetrics) {
	// runs for every batch: log only the first read and a move to another broker
	previous, _ := r.brokers.Swap(types.PartitionKey{Topic: topic, Partition: partition}, broker.NodeID)
	switch {
	case previous == broker.NodeID:
		// same broker as the last batch: nothing to log
	case broker.Rack == nil:
		logger.Warnf("reading topic %s partition %d from broker %d, which has no broker.rack set: it cannot match client_rack [%s]", topic, partition, broker.NodeID, r.clientRack)
	case *broker.Rack == r.clientRack:
		logger.Infof("reading topic %s partition %d from client_rack [%s]", topic, partition, r.clientRack)
	default:
		logger.Warnf("reading topic %s partition %d from rack [%s], not client_rack [%s]: check client_rack, broker.rack and replica.selector.class", topic, partition, *broker.Rack, r.clientRack)
	}
}
