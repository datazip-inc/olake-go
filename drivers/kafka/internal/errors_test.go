package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/datazip-inc/olake/utils/errs"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// cause is what franz-go hands back; a *kerr.Error is the broker's protocol error code.
		cause error
		want  errs.Failure
	}{
		{
			name:  "a protocol error code in the table takes its category",
			cause: kerr.SaslAuthenticationFailed,
			want: errs.Failure{
				Category:     errs.AuthFailed,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "58",
				Component:    "kafka",
			},
		},
		{
			name:  "a protocol error code outside the table stays unclassified with its code",
			cause: kerr.InvalidProducerEpoch,
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "47",
				Component:    "kafka",
			},
		},
		{
			name:  "an error that is not Kafka's is left to the shared rules",
			cause: context.Canceled,
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", tc.cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}
