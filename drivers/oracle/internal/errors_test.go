package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/datazip-inc/olake/utils/errs"
	"github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		err  error
		want errs.Failure
	}{
		{
			name: "a mapped Oracle error number names its category",
			err:  fmt.Errorf("failed to ping database: %w", &network.OracleError{ErrCode: 1017}),
			want: errs.Failure{
				Category:     errs.AuthFailed,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "1017",
				Component:    "oracle",
			},
		},
		{
			name: "an unmapped Oracle error number keeps its code, unclassified",
			err:  fmt.Errorf("failed to scan record: %w", &network.OracleError{ErrCode: 99999}),
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "99999",
				Component:    "oracle",
			},
		},
		{
			name: "a connection a deadline broke is a timeout",
			err:  fmt.Errorf("failed to retrieve chunks: %w", network.ErrConnReset),
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "connection_break_on_timeout",
				Component:    "oracle",
			},
		},
		{
			name: "an error that is not Oracle's is left to the shared rules",
			err:  fmt.Errorf("failed to ping database: %w", context.DeadlineExceeded),
			want: errs.Failure{
				Category:     errs.Timeout,
				ClassifiedBy: errs.ClassifiedByStdlib,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, errs.From(errs.Classify(tc.err)))
		})
	}
}
