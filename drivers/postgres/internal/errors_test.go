package driver

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/datazip-inc/olake/drivers/postgres/internal/postgrestest"
	"github.com/datazip-inc/olake/utils/errs"
	"github.com/datazip-inc/olake/utils/testutils/testhandler"
)

func TestClassify(t *testing.T) {
	testCases := []struct {
		name string
		// statement fails on the server with the error classified; without one, a canceled context is.
		statement string
		want      errs.Failure
	}{
		{
			name:      "a SQLSTATE in the table takes its category",
			statement: "SELECT * FROM missing",
			want: errs.Failure{
				Category:     errs.ObjectNotFound,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "42P01",
				Component:    "postgres",
			},
		},
		{
			name:      "a SQLSTATE outside the table stays unclassified with its code",
			statement: "SELECT 1/0",
			want: errs.Failure{
				Category:     errs.Unclassified,
				ClassifiedBy: errs.ClassifiedByDefault,
				Code:         "22012",
				Component:    "postgres",
			},
		},
		{
			name:      "a code raised in several places takes the category of the server function that raised it",
			statement: "SELECT * FROM pg_logical_slot_peek_changes('olake_missing_slot', NULL, NULL)",
			want: errs.Failure{
				Category:     errs.CDCPreconditionFailed,
				ClassifiedBy: errs.ClassifiedByVendor,
				Code:         "42704",
				Component:    "postgres",
			},
		},
		{
			name: "an error that is not PostgreSQL's is left to the shared rules",
			want: errs.Failure{
				Category:     errs.Canceled,
				ClassifiedBy: errs.ClassifiedByStdlib,
				Code:         "context_canceled",
			},
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := context.Canceled
			if tc.statement != "" {
				cause = postgrestest.Exec(t.Context(), testhandler.New(t).Database(postgrestest.Source), tc.statement)
				require.Error(t, cause)
			}

			// The path ReportFailure takes, with the cause wrapped the way the driver wraps it.
			got := errs.From(errs.Classify(fmt.Errorf("failed to read: %w", cause)))
			require.Equal(t, tc.want, errs.Failure{Category: got.Category, ClassifiedBy: got.ClassifiedBy, Code: got.Code, Component: got.Component})
		})
	}
}

func TestClassifyByRoutine(t *testing.T) {
	testCases := []struct {
		name string
		err  *pgconn.PgError
		want errs.Category
	}{
		{
			name: "slot invalidated, PostgreSQL 13 to 15",
			err:  &pgconn.PgError{Code: "55000", Routine: "StartLogicalReplication"},
			want: errs.CDCPositionLost,
		},
		{
			name: "slot invalidated, PostgreSQL 18",
			err:  &pgconn.PgError{Code: "55000", Routine: "ReplicationSlotAcquire"},
			want: errs.CDCPositionLost,
		},
		{
			name: "slot invalidated, PostgreSQL 16 and 17",
			err:  &pgconn.PgError{Code: "55000", Routine: "CreateDecodingContext"},
			want: errs.CDCPositionLost,
		},
		{
			name: "wal_level too low",
			err:  &pgconn.PgError{Code: "55000", Routine: "CheckLogicalDecodingRequirements"},
			want: errs.CDCPreconditionFailed,
		},
		{
			name: "WAL already removed",
			err:  &pgconn.PgError{Code: "58P01", Routine: "WalSndSegmentOpen"},
			want: errs.CDCPositionLost,
		},
		{
			name: "publication not visible to decoding",
			err:  &pgconn.PgError{Code: "42704", Routine: "get_publication_oid"},
			want: errs.CDCPreconditionFailed,
		},
		{
			name: "slot invalidated, on the first CDC run",
			err:  &pgconn.PgError{Code: "55000", Routine: "pg_replication_slot_advance"},
			want: errs.CDCPositionLost,
		},
		{
			name: "a code raised elsewhere keeps the code's own rule",
			err:  &pgconn.PgError{Code: "55000", Routine: "pg_current_wal_lsn"},
			want: errs.Unclassified,
		},
		{
			name: "no routine, as some forks send",
			err:  &pgconn.PgError{Code: "55000"},
			want: errs.Unclassified,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := errs.From(errs.Classify(fmt.Errorf("failed to start replication: %w", tc.err)))
			require.Equal(t, tc.want, got.Category)
			require.Equal(t, tc.err.Code, got.Code)
			require.Equal(t, "postgres", got.Component)
		})
	}
}
