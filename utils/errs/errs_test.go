package errs

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql/driver"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"maps"
	"net"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/fstest"
	"time"

	"github.com/datazip-inc/olake/constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leaf is a distinguishable concrete type, so rootType assertions cannot pass by accident.
type leaf struct{ msg string }

func (l *leaf) Error() string { return l.msg }

// selfWrapper unwraps to itself, the shape maxUnwrapDepth exists to bound.
type selfWrapper struct{ next error }

func (s *selfWrapper) Error() string { return "cycle" }
func (s *selfWrapper) Unwrap() error { return s.next }

func classified(category Category, code string) error {
	return Precondition(category, code, errors.New("cause"))
}

// TestFrom covers how a classification is found in every chain shape the codebase produces:
// a linear %w chain, an errors.Join tree, a two-%w-verb tree, and the degenerate cases.
func TestFrom(t *testing.T) {
	testCases := []struct {
		name             string
		err              error
		expectedCategory Category
		expectedCode     string
		expectedBy       string
	}{
		// nothing to classify
		{
			name:             "nil error",
			err:              nil,
			expectedCategory: Unclassified,
			expectedBy:       ClassifiedByDefault,
		},
		// no rule matches, which is a missing rule rather than a bug
		{
			name:             "unmatched error",
			err:              fmt.Errorf("wrapped: %w", &leaf{"nothing recognizes this"}),
			expectedCategory: Unclassified,
			expectedBy:       ClassifiedByDefault,
		},
		// %w descends one at a time and the root cause outranks anything above it
		{
			name: "linear chain, innermost wins",
			err: Attach(
				fmt.Errorf("while connecting: %w", classified(AuthFailed, "postgres.auth")),
				Failure{Category: ConfigInvalid, ClassifiedBy: ClassifiedByPrecondition, Code: "outer.code"}),
			expectedCategory: AuthFailed,
			expectedCode:     "postgres.auth",
			expectedBy:       ClassifiedByPrecondition,
		},
		// three levels deep, to prove the walk does not stop after one hop
		{
			name: "linear chain, three levels",
			err: fmt.Errorf("a: %w", fmt.Errorf("b: %w",
				classified(CDCPositionLost, "mssql.lsn_lost"))),
			expectedCategory: CDCPositionLost,
			expectedCode:     "mssql.lsn_lost",
			expectedBy:       ClassifiedByPrecondition,
		},
		// errors.Join drops the nil but still returns a join node, and errors.Unwrap does not
		// follow it: without the by-hand branch walk this classification would be invisible
		{
			name:             "join with a single branch",
			err:              errors.Join(nil, classified(CDCPositionLost, "mssql.lsn_lost")),
			expectedCategory: CDCPositionLost,
			expectedCode:     "mssql.lsn_lost",
			expectedBy:       ClassifiedByPrecondition,
		},
		// two %w verbs produce *fmt.wrapErrors, a tree rather than a linear chain
		{
			name: "two %w verbs is a tree",
			err: fmt.Errorf("%w: %w", errors.New("non retryable"),
				classified(SchemaUnsupported, "kafka.bad_schema")),
			expectedCategory: SchemaUnsupported,
			expectedCode:     "kafka.bad_schema",
			expectedBy:       ClassifiedByPrecondition,
		},
		// the sentinel-first pattern used across the drivers must not shadow the real error
		{
			name: "sentinel first, real error second",
			err: fmt.Errorf("%w: failed to read: %w", errors.New("sentinel"),
				classified(SourceReadError, "s3.read_failed")),
			expectedCategory: SourceReadError,
			expectedCode:     "s3.read_failed",
			expectedBy:       ClassifiedByPrecondition,
		},
		// branches are searched in order, so the first classified one answers
		{
			name:             "join, first classified branch wins",
			err:              errors.Join(classified(ConfigInvalid, "a.first"), classified(AuthFailed, "b.second")),
			expectedCategory: ConfigInvalid,
			expectedCode:     "a.first",
			expectedBy:       ClassifiedByPrecondition,
		},
		// the same two branches the other way round, pinning that order decides it
		{
			name:             "join, order decides the answer",
			err:              errors.Join(classified(AuthFailed, "b.second"), classified(ConfigInvalid, "a.first")),
			expectedCategory: AuthFailed,
			expectedCode:     "b.second",
			expectedBy:       ClassifiedByPrecondition,
		},
		// an unclassified branch is skipped rather than ending the walk
		{
			name: "join skips unclassified branches",
			err: errors.Join(errors.New("nothing here"), errors.New("nor here"),
				classified(ResourceExhausted, "z.last")),
			expectedCategory: ResourceExhausted,
			expectedCode:     "z.last",
			expectedBy:       ClassifiedByPrecondition,
		},
		// nested joins: the walk has to recurse, not just look one level down
		{
			name: "nested joins",
			err: errors.Join(
				errors.Join(errors.New("a"), errors.New("b")),
				errors.Join(errors.New("c"), classified(PermissionDenied, "iceberg.denied"))),
			expectedCategory: PermissionDenied,
			expectedCode:     "iceberg.denied",
			expectedBy:       ClassifiedByPrecondition,
		},
		// a branch deeper than the outer classification still outranks it
		{
			name: "join beneath an outer classification",
			err: Attach(fmt.Errorf("wrapped: %w", errors.Join(errors.New("a"), classified(TLSFailed, "deep.tls"))),
				Failure{Category: ConfigInvalid, ClassifiedBy: ClassifiedByPrecondition, Code: "outer"}),
			expectedCategory: TLSFailed,
			expectedCode:     "deep.tls",
			expectedBy:       ClassifiedByPrecondition,
		},
		// where no branch is classified the outer classification survives
		{
			name: "outer classification survives a fruitless join",
			err: Attach(fmt.Errorf("wrapped: %w", errors.Join(errors.New("a"), errors.New("b"))),
				Failure{Category: ConfigInvalid, ClassifiedBy: ClassifiedByPrecondition, Code: "outer.only"}),
			expectedCategory: ConfigInvalid,
			expectedCode:     "outer.only",
			expectedBy:       ClassifiedByPrecondition,
		},
		// a zero-valued Failure is not a classification, so the walk keeps descending
		{
			name:             "empty category is not a classification",
			err:              Attach(classified(AuthFailed, "inner.real"), Failure{}),
			expectedCategory: AuthFailed,
			expectedCode:     "inner.real",
			expectedBy:       ClassifiedByPrecondition,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := From(tc.err)
			assert.Equal(t, tc.expectedCategory, got.Category, "category")
			assert.Equal(t, tc.expectedCode, got.Code, "code")
			assert.Equal(t, tc.expectedBy, got.ClassifiedBy, "classified_by")
		})
	}
}

// TestFromTerminatesAndNeverPanics covers the two guarantees From documents: a cyclic chain
// cannot hang a failure report, and classification never replaces the real error with a panic.
func TestFromTerminatesAndNeverPanics(t *testing.T) {
	t.Run("cyclic chain terminates", func(t *testing.T) {
		cyclic := &selfWrapper{}
		cyclic.next = cyclic

		done := make(chan Failure, 1)
		go func() { done <- From(cyclic) }()

		select {
		case got := <-done:
			assert.Equal(t, Unclassified, got.Category)
		case <-time.After(5 * time.Second):
			require.Fail(t, "From did not terminate on a cyclic chain")
		}
	})

	t.Run("chain longer than maxUnwrapDepth terminates", func(t *testing.T) {
		deep := error(&leaf{"bottom"})
		for i := range maxUnwrapDepth * 2 {
			deep = fmt.Errorf("layer %d: %w", i, deep)
		}
		assert.NotPanics(t, func() { From(deep) })
	})

	t.Run("nil-typed pointer in the chain", func(t *testing.T) {
		// A non-nil interface holding a nil *Error would panic on field access without recover.
		var nilTyped *Error
		assert.Equal(t, Unclassified, From(fmt.Errorf("wrapped: %w", error(nilTyped))).Category)
	})
}

// TestAttachAndPrecondition covers the two constructors: nil handling, message preservation,
// chain preservation, and the component the code prefix implies.
func TestAttachAndPrecondition(t *testing.T) {
	t.Run("attach nil stays a nil interface", func(t *testing.T) {
		assert.Nil(t, Attach(nil, Failure{Category: AuthFailed}))
	})

	t.Run("message is unchanged", func(t *testing.T) {
		cause := &leaf{"the original text"}
		assert.Equal(t, cause.Error(), Precondition(AuthFailed, "x.y", cause).Error())
	})

	t.Run("errors.As still reaches the cause", func(t *testing.T) {
		var target *leaf
		require.True(t, errors.As(Precondition(AuthFailed, "x.y", &leaf{"c"}), &target))
		assert.Equal(t, "c", target.msg)
	})

	testCases := []struct {
		name              string
		code              string
		expectedComponent string
	}{
		// codes are written "<component>.<condition>", so the prefix names the connector
		{name: "component from prefix", code: "mongodb.resume_token_invalid", expectedComponent: "mongodb"},
		{name: "only the first segment", code: "s3.parser.decode", expectedComponent: "s3"},
		// a code without the separator is a caller mistake; the whole string is at least never
		// silently wrong about which connector it names
		{name: "no separator", code: "nodot", expectedComponent: "nodot"},
		{name: "empty code", code: "", expectedComponent: ""},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := From(classified(StateInvalid, tc.code))
			assert.Equal(t, tc.expectedComponent, got.Component)
			assert.Equal(t, tc.code, got.Code)
		})
	}
}

// TestStandard covers every shared stdlib rule and the ordering between them. The order is the
// substance: a TLS failure arrives wrapped in a network error and must not read as unreachable.
func TestStandard(t *testing.T) {
	parseErr := func(raw string) error {
		_, err := url.Parse(raw)
		require.Error(t, err)
		return fmt.Errorf("cannot parse `%s`: %w", "dsn", err)
	}
	testCases := []struct {
		name             string
		err              error
		expectedCategory Category
		expectedCode     string
	}{
		// lifecycle, checked before deadlines
		{name: "context canceled", err: context.Canceled, expectedCategory: Canceled, expectedCode: "context_canceled"},
		{name: "canceled through a wrap", err: fmt.Errorf("stopped: %w", context.Canceled), expectedCategory: Canceled, expectedCode: "context_canceled"},
		{name: "only cancellations joined", err: errors.Join(context.Canceled, fmt.Errorf("cleanup: %w", context.Canceled)), expectedCategory: Canceled, expectedCode: "context_canceled"},
		// the non-retryable marker is not a failure of its own, so a stop that carries it is still a stop
		{name: "non-retryable stop", err: fmt.Errorf("%w: stopped: %w", constants.ErrNonRetryable, context.Canceled), expectedCategory: Canceled, expectedCode: "context_canceled"},
		{name: "deadline exceeded", err: context.DeadlineExceeded, expectedCategory: Timeout, expectedCode: "deadline_exceeded"},
		// a failure followed by the canceled cleanup is the failure, not a cancellation
		{
			name:             "canceled cleanup after a network failure",
			err:              fmt.Errorf("%w: post cdc error: %w", &net.OpError{Op: "read", Err: syscall.ECONNRESET}, context.Canceled),
			expectedCategory: NetworkUnreachable,
			expectedCode:     "connection_reset",
		},

		// TLS, checked before the generic network case
		{name: "tls cert verification", err: &tls.CertificateVerificationError{Err: errors.New("bad")}, expectedCategory: TLSFailed},
		{name: "x509 unknown authority", err: x509.UnknownAuthorityError{}, expectedCategory: TLSFailed},
		{name: "x509 hostname", err: x509.HostnameError{Host: "h"}, expectedCategory: TLSFailed},
		{name: "x509 cert invalid", err: x509.CertificateInvalidError{}, expectedCategory: TLSFailed},
		// crypto/tls returns this by value, so a pointer target would never match a real one
		{name: "tls record header", err: tls.RecordHeaderError{Msg: "bad"}, expectedCategory: TLSFailed},
		// a TLS failure inside a net.OpError must not be read as unreachable
		{
			name:             "tls beneath a net error",
			err:              &net.OpError{Op: "read", Err: &tls.CertificateVerificationError{Err: errors.New("x")}},
			expectedCategory: TLSFailed,
		},

		// DNS, split by what a reader would do about it
		{name: "dns not found", err: &net.DNSError{IsNotFound: true}, expectedCategory: DNSResolutionFailed, expectedCode: "host_not_found"},
		{name: "dns resolver timeout", err: &net.DNSError{IsTimeout: true}, expectedCategory: DNSResolutionFailed, expectedCode: "resolver_timeout"},
		{name: "dns, neither flag", err: &net.DNSError{}, expectedCategory: DNSResolutionFailed},

		// network, with the errno naming what actually happened
		{name: "connection refused", err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, expectedCategory: NetworkUnreachable, expectedCode: "connection_refused"},
		{name: "connection reset", err: &net.OpError{Op: "read", Err: syscall.ECONNRESET}, expectedCategory: NetworkUnreachable, expectedCode: "connection_reset"},
		{name: "connection aborted", err: &net.OpError{Op: "read", Err: syscall.ECONNABORTED}, expectedCategory: NetworkUnreachable, expectedCode: "connection_aborted"},
		{name: "host unreachable", err: &net.OpError{Op: "dial", Err: syscall.EHOSTUNREACH}, expectedCategory: NetworkUnreachable, expectedCode: "host_unreachable"},
		{name: "network unreachable", err: &net.OpError{Op: "dial", Err: syscall.ENETUNREACH}, expectedCategory: NetworkUnreachable, expectedCode: "network_unreachable"},
		{name: "network down", err: &net.OpError{Op: "dial", Err: syscall.ENETDOWN}, expectedCategory: NetworkUnreachable, expectedCode: "network_down"},
		{name: "broken pipe", err: &net.OpError{Op: "write", Err: syscall.EPIPE}, expectedCategory: NetworkUnreachable, expectedCode: "broken_pipe"},
		// net.Error.Timeout() is checked before the socket cases, so this never reaches syscallCode
		{name: "errno that reports a timeout", err: &net.OpError{Op: "dial", Err: syscall.ETIMEDOUT}, expectedCategory: Timeout, expectedCode: "network_timeout"},
		// an errno with no entry reports nothing rather than a raw number
		{name: "errno with no entry", err: &net.OpError{Op: "dial", Err: syscall.EACCES}, expectedCategory: NetworkUnreachable},
		{name: "op error with an opaque cause", err: &net.OpError{Op: "dial", Err: errors.New("opaque")}, expectedCategory: NetworkUnreachable},

		// the other end hung up, which leaves no socket error to read
		{name: "closed while reading", err: fmt.Errorf("failed to receive message: %w", io.ErrUnexpectedEOF), expectedCategory: NetworkUnreachable, expectedCode: "connection_closed"},
		{name: "closed during a tls handshake", err: fmt.Errorf("tls error: %w", io.EOF), expectedCategory: NetworkUnreachable, expectedCode: "connection_closed"},
		{name: "closed before the query", err: fmt.Errorf("%w: %w", constants.ErrNonRetryable, driver.ErrBadConn), expectedCategory: NetworkUnreachable, expectedCode: "connection_closed"},

		// local disk, whichever component wrote to it
		{name: "disk full", err: &fs.PathError{Op: "write", Path: "/index/000001.log", Err: syscall.ENOSPC}, expectedCategory: ResourceExhausted, expectedCode: "no_space_left"},
		{name: "read-only filesystem", err: &fs.PathError{Op: "open", Path: "/data", Err: syscall.EROFS}, expectedCategory: PermissionDenied, expectedCode: "read_only_filesystem"},
		{name: "path that does not exist", err: &fs.PathError{Op: "open", Path: "/data", Err: syscall.ENOENT}, expectedCategory: ConfigInvalid, expectedCode: "path_not_found"},

		// a connection string the config made unparseable
		{name: "host with a space", err: parseErr("postgres://user@db%20host:5432/app"), expectedCategory: ConfigInvalid, expectedCode: "url_invalid"},
		{name: "bad escape", err: parseErr("postgres://user:pa%zz@db:5432/app"), expectedCategory: ConfigInvalid, expectedCode: "url_invalid"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := Standard(tc.err)
			assert.Equal(t, tc.expectedCategory, got.Category, "category")
			assert.Equal(t, tc.expectedCode, got.Code, "code")
			assert.Equal(t, ClassifiedByStdlib, got.ClassifiedBy, "classified_by")
			assert.Empty(t, got.ErrorType, "error_type is only reported when nothing matched")
		})
	}

	// a failure no rule names stays unclassified when a canceled cleanup is joined to it
	t.Run("canceled cleanup after an unclassified failure", func(t *testing.T) {
		got := Standard(fmt.Errorf("%w: post cdc error: %w", errors.New("wal stream ended"), context.Canceled))
		assert.Equal(t, Unclassified, got.Category)
		assert.Equal(t, ClassifiedByDefault, got.ClassifiedBy)

		marked := fmt.Errorf("%w: %w", constants.ErrNonRetryable, errors.New("wal stream ended"))
		got = Standard(fmt.Errorf("%w: post cdc error: %w", marked, context.Canceled))
		assert.Equal(t, Unclassified, got.Category, "the marker does not hide the failure it marks")

		described := fmt.Errorf("%w: gtid purged on the server", constants.ErrNonRetryable)
		got = Standard(fmt.Errorf("%w: post cdc error: %w", described, context.Canceled))
		assert.Equal(t, Unclassified, got.Category, "the marker under its own text is that failure")
	})

	// a file another process has locked says it timed out, but no network did
	t.Run("locked file", func(t *testing.T) {
		assert.Equal(t, Unclassified, Standard(fmt.Errorf("failed to open pebble db: %w", syscall.EAGAIN)).Category)
	})

	t.Run("nil error", func(t *testing.T) {
		got := Standard(nil)
		assert.Equal(t, Unclassified, got.Category)
		assert.Equal(t, ClassifiedByDefault, got.ClassifiedBy)
	})
}

// TestRootType covers the error_type field, which is reported only when nothing classified the
// error and is therefore the sole remaining clue about which rule to write next.
func TestRootType(t *testing.T) {
	specific := fmt.Errorf("wrapped: %w", &leaf{"specific"})

	testCases := []struct {
		name              string
		err               error
		expectedErrorType string
	}{
		// the outermost is almost always *fmt.wrapError, which says nothing
		{name: "reaches the leaf through a chain", err: fmt.Errorf("a: %w", fmt.Errorf("b: %w", &leaf{"x"})), expectedErrorType: "*errs.leaf"},
		{name: "bare error", err: errors.New("x"), expectedErrorType: genericErrorType},
		// joined branches are searched, so a branch bottoming out in errors.New cannot mask a
		// specific type beside it
		{name: "join, specific type second", err: errors.Join(errors.New("generic"), specific), expectedErrorType: "*errs.leaf"},
		{name: "join, specific type first", err: errors.Join(specific, errors.New("generic")), expectedErrorType: "*errs.leaf"},
		{name: "nested join", err: errors.Join(errors.New("a"), errors.Join(errors.New("b"), specific)), expectedErrorType: "*errs.leaf"},
		// nothing better on offer, so the generic type is reported rather than nothing
		{name: "join, nothing specific anywhere", err: errors.Join(errors.New("a"), errors.New("b")), expectedErrorType: genericErrorType},
		// two %w verbs are the same tree shape
		{name: "two %w verbs", err: fmt.Errorf("%w: %w", errors.New("a"), specific), expectedErrorType: "*errs.leaf"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			got := Standard(tc.err)
			require.Equal(t, Unclassified, got.Category, "these inputs must reach the default branch")
			assert.Equal(t, tc.expectedErrorType, got.ErrorType)
		})
	}
}

// TestClassify covers the entry point ReportFailure uses: it must not override a deeper
// classification, must fall through to the shared rules, and must never alter the message.
func TestClassify(t *testing.T) {
	t.Run("nil stays nil", func(t *testing.T) {
		assert.Nil(t, Classify(nil))
	})

	t.Run("message is unchanged", func(t *testing.T) {
		original := errors.New("exact operator text")
		assert.Equal(t, original.Error(), Classify(original).Error())
	})

	t.Run("a deeper classification is kept", func(t *testing.T) {
		inner := classified(CDCPreconditionFailed, "postgres.slot_missing")
		got := From(Classify(fmt.Errorf("setup failed: %w", inner)))
		assert.Equal(t, CDCPreconditionFailed, got.Category)
		assert.Equal(t, "postgres.slot_missing", got.Code)
	})

	t.Run("falls through to the shared rules", func(t *testing.T) {
		got := From(Classify(fmt.Errorf("dial: %w", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED})))
		assert.Equal(t, NetworkUnreachable, got.Category)
		assert.Equal(t, ClassifiedByStdlib, got.ClassifiedBy)
		assert.Equal(t, "connection_refused", got.Code)
	})

	t.Run("unmatched reports the concrete type", func(t *testing.T) {
		got := From(Classify(fmt.Errorf("wrapped: %w", &leaf{"x"})))
		assert.Equal(t, Unclassified, got.Category)
		assert.Equal(t, ClassifiedByDefault, got.ClassifiedBy)
		assert.Equal(t, "*errs.leaf", got.ErrorType)
	})

	t.Run("classifying twice is stable", func(t *testing.T) {
		once := Classify(context.Canceled)
		assert.Equal(t, From(once), From(Classify(once)))
	})
}

// isolateClassifiers restores the registry when the test ends. Register appends to a package
// global that every later Classify call walks, so a test classifier left behind — a panicking
// one above all — would otherwise run for the rest of the binary.
func isolateClassifiers(t *testing.T) {
	t.Helper()

	classifiersMu.Lock()
	previous := classifiers
	classifiersMu.Unlock()

	t.Cleanup(func() {
		classifiersMu.Lock()
		defer classifiersMu.Unlock()
		classifiers = previous
	})
}

// TestRegister covers the per-connector classifiers: the component is stamped from the
// registration, a nil classifier is ignored, and an unrecognized error still reaches the
// shared rules.
func TestRegister(t *testing.T) {
	isolateClassifiers(t)

	Register("testcomponent", func(err error) *Failure {
		var l *leaf
		if errors.As(err, &l) && l.msg == "registered" {
			return &Failure{Category: CatalogError, ClassifiedBy: ClassifiedByVendor, Code: "tc.1"}
		}
		return nil
	})
	Register("nilclassifier", nil)

	t.Run("component is stamped from the registration", func(t *testing.T) {
		got := From(Classify(fmt.Errorf("wrapped: %w", &leaf{"registered"})))
		assert.Equal(t, CatalogError, got.Category)
		assert.Equal(t, ClassifiedByVendor, got.ClassifiedBy)
		assert.Equal(t, "testcomponent", got.Component)
	})

	t.Run("an unrecognized error falls through", func(t *testing.T) {
		assert.Equal(t, Canceled, From(Classify(context.Canceled)).Category)
	})

	t.Run("a panicking classifier cannot replace the real error", func(t *testing.T) {
		Register("panicking", func(err error) *Failure {
			var l *leaf
			if errors.As(err, &l) && l.msg == "trips the classifier" {
				panic("classifier blew up")
			}
			return nil
		})
		original := fmt.Errorf("wrapped: %w", &leaf{"trips the classifier"})
		assert.NotPanics(t, func() {
			assert.Same(t, original, Classify(original), "the original error is returned unchanged")
		})
	})

	t.Run("shared rules leave the component empty", func(t *testing.T) {
		// They cannot know whose endpoint was on the far end.
		assert.Empty(t, From(Classify(&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED})).Component)
	})
}

// TestClassifiedByDefaultAccompaniesUnclassified pins the invariant every classifier relies on:
// the value reported when no rule matched, and that it never carries a real category.
func TestClassifiedByDefaultAccompaniesUnclassified(t *testing.T) {
	assert.Equal(t, "unclassified", ClassifiedByDefault,
		"the value reaches telemetry as classified_by and dashboards query it")

	for _, err := range []error{
		nil,
		errors.New("x"),
		fmt.Errorf("wrapped: %w", &leaf{"x"}),
		errors.Join(errors.New("a"), errors.New("b")),
	} {
		// Unconditional: a guarded assertion would silently pass if ClassifiedBy stopped
		// reporting the default, which is the regression worth catching.
		got := From(err)
		assert.Equal(t, ClassifiedByDefault, got.ClassifiedBy, "nothing here matches a rule")
		assert.Equal(t, Unclassified, got.Category,
			"classified_by=%q must only ever accompany an unclassified category", ClassifiedByDefault)
	}
}

// The rest of this file reads OLake's source instead of running it: every errs.Precondition call
// must raise a code of its own, so a code in telemetry leads to one line. findCodeUses reads the
// calls, codeViolations applies the rules, TestCodeViolations shows the rules catch what they
// should, and TestPreconditionCodesAreDeterministic applies them to the repository.

// sourceRoots are the folders and files, relative to the repository root, that raise failures.
var sourceRoots = []string{"connector.go", "constants", "destination", "drivers", "pkg", "protocol", "types", "utils"}

// codeVariables are the files that pass a code through a variable or a helper. Each one picks the
// code from named constants or a fixed format next to the call, so every code it can send is still
// raised at that one call.
var codeVariables = map[string]bool{
	"drivers/abstract/prerequisites.go": true, // names the one unmet check, else the shared code
	"drivers/mssql/internal/config.go":  true, // code(main, primary) picks the primary-host variant
	"utils/ssh.go":                      true, // the dial failure, split by the shared rules
	"utils/validation.go":               true, // one helper raises both limits it validates
}

// codeUse is one errs.Precondition call: where it is and the code it raises.
type codeUse struct {
	pos     string // file:line
	code    string // the constant's value, or a "%s.<condition>" format the connector's name fills in
	problem string // why the code cannot be read from the call; empty when it can
}

func TestPreconditionCodesAreDeterministic(t *testing.T) {
	root, err := filepath.Abs("../..")
	require.NoError(t, err)

	uses := findCodeUses(t, os.DirFS(root), sourceRoots...)
	require.NotEmpty(t, uses, "found no errs.Precondition calls: the walk is broken")
	assert.Empty(t, codeViolations(uses))
}

func TestCodeViolations(t *testing.T) {
	// goFile makes a source file whose first line is its package clause, so body starts at line 2.
	goFile := func(body string) *fstest.MapFile {
		return &fstest.MapFile{Data: []byte("package p\n" + body)}
	}

	testCases := []struct {
		name           string
		files          fstest.MapFS
		wantViolations []string
	}{
		{
			name: "a named constant",
			files: fstest.MapFS{"a/a.go": goFile(`const codeX = "a.x"
var _ = errs.Precondition(c, codeX, err)`)},
		},
		{
			name:  "a connector format",
			files: fstest.MapFS{"a/a.go": goFile(`var _ = errs.Precondition(c, fmt.Sprintf("%s.x", driver), err)`)},
		},
		{
			name: "a variable in a file on the code-variables list",
			files: fstest.MapFS{
				"a/a.go": goFile(`const codeX = "a.x"
var _ = errs.Precondition(c, codeX, err)`),
				"utils/ssh.go": goFile(`var _ = errs.Precondition(c, code, err)`),
			},
		},
		{
			name: "test files are not read",
			files: fstest.MapFS{
				"a/a.go": goFile(`const codeX = "a.x"
var _ = errs.Precondition(c, codeX, err)`),
				"a/a_test.go": goFile(`var _ = errs.Precondition(c, "a.fake", err)`),
			},
		},
		{
			name:           "a string literal",
			files:          fstest.MapFS{"a/a.go": goFile(`var _ = errs.Precondition(c, "a.x", err)`)},
			wantViolations: []string{"a/a.go:2: the code must be a named constant, not *ast.BasicLit"},
		},
		{
			name: "a constant of another package",
			files: fstest.MapFS{
				"a/a.go": goFile(`var _ = errs.Precondition(c, codeX, err)`),
				"b/b.go": goFile(`const codeX = "b.x"`),
			},
			wantViolations: []string{"a/a.go:2: code codeX is not a string constant of its package"},
		},
		{
			name:           "a computed suffix",
			files:          fstest.MapFS{"a/a.go": goFile(`var _ = errs.Precondition(c, fmt.Sprintf("%s.%s", driver, check), err)`)},
			wantViolations: []string{`a/a.go:2: a computed code must be fmt.Sprintf("%s.<condition>", connector)`},
		},
		{
			name: "a code without a component",
			files: fstest.MapFS{"a/a.go": goFile(`const codeX = "x"
var _ = errs.Precondition(c, codeX, err)`)},
			wantViolations: []string{`a/a.go:3: code "x" is not <component>.<condition>`},
		},
		{
			name: "one code at two sites",
			files: fstest.MapFS{"a/a.go": goFile(`const codeX = "a.x"
var _ = errs.Precondition(c, codeX, err)
var _ = errs.Precondition(c, codeX, err)`)},
			wantViolations: []string{`code "a.x" is raised at 2 sites, give each its own: a/a.go:3, a/a.go:4`},
		},
		{
			name: "two constants with one value",
			files: fstest.MapFS{
				"a/a.go": goFile(`const codeX = "a.x"
var _ = errs.Precondition(c, codeX, err)`),
				"b/b.go": goFile(`const codeY = "a.x"
var _ = errs.Precondition(c, codeY, err)`),
			},
			wantViolations: []string{`code "a.x" is raised at 2 sites, give each its own: a/a.go:3, b/b.go:3`},
		},
		{
			name: "a constant that spells a connector format's code",
			files: fstest.MapFS{
				"a/a.go": goFile(`const codeX = "mysql.x"
var _ = errs.Precondition(c, codeX, err)`),
				"b/b.go": goFile(`var _ = errs.Precondition(c, fmt.Sprintf("%s.x", driver), err)`),
			},
			wantViolations: []string{`code "mysql.x" at a/a.go:3 equals what "%s.x" produces at b/b.go:2`},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			uses := findCodeUses(t, tc.files, ".")
			require.NotEmpty(t, uses, "found no errs.Precondition calls: the walk is broken")
			assert.Equal(t, tc.wantViolations, codeViolations(uses))
		})
	}
}

// findCodeUses parses the non-test Go files under roots and returns every errs.Precondition call,
// its code read against the string constants of the call's package. A file on the code-variables
// list may pass a code the parser cannot read; those calls are left out.
func findCodeUses(t *testing.T, fsys fs.FS, roots ...string) []codeUse {
	t.Helper()
	type parsedFile struct {
		path string
		file *ast.File
	}
	var files []parsedFile
	constants := map[string]map[string]string{} // package folder -> constant name -> value
	fset := token.NewFileSet()
	for _, root := range roots {
		err := fs.WalkDir(fsys, root, func(name string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				return err
			}
			src, err := fs.ReadFile(fsys, name)
			if err != nil {
				return err
			}
			file, err := parser.ParseFile(fset, name, src, 0)
			if err != nil {
				return err
			}
			files = append(files, parsedFile{path: name, file: file})
			dir := path.Dir(name)
			if constants[dir] == nil {
				constants[dir] = map[string]string{}
			}
			maps.Copy(constants[dir], stringConstants(file))
			return nil
		})
		require.NoError(t, err)
	}

	var uses []codeUse
	for _, f := range files {
		ast.Inspect(f.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || !isSelector(call.Fun, "errs", "Precondition") || len(call.Args) != 3 {
				return true
			}
			code, problem := readCode(call.Args[1], constants[path.Dir(f.path)])
			if problem != "" && codeVariables[f.path] {
				return true
			}
			pos := fmt.Sprintf("%s:%d", f.path, fset.Position(call.Pos()).Line)
			uses = append(uses, codeUse{pos: pos, code: code, problem: problem})
			return true
		})
	}
	return uses
}

// codeViolations returns every way uses break the code rules, in a stable order.
func codeViolations(uses []codeUse) []string {
	var violations []string
	sites := map[string][]string{} // code -> the calls that raise it
	for _, use := range uses {
		if use.problem != "" {
			violations = append(violations, use.pos+": "+use.problem)
			continue
		}
		if component, condition, _ := strings.Cut(use.code, "."); !isFormat(use.code) && (component == "" || condition == "") {
			violations = append(violations, fmt.Sprintf("%s: code %q is not <component>.<condition>", use.pos, use.code))
		}
		sites[use.code] = append(sites[use.code], use.pos)
	}

	codes := slices.Sorted(maps.Keys(sites))
	for _, code := range codes {
		if len(sites[code]) > 1 {
			violations = append(violations, fmt.Sprintf("code %q is raised at %d sites, give each its own: %s",
				code, len(sites[code]), strings.Join(sites[code], ", ")))
		}
	}
	// A connector's own constant must not spell a code that a format produces for some connector.
	for _, code := range codes {
		for _, format := range codes {
			if !isFormat(code) && isFormat(format) && strings.HasSuffix(code, format[len("%s"):]) {
				violations = append(violations, fmt.Sprintf("code %q at %s equals what %q produces at %s",
					code, sites[code][0], format, sites[format][0]))
			}
		}
	}
	return violations
}

// readCode returns the code a call's argument names, or why it names none.
func readCode(arg ast.Expr, constants map[string]string) (code, problem string) {
	switch arg := arg.(type) {
	case *ast.Ident:
		if value, ok := constants[arg.Name]; ok {
			return value, ""
		}
		return "", fmt.Sprintf("code %s is not a string constant of its package", arg.Name)
	case *ast.CallExpr:
		if format, ok := sprintfFormat(arg); ok && isFormat(format) && !strings.Contains(format[len("%s."):], "%") {
			return format, ""
		}
		return "", `a computed code must be fmt.Sprintf("%s.<condition>", connector)`
	default:
		return "", fmt.Sprintf("the code must be a named constant, not %T", arg)
	}
}

// stringConstants returns the file's package-level string constants by name.
func stringConstants(file *ast.File) map[string]string {
	constants := map[string]string{}
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			valueSpec := spec.(*ast.ValueSpec)
			for i, name := range valueSpec.Names {
				if i >= len(valueSpec.Values) {
					continue
				}
				if lit, ok := valueSpec.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					constants[name.Name], _ = strconv.Unquote(lit.Value)
				}
			}
		}
	}
	return constants
}

// sprintfFormat returns the literal format of a fmt.Sprintf call.
func sprintfFormat(call *ast.CallExpr) (string, bool) {
	if !isSelector(call.Fun, "fmt", "Sprintf") || len(call.Args) == 0 {
		return "", false
	}
	lit, ok := call.Args[0].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	format, err := strconv.Unquote(lit.Value)
	return format, err == nil
}

// isSelector reports whether expr is pkg.name, such as errs.Precondition.
func isSelector(expr ast.Expr, pkg, name string) bool {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != name {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == pkg
}

// isFormat reports whether code is a "%s.<condition>" format rather than a code of its own.
func isFormat(code string) bool { return strings.HasPrefix(code, "%s.") }
