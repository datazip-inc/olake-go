package destination

import (
	"errors"
	"fmt"
	"testing"
)

func TestClassOf(t *testing.T) {
	base := errors.New("boom")
	for _, tc := range []struct {
		name string
		err  error
		want Class
		ok   bool
	}{
		{"none", base, 0, false},
		{"nil", nil, 0, false},
		{"schema", SchemaConflict(base), ClassSchemaConflict, true},
		{"transient wrapped", fmt.Errorf("commit: %w", Transient(base)), ClassTransient, true},
		{"conflict", Conflict(base), ClassConflict, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ClassOf(tc.err)
			if got != tc.want || ok != tc.ok {
				t.Fatalf("ClassOf = %v, %v; want %v, %v", got, ok, tc.want, tc.ok)
			}
			if tc.err != nil && !errors.Is(tc.err, base) {
				t.Fatalf("marker hides the cause")
			}
		})
	}
	if SchemaConflict(nil) != nil || Transient(nil) != nil || Conflict(nil) != nil || WriteFailure(nil) != nil {
		t.Fatal("marking nil must stay nil")
	}
}

func TestWriteFailure(t *testing.T) {
	err := fmt.Errorf("write: %w", WriteFailure(errors.New("bad value")))
	if !IsWriteFailure(err) {
		t.Fatal("IsWriteFailure lost the marker")
	}
	if IsWriteFailure(errors.New("plain")) {
		t.Fatal("plain error marked")
	}
}
