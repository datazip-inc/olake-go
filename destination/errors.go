package destination

import "errors"

// writeFailure marks an error raised by the writer itself: a record that could not be encoded,
// flushed or committed. It carries no category on purpose: classification takes the innermost
// answer, so each engine's failure classifier checks this marker last, after its vendor rules.
type writeFailure struct{ err error }

func (w writeFailure) Error() string { return w.err.Error() }
func (w writeFailure) Unwrap() error { return w.err }

// WriteFailure marks err as raised by the writer itself.
func WriteFailure(err error) error {
	if err == nil {
		return nil
	}
	return writeFailure{err: err}
}

// IsWriteFailure reports whether err was marked by WriteFailure.
func IsWriteFailure(err error) bool {
	var marker writeFailure
	return errors.As(err, &marker)
}

// Class says what the pipeline does with a failed unit.
type Class int

const (
	// ClassSchemaConflict is a column change the table can't make.
	ClassSchemaConflict Class = iota + 1
	// ClassTransient may pass on retry: storage, RPC, a lost commit answer.
	ClassTransient
	// ClassConflict means the table moved under the commit: retry with a fresh NewWriter.
	ClassConflict
)

func (c Class) String() string {
	switch c {
	case ClassSchemaConflict:
		return "schema conflict"
	case ClassTransient:
		return "transient"
	case ClassConflict:
		return "conflict"
	}
	return "unknown"
}

type classed struct {
	class Class
	err   error
}

func (c classed) Error() string { return c.err.Error() }
func (c classed) Unwrap() error { return c.err }

func mark(class Class, err error) error {
	if err == nil {
		return nil
	}
	return classed{class: class, err: err}
}

// SchemaConflict marks err as a column change the table can't make.
func SchemaConflict(err error) error { return mark(ClassSchemaConflict, err) }

// Transient marks err as one a retry may pass.
func Transient(err error) error { return mark(ClassTransient, err) }

// Conflict marks err as a commit that lost to a concurrent change of the table.
func Conflict(err error) error { return mark(ClassConflict, err) }

// ClassOf returns the innermost class on err's chain.
func ClassOf(err error) (Class, bool) {
	var c classed
	if errors.As(err, &c) {
		return c.class, true
	}
	return 0, false
}
