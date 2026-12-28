package typeutils

import (
	"sort"

	"github.com/datazip-inc/olake/types"
)

type Fields map[string]*Field

// Merge adds all fields from other to current instance or merge if exists
func (f Fields) Merge(other Fields) {
	for otherName, otherField := range other {
		if currentField, ok := f[otherName]; ok {
			currentField.Merge(otherField)
			f[otherName] = currentField
		} else {
			f[otherName] = otherField
		}
	}
}

// Clone copies fields into a new Fields object
func (f Fields) Clone() Fields {
	clone := Fields{}

	for fieldName, fieldPayload := range f {
		clonedTypeOccurence := map[types.DataType]bool{}
		for typeName, occurrence := range fieldPayload.typeOccurrence {
			clonedTypeOccurence[typeName] = occurrence
		}

		clone[fieldName] = &Field{
			dataType:       fieldPayload.dataType,
			typeOccurrence: clonedTypeOccurence,
		}
	}

	return clone
}

// OverrideTypes check if field exists in other then put its type
func (f Fields) OverrideTypes(other Fields) {
	for otherName, otherField := range other {
		if currentField, ok := f[otherName]; ok {
			//override type occurrences
			currentField.typeOccurrence = otherField.typeOccurrence
			currentField.dataType = otherField.dataType
			f[otherName] = currentField
		}
	}
}

// Add all new fields from other to current instance
// if field exists - skip it
func (f Fields) Add(other Fields) {
	for otherName, otherField := range other {
		if _, ok := f[otherName]; !ok {
			f[otherName] = otherField
		}
	}
}

// Header return fields names as a string slice
func (f Fields) Header() (header []string) {
	for fieldName := range f {
		header = append(header, fieldName)
	}
	sort.Strings(header)
	return
}

func (f Fields) ToProperties() map[string]*types.Property {
	result := make(map[string]*types.Property)
	for fieldName, field := range f {
		result[fieldName] = &types.Property{
			Type: types.NewSet(field.Types()...),
		}
	}

	return result
}

// Field is a data type holder with occurrences
type Field struct {
	dataType       *types.DataType
	isNull         bool
	typeOccurrence map[types.DataType]bool
}

// NewField returns Field instance
func NewField(t types.DataType) *Field {
	return &Field{
		dataType:       &t,
		typeOccurrence: map[types.DataType]bool{t: true},
	}
}

func (f *Field) Types() []types.DataType {
	var typs []types.DataType
	for t := range f.typeOccurrence {
		typs = append(typs, t)
	}

	return typs
}

func (f *Field) setNullable() {
	f.isNull = true
}

func (f *Field) isNullable() bool {
	if f.isNull {
		return true
	}

	if _, found := f.typeOccurrence[types.Null]; found {
		return true
	}

	return false
}

// Merge adds new type occurrences
// wipes field.type if new type was added
func (f *Field) Merge(anotherField *Field) {
	//add new type occurrences
	//wipe field.type if new type was added
	for t := range anotherField.typeOccurrence {
		if _, ok := f.typeOccurrence[t]; !ok {
			f.typeOccurrence[t] = true
			f.dataType = nil
		}
	}
}
