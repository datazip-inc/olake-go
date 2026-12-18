package types

import "testing"

type unhashableSetValue struct {
	Value any
}

func TestSetHashDoesNotUseSharedValueForHashingErrors(t *testing.T) {
	tests := []struct {
		name  string
		value unhashableSetValue
	}{
		{name: "first", value: unhashableSetValue{Value: func() {}}},
		{name: "second", value: unhashableSetValue{Value: func() {}}},
	}

	set := NewSet[unhashableSetValue]()
	hashes := make(map[string]string, len(tests))
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			hash := set.Hash(test.value)
			if hash == "false" {
				t.Fatalf("hashing errors must not return the shared sentinel: %q", hash)
			}
			hashes[test.name] = hash
		})
	}

	if hashes[tests[0].name] == hashes[tests[1].name] {
		t.Fatalf("distinct values must not share a fallback hash: %q", hashes[tests[0].name])
	}
}
