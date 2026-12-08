package constants

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestSizeFromEnv(t *testing.T) {
	const env = "OLAKE_SIZE_FROM_ENV_TEST"
	const defaultBytes = int64(512)

	testCases := []struct {
		name  string
		value string
		want  int64
	}{
		{
			name:  "an unset variable gives the default",
			value: "",
			want:  defaultBytes,
		},
		{
			name:  "a size in MB comes back in bytes",
			value: "64",
			want:  64 * 1024 * 1024,
		},
		{
			name:  "a size that is not a whole number gives the default",
			value: "1.5",
			want:  defaultBytes,
		},
		{
			name:  "a zero size gives the default",
			value: "0",
			want:  defaultBytes,
		},
		{
			name:  "a negative size gives the default",
			value: "-64",
			want:  defaultBytes,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(env, tc.value)

			assert.Equal(t, tc.want, SizeFromEnv(env, defaultBytes))
		})
	}
}
