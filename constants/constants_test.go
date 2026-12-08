package constants

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRetryWait(t *testing.T) {
	testCases := []struct {
		name string
		env  string
		want time.Duration
	}{
		{
			name: "unset keeps the default",
			env:  "",
			want: DefaultRetryTimeout,
		},
		{
			name: "whole seconds",
			env:  "1",
			want: time.Second,
		},
		{
			name: "zero keeps the default",
			env:  "0",
			want: DefaultRetryTimeout,
		},
		{
			name: "negative keeps the default",
			env:  "-5",
			want: DefaultRetryTimeout,
		},
		{
			name: "duration string keeps the default",
			env:  "1s",
			want: DefaultRetryTimeout,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(RetryWaitTestEnv, tc.env)
			assert.Equal(t, tc.want, RetryWait())
		})
	}
}
