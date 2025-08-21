package producer

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewPool(t *testing.T) {
	t.Parallel()

	tt := []struct {
		name        string
		expectedErr error
		addrs       []string
		opts        []Option
	}{
		{
			name:        "empty addrs",
			expectedErr: errEmptyNSQDAddress,
		},
		{
			name:        "unavailable",
			addrs:       []string{"127.0.0.1"},
			opts:        []Option{WithBufferSize(100)},
			expectedErr: errNoConnect,
		},
	}

	for i := range tt {
		tc := tt[i]
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := NewPool(tc.addrs, tc.opts...)
			require.Equal(t, tc.expectedErr, err)
		})
	}
}
