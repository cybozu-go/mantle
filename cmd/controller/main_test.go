package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestParseBackupTransferPartSize(t *testing.T) {
	tests := map[string]struct {
		value   string
		want    resource.Quantity
		wantErr bool
	}{
		"200Gi":                             {value: "200Gi", want: resource.MustParse("200Gi")},
		"1 byte":                            {value: "1", want: resource.MustParse("1")},
		"1.5Gi":                             {value: "1.5Gi", want: resource.MustParse("1536Mi")},
		"not a size":                        {value: "abc", wantErr: true},
		"zero":                              {value: "0", wantErr: true},
		"negative":                          {value: "-1Gi", wantErr: true},
		"not integral":                      {value: "1.5", wantErr: true},
		"not integral with a binary suffix": {value: "1.7Gi", wantErr: true},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := parseBackupTransferPartSize(tt.value)
			if tt.wantErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err)
			assert.True(t, tt.want.Equal(got), "want %s, got %s", tt.want.String(), got.String())
			_, ok := got.AsInt64()
			assert.True(t, ok, "AsInt64 fails for %s", got.String())
		})
	}
}
