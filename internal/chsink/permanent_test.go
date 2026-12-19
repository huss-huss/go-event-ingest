package chsink

import (
	"errors"
	"fmt"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func TestIsPermanent(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"parse error", &clickhouse.Exception{Code: 6}, true},
		{"wrapped type mismatch", fmt.Errorf("send: %w", &clickhouse.Exception{Code: 53}), true},
		{"disk full", &clickhouse.Exception{Code: 243}, false},
		{"keeper", &clickhouse.Exception{Code: 999}, false},
		{"memory", &clickhouse.Exception{Code: 241}, false},
		{"unknown code", &clickhouse.Exception{Code: 12345}, false},
		{"network", errors.New("connection reset"), false},
	}
	for _, tt := range tests {
		if got := isPermanent(tt.err); got != tt.want {
			t.Errorf("%s: got %v want %v", tt.name, got, tt.want)
		}
	}
}
