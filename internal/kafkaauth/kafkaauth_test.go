package kafkaauth

import (
	"context"
	"testing"
)

func TestOpts(t *testing.T) {
	t.Setenv("AWS_REGION", "eu-west-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	tests := []struct {
		mech    string
		n       int
		wantErr bool
	}{
		{"", 0, false}, {"none", 0, false}, {"aws-msk-iam", 2, false}, {"plain", 0, true},
	}
	for _, tt := range tests {
		opts, err := Opts(context.Background(), tt.mech)
		if (err != nil) != tt.wantErr || len(opts) != tt.n {
			t.Errorf("Opts(%q) = %d opts, err %v", tt.mech, len(opts), err)
		}
	}
}
