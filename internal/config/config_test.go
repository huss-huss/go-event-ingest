package config

import (
	"testing"
	"time"
)

func TestEnv(t *testing.T) {
	e := FromMap(map[string]string{"S": "x", "I": "7", "F": "1.5", "D": "2s", "BAD": "nope"})
	if got := e.String("S", "d"); got != "x" {
		t.Errorf("String = %q", got)
	}
	if got := e.String("MISSING", "d"); got != "d" {
		t.Errorf("String default = %q", got)
	}
	if got := e.Int("I", 0); got != 7 {
		t.Errorf("Int = %d", got)
	}
	if got := e.Float("F", 0); got != 1.5 {
		t.Errorf("Float = %v", got)
	}
	if got := e.Duration("D", 0); got != 2*time.Second {
		t.Errorf("Duration = %v", got)
	}
	if e.Err() != nil {
		t.Fatalf("unexpected err %v", e.Err())
	}
	if got := e.Int("BAD", 3); got != 3 {
		t.Errorf("bad Int should return default, got %d", got)
	}
	if e.Err() == nil {
		t.Fatal("expected error for BAD")
	}
}
