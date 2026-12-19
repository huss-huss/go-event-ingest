// Package config loads service configuration from environment variables.
// Twelve-factor style: no config files, every setting has a safe default
// for local development, and invalid values fail fast at startup.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Env reads typed values from a lookup function (os.LookupEnv in production,
// a map in tests) and collects every parse error instead of stopping at the first.
type Env struct {
	lookup func(string) (string, bool)
	errs   []error
}

// FromOS returns an Env backed by the process environment.
func FromOS() *Env { return &Env{lookup: os.LookupEnv} }

// FromMap returns an Env backed by a map (for tests).
func FromMap(m map[string]string) *Env {
	return &Env{lookup: func(k string) (string, bool) { v, ok := m[k]; return v, ok }}
}

// String returns the value of key or def.
func (e *Env) String(key, def string) string {
	if v, ok := e.lookup(key); ok && v != "" {
		return v
	}
	return def
}

// Int returns the integer value of key or def.
func (e *Env) Int(key string, def int) int {
	v, ok := e.lookup(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return n
}

// Float returns the float value of key or def.
func (e *Env) Float(key string, def float64) float64 {
	v, ok := e.lookup(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.ParseFloat(v, 64)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return n
}

// Duration returns the duration value of key (e.g. "5s") or def.
func (e *Env) Duration(key string, def time.Duration) time.Duration {
	v, ok := e.lookup(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
		return def
	}
	return d
}

// Err returns all accumulated parse errors, or nil.
func (e *Env) Err() error {
	if len(e.errs) == 0 {
		return nil
	}
	return fmt.Errorf("invalid config: %v", e.errs)
}
