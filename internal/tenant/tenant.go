// Package tenant carries the authenticated tenant ID through request contexts.
package tenant

import "context"

type ctxKey struct{}

// With returns a context carrying the tenant ID.
func With(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// From returns the tenant ID, or "" if the request is unauthenticated.
func From(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}
