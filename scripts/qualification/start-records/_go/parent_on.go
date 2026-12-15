//go:build kairo_parent

package main

import (
	"context"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

const hasParent = true

// runWithParent starts workflow name under parent from outside (Parent,
// from v0.5.0).
func runWithParent(ctx context.Context, k *kairo.Kairo, name string, in any, id, parent string) error {
	_, err := kairo.Run[any](ctx, k, name, in, kairo.WithID(id), kairo.Parent(parent))
	return err
}
