//go:build kairo_version

package main

import kairo "github.com/r-hashi01/kairo/sdk/go"

const hasVersion = true

// defineVersioned declares the workflows with a version (WorkflowVersion,
// from v0.3.0).
func defineVersioned(k *kairo.Kairo) {
	kairo.Workflow(k, "wv", echo, kairo.WorkflowVersion("2026-01"))
	kairo.Workflow(k, "child-v", echo, kairo.WorkflowVersion("2026-01"))
	kairo.Workflow(k, "parent-v", func(ctx *kairo.Context, in any) (any, error) {
		return kairo.Child[any](ctx, "child-v", in)
	})
}
