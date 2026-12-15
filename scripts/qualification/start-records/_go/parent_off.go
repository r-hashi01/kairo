//go:build !kairo_parent

package main

import (
	"context"
	"errors"

	kairo "github.com/r-hashi01/kairo/sdk/go"
)

// The version has no Parent: no variant needs it.
const hasParent = false

func runWithParent(context.Context, *kairo.Kairo, string, any, string, string) error {
	return errors.New("this version cannot start a run under a parent")
}
