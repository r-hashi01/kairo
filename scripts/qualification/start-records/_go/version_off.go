//go:build !kairo_version

package main

import kairo "github.com/r-hashi01/kairo/sdk/go"

// The version has no WorkflowVersion: no variant needs it.
const hasVersion = false

func defineVersioned(*kairo.Kairo) {}
