// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package gen

import (
	"go.microcore.dev/runtime/config/env"
)

const (
	// DefaultServiceName is the default name of the service.
	DefaultServiceName = "microcore.dev/service/registry/control/instance/bootstrap/gen"
)

type (
	// Config defines the bootstrap configuration.
	Config struct {
		ServiceName string
	}
)

// NewConfig creates and validates a bootstrap configuration.
func NewConfig() *Config {
	return &Config{
		ServiceName: env.StrDefault(
			"SERVICE_NAME",
			DefaultServiceName,
		),
	}
}
