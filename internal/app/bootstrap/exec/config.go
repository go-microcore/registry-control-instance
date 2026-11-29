// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package exec

import (
	"errors"
	"fmt"

	authinterceptoradapterv1 "go.microcore.dev/registry-control-instance/internal/adapter/inbound/grpc/interceptor/register/auth/v1"
	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the service.
	DefaultServiceName = "microcore.dev/service/registry/control/instance/bootstrap/exec"
)

// ErrAuthJWTKeyTooShort signals that the JWT key is shorter than the required minimum.
var ErrAuthJWTKeyTooShort = errors.New("jwt key too short")

type (
	// Config defines the bootstrap configuration.
	Config struct {
		ServiceName string
		AuthJWTKey  []byte
	}
)

// NewConfig creates and validates a bootstrap configuration.
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		ServiceName: env.StrDefault(
			"SERVICE_NAME",
			DefaultServiceName,
		),
		AuthJWTKey: []byte{},
	}

	if config.AuthJWTKey, err = env.BytesB64("AUTH_JWT_KEY"); err != nil {
		return nil, newConfigError(err)
	}

	if len(config.AuthJWTKey) < authinterceptoradapterv1.JWTSignKeyMinLen {
		return nil, newConfigError(
			fmt.Errorf(
				"%w: must be at least %d bytes",
				ErrAuthJWTKeyTooShort,
				authinterceptoradapterv1.JWTSignKeyMinLen,
			),
		)
	}

	return config, nil
}

// newConfigError wraps a configuration error as a shutdown exit reason.
func newConfigError(err error) error {
	return shutdown.NewExitReason(
		shutdown.ExitConfigError,
		err,
	)
}
