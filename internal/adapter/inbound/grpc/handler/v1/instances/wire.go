//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"log/slog"

	"github.com/google/wire"
	registryservicecontrolv1 "go.microcore.dev/registry-control-contract/gen/microcore/registry/service/control/v1"
	"go.microcore.dev/registry-service/pkg/port/inbound/instances"
	"go.microcore.dev/runtime/log"
)

type Options struct {
	Service instances.Instances
}

func Init(opts *Options) (registryservicecontrolv1.InstancesServiceServer, error) {
	wire.Build(
		newLogger,
		newHandler,
	)
	return nil, nil
}

func newLogger() *slog.Logger {
	return log.New("adapter/inbound/grpc/handler/control/v1/instances")
}

func newHandler(
	opts *Options,
	logger *slog.Logger,
) registryservicecontrolv1.InstancesServiceServer {
	return NewAdapter(
		&AdapterConfig{
			Logger:  logger,
			Service: opts.Service,
		},
	)
}
