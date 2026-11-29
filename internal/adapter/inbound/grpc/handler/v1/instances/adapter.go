// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	registryservicecontrolv1 "go.microcore.dev/registry-control-contract/gen/microcore/registry/service/control/v1"
	"go.microcore.dev/registry-service/pkg/domain"
	"go.microcore.dev/registry-service/pkg/port/inbound/instances"
	"google.golang.org/protobuf/types/known/emptypb"
)

type (
	// AdapterConfig provides instances GRPC adapter handler configuration.
	AdapterConfig struct {
		Logger  *slog.Logger
		Service instances.Instances
	}

	// Adapter handles instances gRPC requests.
	Adapter struct {
		registryservicecontrolv1.UnimplementedInstancesServiceServer
		logger  *slog.Logger
		service instances.Instances
	}
)

// NewAdapter creates a new instance of the adapter.
func NewAdapter(config *AdapterConfig) registryservicecontrolv1.InstancesServiceServer {
	return &Adapter{
		logger:  config.Logger,
		service: config.Service,
	}
}

// RegisterInstance register a new instance from the request data.
func (a *Adapter) RegisterInstance(
	ctx context.Context,
	req *registryservicecontrolv1.RegisterInstanceRequest,
) (*registryservicecontrolv1.RegisterInstanceResponse, error) {
	// Validate descriptors
	if req.GetDescriptors() == nil {
		return nil, ErrInvalidDescriptors
	}

	// Create instance
	instance, err := a.service.RegisterInstance(
		ctx,
		instances.RegisterInstanceData{
			Name:               req.GetName(),
			Version:            req.GetVersion(),
			ServiceDescriptors: req.GetDescriptors().GetServices(),
			RoutingDescriptor:  req.GetDescriptors().GetRouting(),
			Host:               req.GetHost(),
			Port:               req.GetPort(),
		},
	)
	if err != nil {
		return nil, fmt.Errorf("register instance: %w", err)
	}

	return &registryservicecontrolv1.RegisterInstanceResponse{
		Id: instance.ID.String(),
	}, nil
}

// HeartbeatInstance updates the instance heartbeat.
func (a *Adapter) HeartbeatInstance(
	ctx context.Context,
	req *registryservicecontrolv1.HeartbeatInstanceRequest,
) (*emptypb.Empty, error) {
	// Parse id
	id, err := uuid.Parse(req.GetId())
	if err != nil {
		return nil, ErrInvalidID
	}

	// Update instance
	if err := a.service.UpdateInstance(
		ctx,
		id,
		instances.UpdateInstanceData{
			Status:        new(domain.InstanceStatusActive),
			LastHeartbeat: new(time.Now()),
		},
	); err != nil {
		return nil, fmt.Errorf("update instance: %w", err)
	}

	return &emptypb.Empty{}, nil
}
