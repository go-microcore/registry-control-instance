// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"

	xdsdiscovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	xdsserver "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	registryservicecontrolv1 "go.microcore.dev/registry-control-contract/gen/microcore/registry/service/control/v1"
	methodsmessaging "go.microcore.dev/registry-control-instance/internal/adapter/inbound/messaging/handler/v1/methods"
	instancess "go.microcore.dev/registry-service/pkg/port/inbound/instances"
	xdsprojection "go.microcore.dev/registry-service/pkg/port/outbound/xds/projection"
	xdsreconciler "go.microcore.dev/registry-service/pkg/port/outbound/xds/reconciler"
	xdssync "go.microcore.dev/registry-service/pkg/port/outbound/xds/sync"
	"go.microcore.dev/runtime/messaging"
	"go.microcore.dev/runtime/shutdown"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

const (
	registryMessagingSyncChannel = "registry:sync"
	globalSnapshotKey            = "global"
)

type (
	// Server represents a server application.
	Server struct {
		Config           *Config
		Logger           *slog.Logger
		Transport        *Transport
		InstancesService instancess.Instances
		XDS              *XDS
	}

	// Transport wraps transport.
	Transport struct {
		GRPC      *GRPCTransport
		XDS       *XDSTransport
		Messaging *MessagingTransport
	}

	// GRPCTransport wraps GRPC transport.
	GRPCTransport struct {
		ServerManager grpcserver.Manager
		HealthServer  *health.Server
		Handler       *GRPCTransportHandler
	}

	// XDSTransport wraps xDS transport.
	XDSTransport struct {
		ServerManager grpcserver.Manager
		Server        xdsserver.Server
	}

	// GRPCTransportHandler wraps GRPC handlers.
	GRPCTransportHandler struct {
		Instances registryservicecontrolv1.InstancesServiceServer
	}

	// MessagingTransport wraps the messaging transport configuration.
	MessagingTransport struct {
		Manager messaging.Manager
		Handler *MessagingTransportHandler
	}

	// MessagingTransportHandler wraps the messaging handlers.
	MessagingTransportHandler struct {
		Methods methodsmessaging.Methods
	}

	// XDS wraps xds components.
	XDS struct {
		Projection xdsprojection.Projection
		Reconciler xdsreconciler.Reconciler
		Sync       xdssync.Sync
	}

	// Options defines server primary options.
	Options struct {
		Name    string
		Version string
	}
)

// Run executes the server application.
func (s *Server) Run(ctx context.Context) error {
	// Start the background worker for cleaning up inactive registry instances
	go s.InstancesService.CleanupInstancesWorker(ctx)

	// Rebuild xds projection
	s.XDS.Reconciler.Run(ctx, s.XDS.Projection.Build)
	s.XDS.Sync.SubXDSUpdate(ctx, s.XDS.Projection.Build)

	// Setup messaging routing
	if err := s.SetupMessagingRouting(ctx); err != nil {
		return shutdown.NewExitReason(shutdown.ExitUnavailable, err)
	}

	// Setup xds routing
	s.SetupXDSRouting()

	// Setup grpc routing
	s.SetupGRPCRouting()

	// Up grpc server
	go s.Transport.GRPC.ServerManager.Up()

	// Up xDS server
	go s.Transport.XDS.ServerManager.Up()

	// Set serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_SERVING,
	)

	// Wait graceful shutdown
	code := shutdown.Wait()

	// Set not serving health status
	s.Transport.GRPC.HealthServer.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return shutdown.NewExitReason(code)
}

// SetupXDSRouting registers all xDS handlers for the server.
func (s *Server) SetupXDSRouting() {
	xdsdiscovery.RegisterAggregatedDiscoveryServiceServer(
		s.Transport.XDS.ServerManager.Core(),
		s.Transport.XDS.Server,
	)
}

// SetupGRPCRouting registers all GRPC handlers for the server.
func (s *Server) SetupGRPCRouting() {
	// Services service
	registryservicecontrolv1.RegisterInstancesServiceServer(
		s.Transport.GRPC.ServerManager.Core(),
		s.Transport.GRPC.Handler.Instances,
	)
}

// SetupMessagingRouting initializes readers and subscriptions.
func (s *Server) SetupMessagingRouting(ctx context.Context) error {
	router, err := messaging.NewRouter(registryMessagingSyncChannel)
	if err != nil {
		return fmt.Errorf("init messaging registry router: %w", err)
	}

	router.WithMiddlewares(
		messaging.RecoveryMiddleware,
		messaging.LoggingMiddleware,
		messaging.ErrorsMiddleware,
	)

	if err := router.RegisterHandler(
		messaging.WithDescriptor(
			messaging.Descriptor{
				Namespace: "Interceptor",
				Resource:  "Methods",
				Action:    "Sync",
			},
		),
		messaging.WithRawHandler(s.Transport.Messaging.Handler.Methods.Sync),
	); err != nil {
		return fmt.Errorf("register methods sync handler: %w", err)
	}

	if err := s.Transport.Messaging.Manager.Subscribe(
		ctx,
		router,
	); err != nil {
		return fmt.Errorf("init messaging registry router subscribe: %w", err)
	}

	return nil
}
