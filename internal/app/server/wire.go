//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/ThreeDotsLabs/watermill/message"
	xdscache "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	xdsserver "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"github.com/google/wire"
	registryservicecontrolv1 "go.microcore.dev/registry-control-contract/gen/microcore/registry/service/control/v1"
	instancesgrpcv1a "go.microcore.dev/registry-control-instance/internal/adapter/inbound/grpc/handler/v1/instances"
	authinterceptoradapterv1 "go.microcore.dev/registry-control-instance/internal/adapter/inbound/grpc/interceptor/register/auth/v1"
	methodsmessv1a "go.microcore.dev/registry-control-instance/internal/adapter/inbound/messaging/handler/v1/methods"
	actionsrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/actions/repository/postgres"
	instancesrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/instances/repository/postgres"
	methodsrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/methods/repository/postgres"
	servicesrepopostgresoa "go.microcore.dev/registry-service/pkg/adapter/outbound/services/repository/postgres"
	xdsprojectionoa "go.microcore.dev/registry-service/pkg/adapter/outbound/xds/projection"
	xdsreconcileroa "go.microcore.dev/registry-service/pkg/adapter/outbound/xds/reconciler"
	xdssyncoa "go.microcore.dev/registry-service/pkg/adapter/outbound/xds/sync/redis"
	instancesip "go.microcore.dev/registry-service/pkg/port/inbound/instances"
	methodsip "go.microcore.dev/registry-service/pkg/port/inbound/methods"
	actionsrepoop "go.microcore.dev/registry-service/pkg/port/outbound/actions/repository"
	instancesrepoop "go.microcore.dev/registry-service/pkg/port/outbound/instances/repository"
	methodsrepoop "go.microcore.dev/registry-service/pkg/port/outbound/methods/repository"
	servicesrepoop "go.microcore.dev/registry-service/pkg/port/outbound/services/repository"
	xdsprojectionop "go.microcore.dev/registry-service/pkg/port/outbound/xds/projection"
	xdsreconcilerop "go.microcore.dev/registry-service/pkg/port/outbound/xds/reconciler"
	xdssyncop "go.microcore.dev/registry-service/pkg/port/outbound/xds/sync"
	instancess "go.microcore.dev/registry-service/pkg/services/instances"
	methodss "go.microcore.dev/registry-service/pkg/services/methods"
	"go.microcore.dev/runtime/db/postgres"
	postgresclient "go.microcore.dev/runtime/db/postgres/client"
	"go.microcore.dev/runtime/db/redis"
	redisclient "go.microcore.dev/runtime/db/redis/client"
	"go.microcore.dev/runtime/log"
	"go.microcore.dev/runtime/messaging"
	kafkapub "go.microcore.dev/runtime/messaging/publisher/kafka"
	natspub "go.microcore.dev/runtime/messaging/publisher/nats"
	redispub "go.microcore.dev/runtime/messaging/publisher/redis"
	kafkasub "go.microcore.dev/runtime/messaging/subscriber/kafka"
	natssub "go.microcore.dev/runtime/messaging/subscriber/nats"
	redissub "go.microcore.dev/runtime/messaging/subscriber/redis"
	"go.microcore.dev/runtime/telemetry"
	grpcserver "go.microcore.dev/runtime/transport/grpc/server"
	grpcservercore "go.microcore.dev/runtime/transport/grpc/server/core"
	grpcserverlistener "go.microcore.dev/runtime/transport/grpc/server/listener"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	messagingServiceGroup = "registry:control"
)

type (
	grpcsrvmanager struct {
		registry grpcserver.Manager
		xds      grpcserver.Manager
	}
)

func Init(ctx context.Context, opts *Options) (*Server, error) {
	wire.Build(
		NewConfig,
		newLogger,
		newTelemetryManager,
		newPostgresManager,
		newRedisManager,
		newMessagingManager,
		newGRPCServerManager,
		newGRPCHealthServer,
		// Outbound adapter
		newServicesRepositoryOutboundAdapter,
		newActionsRepositoryOutboundAdapter,
		newInstancesRepositoryOutboundAdapter,
		newMethodsRepositoryOutboundAdapter,
		newXDSProjectionOutboundAdapter,
		newXDSReconcilerOutboundAdapter,
		newXDSSyncOutboundAdapter,
		// xDS
		newXDSCache,
		newXDSServer,
		// Service
		newInstancesService,
		newMethodsService,
		// GRPC handler
		newInstancesGRPCHandler,
		// Messaging handlers
		newMethodsMessagingHandler,
		// GRPC interceptor
		newAuthGRPCInterceptor,

		newServer,
	)
	return nil, nil
}

func newLogger(
	cfg *Config,
) *slog.Logger {
	return log.New(cfg.Service.Name)
}

func newTelemetryManager(
	ctx context.Context,
	cfg *Config,
) (telemetry.Manager, error) {
	if cfg.Telemetry.Enabled {
		manager, err := telemetry.NewDefaultInsecureOtlpGrpc(
			ctx,
			cfg.Telemetry.Server,
			cfg.Service.Name,
		)
		if err != nil {
			return nil, fmt.Errorf("init telemetry manager: %w", err)
		}
		return manager, nil
	}
	return nil, nil
}

func newPostgresManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (postgres.Manager, error) {
	manager, err := postgres.New(
		postgres.WithClientOptions(
			postgresclient.WithPostgresDSN(
				fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
					cfg.Postgres.Host,
					cfg.Postgres.Port,
					cfg.Postgres.User,
					cfg.Postgres.Password,
					cfg.Postgres.DB,
					cfg.Postgres.SSL,
				),
			),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init postgres manager: %w", err)
	}
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init postgres manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newRedisManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
) (redis.Manager, error) {
	manager := redis.New(
		redis.WithClientOptions(
			redisclient.WithAddr(cfg.Redis.Addr),
			redisclient.WithPassword(cfg.Redis.Password),
			redisclient.WithDB(cfg.Redis.DB),
		),
	)
	if cfg.Telemetry.Enabled {
		if err := manager.SetTelemetryManager(telemetryManager); err != nil {
			return nil, fmt.Errorf("init redis manager: set telemetry manager: %w", err)
		}
	}
	return manager, nil
}

func newMessagingManager(
	ctx context.Context,
	cfg *Config,
	telemetryManager telemetry.Manager,
) (messaging.Manager, error) {
	var (
		servicesubscriber message.Subscriber
		servicepublisher  message.Publisher
		err               error
	)

	switch cfg.Messaging.Transport {
	case "_kafka":
		servicesubscriber, err = kafkasub.New(
			messagingServiceGroup,
			kafkasub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service subscriber: %w", err)
		}

		servicepublisher, err = kafkapub.New(
			kafkapub.WithBrokers(cfg.Kafka.Brokers),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging kafka service publisher: %w", err)
		}
	case "_nats":
		servicesubscriber, err = natssub.New(
			messagingServiceGroup,
			natssub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service subscriber: %w", err)
		}

		servicepublisher, err = natspub.New(
			natspub.WithURL(cfg.Nats.URL),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging nats service publisher: %w", err)
		}
	case "redis":
		serviceSubscriberManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		servicePublisherManager := redis.New(
			redis.WithClientOptions(
				redisclient.WithAddr(cfg.Redis.Addr),
				redisclient.WithPassword(cfg.Redis.Password),
				redisclient.WithDB(cfg.Redis.DB),
			),
			redis.WithoutShutdownHandler(),
		)

		if cfg.Telemetry.Enabled {
			if err := serviceSubscriberManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service subscriber redis manager: set telemetry manager: %w", err)
			}
			if err := servicePublisherManager.SetTelemetryManager(telemetryManager); err != nil {
				return nil, fmt.Errorf("init messaging service publisher redis manager: set telemetry manager: %w", err)
			}
		}

		servicesubscriber, err = redissub.New(
			messagingServiceGroup,
			redissub.WithClient(
				serviceSubscriberManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service subscriber: %w", err)
		}

		servicepublisher, err = redispub.New(
			redispub.WithClient(
				servicePublisherManager.Client(),
			),
		)
		if err != nil {
			return nil, fmt.Errorf("init messaging redis service publisher: %w", err)
		}

	default:
		return nil, fmt.Errorf("messaging transport not implemented: %s", cfg.Messaging.Transport)
	}

	service, err := messaging.New(
		messaging.WithSubscriber(servicesubscriber),
		messaging.WithPublisher(servicepublisher),
	)
	if err != nil {
		return nil, fmt.Errorf("init messaging service manager: %w", err)
	}

	if cfg.Telemetry.Enabled {
		service.SetTelemetryManager(telemetryManager)
	}

	return service, nil
}

func newGRPCServerManager(
	cfg *Config,
	telemetryManager telemetry.Manager,
	authInterceptor authinterceptoradapterv1.Interceptor,
) (*grpcsrvmanager, error) {
	registry, err := grpcserver.New(
		grpcserver.WithListenerOptions(
			grpcserverlistener.WithHostname(cfg.GRPCRegistryServer.Host),
			grpcserverlistener.WithPort(cfg.GRPCRegistryServer.Port),
		),
		grpcserver.WithCoreOptions(
			grpcservercore.WithSharedWriteBuffer(cfg.GRPCRegistryServer.SharedWriteBuffer),
			grpcservercore.WithWriteBufferSize(cfg.GRPCRegistryServer.WriteBufferSize),
			grpcservercore.WithReadBufferSize(cfg.GRPCRegistryServer.ReadBufferSize),
			grpcservercore.WithInitialWindowSize(cfg.GRPCRegistryServer.InitialWindowSize),
			grpcservercore.WithInitialConnWindowSize(cfg.GRPCRegistryServer.InitialConnWindowSize),
			grpcservercore.WithKeepaliveParams(
				keepalive.ServerParameters{
					MaxConnectionIdle:     cfg.GRPCRegistryServer.KeepaliveMaxConnectionIdle,
					MaxConnectionAge:      cfg.GRPCRegistryServer.KeepaliveMaxConnectionAge,
					MaxConnectionAgeGrace: cfg.GRPCRegistryServer.KeepaliveMaxConnectionAgeGrace,
					Time:                  cfg.GRPCRegistryServer.KeepaliveTime,
					Timeout:               cfg.GRPCRegistryServer.KeepaliveTimeout,
				},
			),
			grpcservercore.WithKeepaliveEnforcementPolicy(
				keepalive.EnforcementPolicy{
					MinTime:             cfg.GRPCRegistryServer.KeepaliveEnforcementPolicyMinTime,
					PermitWithoutStream: cfg.GRPCRegistryServer.KeepaliveEnforcementPolicyPermitWithoutStream,
				},
			),
			grpcservercore.WithMaxRecvMsgSize(cfg.GRPCRegistryServer.MaxRecvMsgSize),
			grpcservercore.WithMaxSendMsgSize(cfg.GRPCRegistryServer.MaxSendMsgSize),
			grpcservercore.WithMaxConcurrentStreams(cfg.GRPCRegistryServer.MaxConcurrentStreams),
			grpcservercore.WithChainUnaryInterceptor(
				grpcserver.UnaryRecoveryInterceptor,
				grpcserver.UnaryClientInfoInterceptor,
				grpcserver.UnaryDomainInterceptor(cfg.Service.Name),
				grpcserver.UnaryTelemetryInterceptor(telemetryManager),
				grpcserver.UnaryLoggingInterceptor,
				grpcserver.UnaryErrorsInterceptor,
				authInterceptor.UnaryHandle,
			),
			grpcservercore.WithChainStreamInterceptor(
				grpcserver.StreamRecoveryInterceptor,
				grpcserver.StreamContextInterceptor,
				grpcserver.StreamDomainInterceptor(cfg.Service.Name),
				grpcserver.StreamTelemetryInterceptor(telemetryManager),
				grpcserver.StreamLoggingInterceptor,
				grpcserver.StreamErrorsInterceptor,
				authInterceptor.StreamHandle,
			),
			grpcservercore.WithConnectionTimeout(cfg.GRPCRegistryServer.ConnectionTimeout),
			grpcservercore.WithMaxHeaderListSize(DefaultGRPCControlServerMaxHeaderListSize),
			grpcservercore.WithHeaderTableSize(cfg.GRPCRegistryServer.HeaderTableSize),
			grpcservercore.WithNumStreamWorkers(cfg.GRPCRegistryServer.NumStreamWorkers),
			grpcservercore.WithWaitForHandlers(DefaultGRPCControlServerWaitForHandlers),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init registry grpc server: %w", err)
	}

	xds, err := grpcserver.New(
		grpcserver.WithListenerOptions(
			grpcserverlistener.WithHostname(cfg.GRPCXDSServer.Host),
			grpcserverlistener.WithPort(cfg.GRPCXDSServer.Port),
		),
		grpcserver.WithCoreOptions(
			grpcservercore.WithSharedWriteBuffer(cfg.GRPCXDSServer.SharedWriteBuffer),
			grpcservercore.WithWriteBufferSize(cfg.GRPCXDSServer.WriteBufferSize),
			grpcservercore.WithReadBufferSize(cfg.GRPCXDSServer.ReadBufferSize),
			grpcservercore.WithInitialWindowSize(cfg.GRPCXDSServer.InitialWindowSize),
			grpcservercore.WithInitialConnWindowSize(cfg.GRPCXDSServer.InitialConnWindowSize),
			grpcservercore.WithKeepaliveParams(
				keepalive.ServerParameters{
					MaxConnectionIdle:     cfg.GRPCXDSServer.KeepaliveMaxConnectionIdle,
					MaxConnectionAge:      cfg.GRPCXDSServer.KeepaliveMaxConnectionAge,
					MaxConnectionAgeGrace: cfg.GRPCXDSServer.KeepaliveMaxConnectionAgeGrace,
					Time:                  cfg.GRPCXDSServer.KeepaliveTime,
					Timeout:               cfg.GRPCXDSServer.KeepaliveTimeout,
				},
			),
			grpcservercore.WithKeepaliveEnforcementPolicy(
				keepalive.EnforcementPolicy{
					MinTime:             cfg.GRPCXDSServer.KeepaliveEnforcementPolicyMinTime,
					PermitWithoutStream: cfg.GRPCXDSServer.KeepaliveEnforcementPolicyPermitWithoutStream,
				},
			),
			grpcservercore.WithMaxRecvMsgSize(cfg.GRPCXDSServer.MaxRecvMsgSize),
			grpcservercore.WithMaxSendMsgSize(cfg.GRPCXDSServer.MaxSendMsgSize),
			grpcservercore.WithMaxConcurrentStreams(cfg.GRPCXDSServer.MaxConcurrentStreams),
			grpcservercore.WithChainUnaryInterceptor(
				grpcserver.UnaryRecoveryInterceptor,
				grpcserver.UnaryDomainInterceptor(cfg.Service.Name),
				grpcserver.UnaryTelemetryInterceptor(telemetryManager),
				grpcserver.UnaryLoggingInterceptor,
				grpcserver.UnaryErrorsInterceptor,
			),
			grpcservercore.WithChainStreamInterceptor(
				grpcserver.StreamRecoveryInterceptor,
				grpcserver.StreamContextInterceptor,
				grpcserver.StreamDomainInterceptor(cfg.Service.Name),
				grpcserver.StreamTelemetryInterceptor(telemetryManager),
				grpcserver.StreamLoggingInterceptor,
				grpcserver.StreamErrorsInterceptor,
			),
			grpcservercore.WithConnectionTimeout(cfg.GRPCXDSServer.ConnectionTimeout),
			grpcservercore.WithMaxHeaderListSize(DefaultGRPCXDSServerMaxHeaderListSize),
			grpcservercore.WithHeaderTableSize(cfg.GRPCXDSServer.HeaderTableSize),
			grpcservercore.WithNumStreamWorkers(cfg.GRPCXDSServer.NumStreamWorkers),
			grpcservercore.WithWaitForHandlers(DefaultGRPCXDSServerWaitForHandlers),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("init xds grpc server: %w", err)
	}

	if cfg.GRPCRegistryServer.Reflection {
		registry.EnableReflection()
	}

	if cfg.GRPCXDSServer.Reflection {
		xds.EnableReflection()
	}

	return &grpcsrvmanager{
		registry: registry,
		xds:      xds,
	}, nil
}

func newGRPCHealthServer(
	grpcsrvmanager *grpcsrvmanager,
) (*health.Server, error) {
	server := health.NewServer()

	healthpb.RegisterHealthServer(
		grpcsrvmanager.registry.Core(),
		server,
	)

	server.SetServingStatus(
		"",
		healthpb.HealthCheckResponse_NOT_SERVING,
	)

	return server, nil
}

// Outbound adapter

func newServicesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (servicesrepoop.Repository, error) {
	adapter, err := servicesrepopostgresoa.Init(
		&servicesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init services repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newActionsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (actionsrepoop.Repository, error) {
	adapter, err := actionsrepopostgresoa.Init(
		&actionsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init actions repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newInstancesRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (instancesrepoop.Repository, error) {
	adapter, err := instancesrepopostgresoa.Init(
		&instancesrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newMethodsRepositoryOutboundAdapter(
	postgresManager postgres.Manager,
) (methodsrepoop.Repository, error) {
	adapter, err := methodsrepopostgresoa.Init(
		&methodsrepopostgresoa.Options{
			PostgresManager: postgresManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods repository outbound adapter: %w", err)
	}
	return adapter, nil
}

func newXDSProjectionOutboundAdapter(
	instancesRepository instancesrepoop.Repository,
	xdsCache xdscache.SnapshotCache,
) (xdsprojectionop.Projection, error) {
	adapter, err := xdsprojectionoa.Init(
		&xdsprojectionoa.Options{
			InstancesRepository: instancesRepository,
			Snapshot:            xdsCache,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init xds projection outbound adapter: %w", err)
	}
	return adapter, nil
}

func newXDSReconcilerOutboundAdapter() (xdsreconcilerop.Reconciler, error) {
	adapter, err := xdsreconcileroa.Init()
	if err != nil {
		return nil, fmt.Errorf("init xds reconciler outbound adapter: %w", err)
	}
	return adapter, nil
}

func newXDSSyncOutboundAdapter(
	redisManager redis.Manager,
) (xdssyncop.Sync, error) {
	adapter, err := xdssyncoa.Init(
		&xdssyncoa.Options{
			RedisManager: redisManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init xds sync outbound adapter: %w", err)
	}
	return adapter, nil
}

// xDS

func newXDSCache(
	logger *slog.Logger,
) xdscache.SnapshotCache {
	return xdscache.NewSnapshotCache(
		true,
		xdsNodeHash{},
		&xdsCacheLogger{
			Logger: logger,
		},
	)
}

func newXDSServer(
	ctx context.Context,
	logger *slog.Logger,
	xdsCache xdscache.SnapshotCache,
) xdsserver.Server {
	return xdsserver.NewServer(
		ctx,
		xdsCache,
		&xdsCallbacks{
			Logger: logger,
		},
	)
}

// Service

func newInstancesService(
	cfg *Config,
	servicesRepository servicesrepoop.Repository,
	actionsRepository actionsrepoop.Repository,
	instancesRepository instancesrepoop.Repository,
	methodsRepository methodsrepoop.Repository,
	xdsSync xdssyncop.Sync,
	messagingManager messaging.Manager,
) (instancesip.Instances, error) {
	// Create service
	service, err := instancess.Init(
		&instancess.Options{
			ServicesRepository:  servicesRepository,
			ActionsRepository:   actionsRepository,
			InstancesRepository: instancesRepository,
			MethodsRepository:   methodsRepository,
			XDSSync:             xdsSync,
			MessagingManager:    messagingManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances service: %w", err)
	}

	return service, nil
}

func newMethodsService(
	repository methodsrepoop.Repository,
	xdsSync xdssyncop.Sync,
	messagingManager messaging.Manager,
) (methodsip.Methods, error) {
	// Create service
	service, err := methodss.Init(
		&methodss.Options{
			Repository:       repository,
			Projection:       nil,
			MethodsSync:      nil,
			MessagingManager: messagingManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods service: %w", err)
	}

	return service, nil
}

// GRPC handler

func newInstancesGRPCHandler(
	service instancesip.Instances,
) (registryservicecontrolv1.InstancesServiceServer, error) {
	h, err := instancesgrpcv1a.Init(
		&instancesgrpcv1a.Options{
			Service: service,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init instances grpc handler: %w", err)
	}
	return h, nil
}

// Messaging handlers

func newMethodsMessagingHandler(
	service methodsip.Methods,
	messagingManager messaging.Manager,
) (methodsmessv1a.Methods, error) {
	handler, err := methodsmessv1a.Init(
		&methodsmessv1a.Options{
			Service:          service,
			MessagingManager: messagingManager,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init methods messaging handler: %w", err)
	}
	return handler, nil
}

// GRPC interceptor

func newAuthGRPCInterceptor(
	config *Config,
) (authinterceptoradapterv1.Interceptor, error) {
	interceptor, err := authinterceptoradapterv1.Init(
		&authinterceptoradapterv1.Options{
			Key: config.AuthJWTKey,
			Descriptors: []protoreflect.ServiceDescriptor{
				registryservicecontrolv1.File_microcore_registry_service_control_v1_instances_proto.Services().Get(0),
			},
		},
	)
	if err != nil {
		return nil, fmt.Errorf("init auth grpc interceptor: %w", err)
	}

	return interceptor, nil
}

func newServer(
	config *Config,
	logger *slog.Logger,
	grpcsrvmanager *grpcsrvmanager,
	grpcHealthServer *health.Server,
	messagingManager messaging.Manager,
	// GRPC handlers
	instancesGRPCHandler registryservicecontrolv1.InstancesServiceServer,
	// Messaging handler
	methodsMessagingHandler methodsmessv1a.Methods,
	// Services
	instancesService instancesip.Instances,
	// xDS
	xdsServer xdsserver.Server,
	xdsProjection xdsprojectionop.Projection,
	xdsReconciler xdsreconcilerop.Reconciler,
	xdsSync xdssyncop.Sync,
) *Server {
	return &Server{
		Config: config,
		Logger: logger,
		Transport: &Transport{
			GRPC: &GRPCTransport{
				ServerManager: grpcsrvmanager.registry,
				HealthServer:  grpcHealthServer,
				Handler: &GRPCTransportHandler{
					Instances: instancesGRPCHandler,
				},
			},
			XDS: &XDSTransport{
				ServerManager: grpcsrvmanager.xds,
				Server:        xdsServer,
			},
			Messaging: &MessagingTransport{
				Manager: messagingManager,
				Handler: &MessagingTransportHandler{
					Methods: methodsMessagingHandler,
				},
			},
		},
		InstancesService: instancesService,
		XDS: &XDS{
			Projection: xdsProjection,
			Reconciler: xdsReconciler,
			Sync:       xdsSync,
		},
	}
}
