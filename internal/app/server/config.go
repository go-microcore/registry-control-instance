// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"errors"
	"fmt"
	"strings"
	"time"

	authinterceptoradapterv1 "go.microcore.dev/registry-control-instance/internal/adapter/inbound/grpc/interceptor/register/auth/v1"
	"go.microcore.dev/runtime/config/env"
	"go.microcore.dev/runtime/shutdown"
)

const (
	// DefaultServiceName is the default name of the service.
	DefaultServiceName = "microcore.dev/service/registry/control/instance/server"

	// Telemetry

	// DefaultTelemetryEnabled is the default value for enabling telemetry.
	DefaultTelemetryEnabled = false

	// DefaultTelemetryServer is the default telemetry server address.
	DefaultTelemetryServer = "localhost:4317"

	// Messaging

	// DefaultMessagingTransport is the default messaging transport.
	DefaultMessagingTransport = "redis"

	// Kafka

	// DefaultKafkaBrokers is the default Kafka brokers.
	DefaultKafkaBrokers = "localhost:9092"

	// Nats

	// DefaultNatsURL is the default NATS URL.
	DefaultNatsURL = "localhost:4222"

	// Redis

	// DefaultRedisAddr is the default Redis address.
	DefaultRedisAddr = "localhost:6379"

	// DefaultRedisPassword is the default Redis password.
	DefaultRedisPassword = "password"

	// DefaultRedisDB is the default Redis database number.
	DefaultRedisDB = 0

	// Postgres

	// DefaultPostgresHost is the default Postgres host.
	DefaultPostgresHost = "localhost"

	// DefaultPostgresPort is the default Postgres port.
	DefaultPostgresPort = "5432"

	// DefaultPostgresUser is the default Postgres user.
	DefaultPostgresUser = "postgres"

	// DefaultPostgresPassword is the default Postgres password.
	DefaultPostgresPassword = "password"

	// DefaultPostgresDB is the default Postgres database name.
	DefaultPostgresDB = "postgres"

	// DefaultPostgresSSL is the default Postgres SSL mode.
	DefaultPostgresSSL = "disable"

	// GRPC registry server

	// DefaultGRPCControlServerHost is the default host to bind the server.
	DefaultGRPCControlServerHost = "0.0.0.0"

	// DefaultGRPCControlServerPort is the default port to bind the server.
	DefaultGRPCControlServerPort = "8080"

	// DefaultGRPCControlServerReflection is the default reflection state.
	DefaultGRPCControlServerReflection = false

	// DefaultGRPCControlServerSharedWriteBuffer is the default shared write buffer state.
	DefaultGRPCControlServerSharedWriteBuffer = true

	// DefaultGRPCControlServerWriteBufferSize is the default write buffer size in bytes.
	DefaultGRPCControlServerWriteBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCControlServerReadBufferSize is the default read buffer size in bytes.
	DefaultGRPCControlServerReadBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCControlServerInitialWindowSize is the default initial window size in bytes.
	DefaultGRPCControlServerInitialWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCControlServerInitialConnWindowSize is the default initial connection window size
	// in bytes.
	DefaultGRPCControlServerInitialConnWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCControlServerKeepaliveMaxConnectionIdle is the default maximum connection idle time
	// before sending a keepalive ping.
	DefaultGRPCControlServerKeepaliveMaxConnectionIdle = 10 * time.Minute

	// DefaultGRPCControlServerKeepaliveMaxConnectionAge is the default maximum connection age before
	// sending a keepalive ping.
	DefaultGRPCControlServerKeepaliveMaxConnectionAge = 30 * time.Minute

	// DefaultGRPCControlServerKeepaliveMaxConnectionAgeGrace is the default maximum connection age
	// grace time before forcefully closing the connection.
	DefaultGRPCControlServerKeepaliveMaxConnectionAgeGrace = 30 * time.Second

	// DefaultGRPCControlServerKeepaliveTime is the default time after which if the server doesn't
	// see any activity it pings the client to see if the transport is still alive.
	DefaultGRPCControlServerKeepaliveTime = 2 * time.Minute

	// DefaultGRPCControlServerKeepaliveTimeout is the default time after having pinged for keepalive
	// check, the server waits for a duration of Timeout and if no activity is seen even after
	// that the connection is closed.
	DefaultGRPCControlServerKeepaliveTimeout = 10 * time.Second

	// DefaultGRPCControlServerKeepaliveEnforcementPolicyMinTime is the default minimum amount of
	// time a client should wait before sending a keepalive ping.
	DefaultGRPCControlServerKeepaliveEnforcementPolicyMinTime = 1 * time.Minute

	// DefaultGRPCControlServerKeepaliveEnforcementPolicyPermitWithoutStream is the default value for
	// whether the server allows keepalive pings even when there are no active streams(RPCs).
	DefaultGRPCControlServerKeepaliveEnforcementPolicyPermitWithoutStream = true

	// DefaultGRPCControlServerMaxRecvMsgSize is the default maximum message size in bytes that the
	// server can receive.
	DefaultGRPCControlServerMaxRecvMsgSize = 1 * 1024 * 1024 // 1MB

	// DefaultGRPCControlServerMaxSendMsgSize is the default maximum message size in bytes that the
	// server can send.
	DefaultGRPCControlServerMaxSendMsgSize = 2 * 1024 * 1024 // 2MB

	// DefaultGRPCControlServerMaxConcurrentStreams is the default maximum number of concurrent streams
	// that the server can handle.
	DefaultGRPCControlServerMaxConcurrentStreams = 200

	// DefaultGRPCControlServerConnectionTimeout is the default connection timeout duration.
	DefaultGRPCControlServerConnectionTimeout = 10 * time.Second

	// DefaultGRPCControlServerMaxHeaderListSize is the default maximum size of the header list in bytes.
	DefaultGRPCControlServerMaxHeaderListSize = 16 * 1024 // 16KB

	// DefaultGRPCControlServerHeaderTableSize is the default size of the header table in bytes.
	DefaultGRPCControlServerHeaderTableSize = 4 * 1024 // 4KB

	// DefaultGRPCControlServerNumStreamWorkers is the default number of stream workers to process incoming streams.
	DefaultGRPCControlServerNumStreamWorkers = 0

	// DefaultGRPCControlServerWaitForHandlers is the default value for whether the server should wait for
	// handlers to complete before shutting down.
	DefaultGRPCControlServerWaitForHandlers = true

	// GRPC xDS server

	// DefaultGRPCXDSServerHost is the default host to bind the server.
	DefaultGRPCXDSServerHost = "0.0.0.0"

	// DefaultGRPCXDSServerPort is the default port to bind the server.
	DefaultGRPCXDSServerPort = "8080"

	// DefaultGRPCXDSServerReflection is the default reflection state.
	DefaultGRPCXDSServerReflection = false

	// DefaultGRPCXDSServerSharedWriteBuffer is the default shared write buffer state.
	DefaultGRPCXDSServerSharedWriteBuffer = true

	// DefaultGRPCXDSServerWriteBufferSize is the default write buffer size in bytes.
	DefaultGRPCXDSServerWriteBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCXDSServerReadBufferSize is the default read buffer size in bytes.
	DefaultGRPCXDSServerReadBufferSize = 32 * 1024 // 32KB

	// DefaultGRPCXDSServerInitialWindowSize is the default initial window size in bytes.
	DefaultGRPCXDSServerInitialWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCXDSServerInitialConnWindowSize is the default initial connection window size
	// in bytes.
	DefaultGRPCXDSServerInitialConnWindowSize = 64 * 1024 // 64KB

	// DefaultGRPCXDSServerKeepaliveMaxConnectionIdle is the default maximum connection idle time
	// before sending a keepalive ping.
	DefaultGRPCXDSServerKeepaliveMaxConnectionIdle = 10 * time.Minute

	// DefaultGRPCXDSServerKeepaliveMaxConnectionAge is the default maximum connection age before
	// sending a keepalive ping.
	DefaultGRPCXDSServerKeepaliveMaxConnectionAge = 30 * time.Minute

	// DefaultGRPCXDSServerKeepaliveMaxConnectionAgeGrace is the default maximum connection age
	// grace time before forcefully closing the connection.
	DefaultGRPCXDSServerKeepaliveMaxConnectionAgeGrace = 30 * time.Second

	// DefaultGRPCXDSServerKeepaliveTime is the default time after which if the server doesn't
	// see any activity it pings the client to see if the transport is still alive.
	DefaultGRPCXDSServerKeepaliveTime = 30 * time.Second

	// DefaultGRPCXDSServerKeepaliveTimeout is the default time after having pinged for keepalive
	// check, the server waits for a duration of Timeout and if no activity is seen even after
	// that the connection is closed.
	DefaultGRPCXDSServerKeepaliveTimeout = 5 * time.Second

	// DefaultGRPCXDSServerKeepaliveEnforcementPolicyMinTime is the default minimum amount of
	// time a client should wait before sending a keepalive ping.
	DefaultGRPCXDSServerKeepaliveEnforcementPolicyMinTime = 30 * time.Second

	// DefaultGRPCXDSServerKeepaliveEnforcementPolicyPermitWithoutStream is the default value for
	// whether the server allows keepalive pings even when there are no active streams(RPCs).
	DefaultGRPCXDSServerKeepaliveEnforcementPolicyPermitWithoutStream = true

	// DefaultGRPCXDSServerMaxRecvMsgSize is the default maximum message size in bytes that the
	// server can receive.
	DefaultGRPCXDSServerMaxRecvMsgSize = 1 * 1024 * 1024 // 1MB

	// DefaultGRPCXDSServerMaxSendMsgSize is the default maximum message size in bytes that the
	// server can send.
	DefaultGRPCXDSServerMaxSendMsgSize = 2 * 1024 * 1024 // 2MB

	// DefaultGRPCXDSServerMaxConcurrentStreams is the default maximum number of concurrent streams
	// that the server can handle.
	DefaultGRPCXDSServerMaxConcurrentStreams = 200

	// DefaultGRPCXDSServerConnectionTimeout is the default connection timeout duration.
	DefaultGRPCXDSServerConnectionTimeout = 10 * time.Second

	// DefaultGRPCXDSServerMaxHeaderListSize is the default maximum size of the header list in bytes.
	DefaultGRPCXDSServerMaxHeaderListSize = 16 * 1024 // 16KB

	// DefaultGRPCXDSServerHeaderTableSize is the default size of the header table in bytes.
	DefaultGRPCXDSServerHeaderTableSize = 4 * 1024 // 4KB

	// DefaultGRPCXDSServerNumStreamWorkers is the default number of stream workers to process incoming streams.
	DefaultGRPCXDSServerNumStreamWorkers = 0

	// DefaultGRPCXDSServerWaitForHandlers is the default value for whether the server should wait for
	// handlers to complete before shutting down.
	DefaultGRPCXDSServerWaitForHandlers = true
)

// ErrAuthJWTKeyTooShort signals that the JWT key is shorter than the required minimum.
var ErrAuthJWTKeyTooShort = errors.New("jwt access key too short")

type (
	// Config defines the server configuration.
	Config struct {
		Service            *ConfigService
		AuthJWTKey         []byte
		Telemetry          *TelemetryConfig
		Kafka              *KafkaConfig
		Nats               *NatsConfig
		Redis              *RedisConfig
		Messaging          *MessagingConfig
		Postgres           *PostgresConfig
		GRPCRegistryServer *GRPCServerConfig
		GRPCXDSServer      *GRPCServerConfig
	}

	// ConfigService contains service configuration.
	ConfigService struct {
		Name string
	}

	// TelemetryConfig defines the telemetry configuration.
	TelemetryConfig struct {
		Enabled bool
		Server  string
	}

	// RedisConfig defines the Redis configuration.
	RedisConfig struct {
		Addr     string
		Password string
		DB       int
	}

	// MessagingConfig defines the messaging configuration.
	MessagingConfig struct {
		Transport string
	}

	// KafkaConfig defines the Kafka configuration.
	KafkaConfig struct {
		Brokers []string
	}

	// NatsConfig defines the NATS configuration.
	NatsConfig struct {
		URL string
	}

	// PostgresConfig defines the Postgres configuration.
	PostgresConfig struct {
		Host     string
		Port     string
		User     string
		Password string
		DB       string
		SSL      string
	}

	// GRPCServerConfig defines the GRPC server configuration.
	GRPCServerConfig struct {
		Host                                          string
		Port                                          string
		Reflection                                    bool
		SharedWriteBuffer                             bool
		WriteBufferSize                               int
		ReadBufferSize                                int
		InitialWindowSize                             int32
		InitialConnWindowSize                         int32
		KeepaliveMaxConnectionIdle                    time.Duration
		KeepaliveMaxConnectionAge                     time.Duration
		KeepaliveMaxConnectionAgeGrace                time.Duration
		KeepaliveTime                                 time.Duration
		KeepaliveTimeout                              time.Duration
		KeepaliveEnforcementPolicyMinTime             time.Duration
		KeepaliveEnforcementPolicyPermitWithoutStream bool
		MaxRecvMsgSize                                int
		MaxSendMsgSize                                int
		MaxConcurrentStreams                          uint32
		ConnectionTimeout                             time.Duration
		HeaderTableSize                               uint32
		NumStreamWorkers                              uint32
	}
)

// NewConfig creates and validates a server configuration.
func NewConfig() (*Config, error) {
	var err error

	config := &Config{
		Service: &ConfigService{
			Name: env.StrDefault("SERVICE_NAME", DefaultServiceName),
		},
		AuthJWTKey: []byte{},
		Telemetry: &TelemetryConfig{
			Enabled: env.BoolDefault("TELEMETRY_ENABLED", DefaultTelemetryEnabled),
			Server:  env.StrDefault("TELEMETRY_SERVER", DefaultTelemetryServer),
		},
		Kafka: &KafkaConfig{
			Brokers: strings.Split(env.StrDefault("KAFKA_BROKERS", DefaultKafkaBrokers), ","),
		},
		Nats: &NatsConfig{
			URL: env.StrDefault("NATS_URL", DefaultNatsURL),
		},
		Redis: &RedisConfig{
			Addr:     env.StrDefault("REDIS_ADDR", DefaultRedisAddr),
			Password: env.StrDefault("REDIS_PASSWORD", DefaultRedisPassword),
			DB:       env.IntDefault("REDIS_DB", DefaultRedisDB),
		},
		Messaging: &MessagingConfig{
			Transport: env.StrDefault("MESSAGING_TRANSPORT", DefaultMessagingTransport),
		},
		Postgres: &PostgresConfig{
			Host:     env.StrDefault("POSTGRES_HOST", DefaultPostgresHost),
			Port:     env.StrDefault("POSTGRES_PORT", DefaultPostgresPort),
			User:     env.StrDefault("POSTGRES_USER", DefaultPostgresUser),
			Password: env.StrDefault("POSTGRES_PASSWORD", DefaultPostgresPassword),
			DB:       env.StrDefault("POSTGRES_DB", DefaultPostgresDB),
			SSL:      env.StrDefault("POSTGRES_SSL", DefaultPostgresSSL),
		},
		GRPCRegistryServer: &GRPCServerConfig{
			Host: env.StrDefault(
				"GRPC_CONTROL_SERVER_HOST",
				DefaultGRPCControlServerHost,
			),
			Port: env.StrDefault(
				"GRPC_CONTROL_SERVER_PORT",
				DefaultGRPCControlServerPort,
			),
			Reflection: env.BoolDefault(
				"GRPC_CONTROL_SERVER_REFLECTION",
				DefaultGRPCControlServerReflection,
			),
			SharedWriteBuffer: env.BoolDefault(
				"GRPC_CONTROL_SERVER_SHARED_WRITE_BUFFER",
				DefaultGRPCControlServerSharedWriteBuffer,
			),
			WriteBufferSize: env.IntDefault(
				"GRPC_CONTROL_SERVER_WRITE_BUFFER_SIZE",
				DefaultGRPCControlServerWriteBufferSize,
			),
			ReadBufferSize: env.IntDefault(
				"GRPC_CONTROL_SERVER_READ_BUFFER_SIZE",
				DefaultGRPCControlServerReadBufferSize,
			),
			InitialWindowSize: env.Int32Default(
				"GRPC_CONTROL_SERVER_INITIAL_WINDOW_SIZE",
				DefaultGRPCControlServerInitialWindowSize,
			),
			InitialConnWindowSize: env.Int32Default(
				"GRPC_CONTROL_SERVER_INITIAL_CONN_WINDOW_SIZE",
				DefaultGRPCControlServerInitialConnWindowSize,
			),
			KeepaliveMaxConnectionIdle: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_MAX_CONNECTION_IDLE",
				DefaultGRPCControlServerKeepaliveMaxConnectionIdle,
			),
			KeepaliveMaxConnectionAge: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_MAX_CONNECTION_AGE",
				DefaultGRPCControlServerKeepaliveMaxConnectionAge,
			),
			KeepaliveMaxConnectionAgeGrace: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_MAX_CONNECTION_AGE_GRACE",
				DefaultGRPCControlServerKeepaliveMaxConnectionAgeGrace,
			),
			KeepaliveTime: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_TIME",
				DefaultGRPCControlServerKeepaliveTime,
			),
			KeepaliveTimeout: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_TIMEOUT",
				DefaultGRPCControlServerKeepaliveTimeout,
			),
			KeepaliveEnforcementPolicyMinTime: env.DurDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_MIN_TIME",
				DefaultGRPCControlServerKeepaliveEnforcementPolicyMinTime,
			),
			KeepaliveEnforcementPolicyPermitWithoutStream: env.BoolDefault(
				"GRPC_CONTROL_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_PERMIT_WITHOUT_STREAM",
				DefaultGRPCControlServerKeepaliveEnforcementPolicyPermitWithoutStream,
			),
			MaxRecvMsgSize: env.IntDefault(
				"GRPC_CONTROL_SERVER_MAX_RECV_MSG_SIZE",
				DefaultGRPCControlServerMaxRecvMsgSize,
			),
			MaxSendMsgSize: env.IntDefault(
				"GRPC_CONTROL_SERVER_MAX_SEND_MSG_SIZE",
				DefaultGRPCControlServerMaxSendMsgSize,
			),
			MaxConcurrentStreams: env.Uint32Default(
				"GRPC_CONTROL_SERVER_MAX_CONCURRENT_STREAMS",
				DefaultGRPCControlServerMaxConcurrentStreams,
			),
			ConnectionTimeout: env.DurDefault(
				"GRPC_CONTROL_SERVER_CONNECTION_TIMEOUT",
				DefaultGRPCControlServerConnectionTimeout,
			),
			HeaderTableSize: env.Uint32Default(
				"GRPC_CONTROL_SERVER_HEADER_TABLE_SIZE",
				DefaultGRPCControlServerHeaderTableSize,
			),
			NumStreamWorkers: env.Uint32Default(
				"GRPC_CONTROL_SERVER_NUM_STREAM_WORKERS",
				DefaultGRPCControlServerNumStreamWorkers,
			),
		},
		GRPCXDSServer: &GRPCServerConfig{
			Host: env.StrDefault(
				"GRPC_XDS_SERVER_HOST",
				DefaultGRPCXDSServerHost,
			),
			Port: env.StrDefault(
				"GRPC_XDS_SERVER_PORT",
				DefaultGRPCXDSServerPort,
			),
			Reflection: env.BoolDefault(
				"GRPC_XDS_SERVER_REFLECTION",
				DefaultGRPCXDSServerReflection,
			),
			SharedWriteBuffer: env.BoolDefault(
				"GRPC_XDS_SERVER_SHARED_WRITE_BUFFER",
				DefaultGRPCXDSServerSharedWriteBuffer,
			),
			WriteBufferSize: env.IntDefault(
				"GRPC_XDS_SERVER_WRITE_BUFFER_SIZE",
				DefaultGRPCXDSServerWriteBufferSize,
			),
			ReadBufferSize: env.IntDefault(
				"GRPC_XDS_SERVER_READ_BUFFER_SIZE",
				DefaultGRPCXDSServerReadBufferSize,
			),
			InitialWindowSize: env.Int32Default(
				"GRPC_XDS_SERVER_INITIAL_WINDOW_SIZE",
				DefaultGRPCXDSServerInitialWindowSize,
			),
			InitialConnWindowSize: env.Int32Default(
				"GRPC_XDS_SERVER_INITIAL_CONN_WINDOW_SIZE",
				DefaultGRPCXDSServerInitialConnWindowSize,
			),
			KeepaliveMaxConnectionIdle: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_MAX_CONNECTION_IDLE",
				DefaultGRPCXDSServerKeepaliveMaxConnectionIdle,
			),
			KeepaliveMaxConnectionAge: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_MAX_CONNECTION_AGE",
				DefaultGRPCXDSServerKeepaliveMaxConnectionAge,
			),
			KeepaliveMaxConnectionAgeGrace: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_MAX_CONNECTION_AGE_GRACE",
				DefaultGRPCXDSServerKeepaliveMaxConnectionAgeGrace,
			),
			KeepaliveTime: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_TIME",
				DefaultGRPCXDSServerKeepaliveTime,
			),
			KeepaliveTimeout: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_TIMEOUT",
				DefaultGRPCXDSServerKeepaliveTimeout,
			),
			KeepaliveEnforcementPolicyMinTime: env.DurDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_MIN_TIME",
				DefaultGRPCXDSServerKeepaliveEnforcementPolicyMinTime,
			),
			KeepaliveEnforcementPolicyPermitWithoutStream: env.BoolDefault(
				"GRPC_XDS_SERVER_KEEPALIVE_ENFORCEMENT_POLICY_PERMIT_WITHOUT_STREAM",
				DefaultGRPCXDSServerKeepaliveEnforcementPolicyPermitWithoutStream,
			),
			MaxRecvMsgSize: env.IntDefault(
				"GRPC_XDS_SERVER_MAX_RECV_MSG_SIZE",
				DefaultGRPCXDSServerMaxRecvMsgSize,
			),
			MaxSendMsgSize: env.IntDefault(
				"GRPC_XDS_SERVER_MAX_SEND_MSG_SIZE",
				DefaultGRPCXDSServerMaxSendMsgSize,
			),
			MaxConcurrentStreams: env.Uint32Default(
				"GRPC_XDS_SERVER_MAX_CONCURRENT_STREAMS",
				DefaultGRPCXDSServerMaxConcurrentStreams,
			),
			ConnectionTimeout: env.DurDefault(
				"GRPC_XDS_SERVER_CONNECTION_TIMEOUT",
				DefaultGRPCXDSServerConnectionTimeout,
			),
			HeaderTableSize: env.Uint32Default(
				"GRPC_XDS_SERVER_HEADER_TABLE_SIZE",
				DefaultGRPCXDSServerHeaderTableSize,
			),
			NumStreamWorkers: env.Uint32Default(
				"GRPC_XDS_SERVER_NUM_STREAM_WORKERS",
				DefaultGRPCXDSServerNumStreamWorkers,
			),
		},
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
