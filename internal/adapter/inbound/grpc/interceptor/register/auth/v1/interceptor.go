// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/golang-jwt/jwt/v5"
	registrycommoncontrolv1 "go.microcore.dev/registry-control-contract/gen/microcore/registry/common/control/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

type (
	// Config provides GRPC auth interceptor configuration.
	Config struct {
		Key         []byte
		Descriptors []protoreflect.ServiceDescriptor
	}

	interceptor struct {
		key         []byte
		descriptors []protoreflect.ServiceDescriptor
		methods     map[string]struct{}
	}
)

// NewInterceptor creates a new instance of the interceptor.
func NewInterceptor(
	config *Config,
) (Interceptor, error) { //nolint:iface // keep interface as abstraction
	// Validate
	if config == nil {
		return nil, errors.New("config is nil")
	}

	if len(config.Key) == 0 {
		return nil, errors.New("key is empty")
	}

	if len(config.Descriptors) == 0 {
		return nil, errors.New("descriptors is empty")
	}

	interceptor := &interceptor{
		key:         config.Key,
		descriptors: config.Descriptors,
		methods:     make(map[string]struct{}),
	}

	// Build method registry
	if err := interceptor.buildMethodRegistry(); err != nil {
		return nil, fmt.Errorf("build method registry: %w", err)
	}

	return interceptor, nil
}

// UnaryHandle authorizes unary GRPC requests.
func (i *interceptor) UnaryHandle(
	ctx context.Context,
	req any,
	info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if _, ok := i.methods[info.FullMethod]; !ok {
		return handler(ctx, req)
	}

	if err := i.authorize(ctx); err != nil {
		return nil, fmt.Errorf("auth: %w", err)
	}

	return handler(ctx, req)
}

// StreamHandle authorizes stream GRPC requests.
func (i *interceptor) StreamHandle(
	srv any,
	ss grpc.ServerStream,
	info *grpc.StreamServerInfo,
	handler grpc.StreamHandler,
) error {
	if _, ok := i.methods[info.FullMethod]; !ok {
		return handler(srv, ss)
	}

	if err := i.authorize(ss.Context()); err != nil {
		return fmt.Errorf("auth: %w", err)
	}

	return handler(srv, ss)
}

func (i *interceptor) authorize(ctx context.Context) error {
	// Get metadata
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ErrInvalidToken
	}

	// Extract bearer token
	token, err := i.extractBearer(md.Get("authorization"))
	if err != nil {
		return fmt.Errorf("extract bearer: %w", err)
	}

	// Creating a parser with options
	parser := jwt.NewParser(
		// Manual security control that disallows the use of any algorithms other than HMAC.
		// You explicitly state that only HMAC (e.g., HS256, HS512) is accepted and everything
		// else is rejected. This check explicitly forbids any unsupported algorithms.
		jwt.WithValidMethods([]string{jwt.SigningMethodHS512.Alg()}),
		jwt.WithIssuer(JWTIssuer),
		jwt.WithAudience(JWTTokenAudience),
		jwt.WithIssuedAt(),
	)

	// Parsing the token
	jwtToken, err := parser.Parse(
		token,
		func(_ *jwt.Token) (any, error) {
			return i.key, nil
		},
	)
	if err != nil || !jwtToken.Valid {
		return ErrInvalidToken
	}

	return nil
}

func (i *interceptor) extractBearer(
	v []string,
) (string, error) {
	if len(v) == 0 {
		return "", ErrInvalidToken
	}

	authHeader := v[0]

	const prefix = "Bearer "

	if !strings.HasPrefix(authHeader, prefix) {
		return "", ErrInvalidToken
	}

	token := strings.TrimPrefix(authHeader, prefix)
	if token == "" {
		return "", ErrInvalidToken
	}

	return token, nil
}

func (i *interceptor) buildMethodRegistry() error {
	for _, service := range i.descriptors {
		methods := service.Methods()

		for mi := range methods.Len() {
			method := methods.Get(mi)

			fullMethod := fmt.Sprintf(
				"/%s/%s",
				service.FullName(),
				method.Name(),
			)

			opts, ok := method.Options().(*descriptorpb.MethodOptions)
			if !ok || opts == nil {
				return fmt.Errorf("get method options: %s", fullMethod)
			}

			protected, err := i.extractMethodProtectedOption(opts)
			if err != nil {
				return fmt.Errorf(
					"%s: extract method protected option: %w",
					fullMethod,
					err,
				)
			}

			if protected {
				i.methods[fullMethod] = struct{}{}
			}
		}
	}

	return nil
}

func (i *interceptor) extractMethodProtectedOption(opts *descriptorpb.MethodOptions) (bool, error) {
	if !proto.HasExtension(opts, registrycommoncontrolv1.E_Protected) {
		return false, errors.New("protected option is not defined")
	}

	ext := proto.GetExtension(opts, registrycommoncontrolv1.E_Protected)

	val, ok := ext.(bool)
	if !ok {
		return false, fmt.Errorf("protected option has unexpected type %T", ext)
	}

	return val, nil
}
