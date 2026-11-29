// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package auth

import (
	"context"

	"google.golang.org/grpc"
)

type (
	// Interceptor defines the interface for the GRPC auth interceptor.
	Interceptor interface {
		UnaryHandle(
			ctx context.Context,
			req any,
			info *grpc.UnaryServerInfo,
			handler grpc.UnaryHandler,
		) (resp any, err error)

		StreamHandle(
			srv any,
			ss grpc.ServerStream,
			info *grpc.StreamServerInfo,
			handler grpc.StreamHandler,
		) error
	}
)
