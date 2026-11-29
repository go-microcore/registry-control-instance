//go:build wireinject

// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package auth

import (
	"fmt"

	"github.com/google/wire"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Options struct {
	Key         []byte
	Descriptors []protoreflect.ServiceDescriptor
}

func Init(opts *Options) (Interceptor, error) {
	wire.Build(
		newInterceptor,
	)
	return nil, nil
}

func newInterceptor(
	opts *Options,
) (Interceptor, error) {
	i, err := NewInterceptor(
		&Config{
			Key:         opts.Key,
			Descriptors: opts.Descriptors,
		},
	)
	if err != nil {
		return nil, fmt.Errorf("new interceptor: %w", err)
	}

	return i, nil
}
