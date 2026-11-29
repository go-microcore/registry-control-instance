// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package auth

const (
	// JWTTokenAudience is the JWT audience claim used for tokens in the auth service.
	JWTTokenAudience = "registry-control-instance"

	// JWTIssuer specifies the default issuer for JWT tokens.
	JWTIssuer = "Microcore"

	// JWTSignKeyMinLen is the minimum key length in bytes for signing JWT tokens
	// (HS512, 512 bits).
	JWTSignKeyMinLen = 64
)
