// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package auth

import (
	"go.microcore.dev/runtime/errors"
)

// ErrInvalidToken is returned when the token is invalid.
var ErrInvalidToken = errors.New(
	errors.ErrUnauthenticated,
	"invalid token",
	"INVALID_TOKEN",
)
