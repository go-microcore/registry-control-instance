// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package instances

import (
	"go.microcore.dev/runtime/errors"
)

var (
	// ErrInvalidID indicates that ID is invalid.
	ErrInvalidID = errors.New(
		errors.ErrValidation,
		"invalid id",
		"INVALID_ID",
	)

	// ErrInvalidDescriptors indicates that descriptors is invalid.
	ErrInvalidDescriptors = errors.New(
		errors.ErrValidation,
		"invalid descriptors",
		"INVALID_DESCRIPTORS",
	)
)
