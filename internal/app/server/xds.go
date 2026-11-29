// Copyright (c) 2026 Microcore (https://microcore.dev)
// Licensed under the MIT License. See LICENSE file for details.

package server

import (
	"context"
	"fmt"
	"log/slog"

	xdscore "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	xdsdiscovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
)

type (
	xdsNodeHash struct{}

	xdsCacheLogger struct {
		Logger *slog.Logger
	}

	xdsCallbacks struct {
		Logger *slog.Logger
	}
)

// Node hash

func (h xdsNodeHash) ID(node *xdscore.Node) string {
	return globalSnapshotKey
}

// Cache logger

func (l *xdsCacheLogger) Debugf(format string, args ...any) {
	l.Logger.Debug(fmt.Sprintf(format, args...))
}

func (l *xdsCacheLogger) Infof(format string, args ...any) {
	l.Logger.Info(fmt.Sprintf(format, args...))
}

func (l *xdsCacheLogger) Warnf(format string, args ...any) {
	l.Logger.Warn(fmt.Sprintf(format, args...))
}

func (l *xdsCacheLogger) Errorf(format string, args ...any) {
	l.Logger.Error(fmt.Sprintf(format, args...))
}

// Callbacks

func (c *xdsCallbacks) OnStreamOpen(
	ctx context.Context,
	streamID int64,
	typeURL string,
) error {
	c.Logger.InfoContext(
		ctx,
		"xds stream opened",
		"stream_id", streamID,
		"type_url", typeURL,
	)

	return nil
}

func (c *xdsCallbacks) OnStreamClosed(
	_ int64,
	_ *xdscore.Node,
) {
}

func (c *xdsCallbacks) OnStreamRequest(
	streamID int64,
	request *xdsdiscovery.DiscoveryRequest,
) error {
	c.Logger.Debug(
		"xds stream request",
		"stream_id", streamID,
		"node_id", request.GetNode().GetId(),
		"type_url", request.GetTypeUrl(),
		"version_info", request.GetVersionInfo(),
		"response_nonce", request.GetResponseNonce(),
		"error_detail", request.GetErrorDetail(),
	)

	return nil
}

func (c *xdsCallbacks) OnStreamResponse(
	ctx context.Context,
	streamID int64,
	request *xdsdiscovery.DiscoveryRequest,
	response *xdsdiscovery.DiscoveryResponse,
) {
	c.Logger.DebugContext(
		ctx,
		"xds stream response",
		"stream_id", streamID,
		"node_id", request.GetNode().GetId(),
		"request_type_url", request.GetTypeUrl(),
		"type_url", response.GetTypeUrl(),
		"version_info", response.GetVersionInfo(),
		"nonce", response.GetNonce(),
		"response_nonce", request.GetResponseNonce(),
		"resources_count", len(response.GetResources()),
	)
}

func (c *xdsCallbacks) OnFetchRequest(
	_ context.Context,
	_ *xdsdiscovery.DiscoveryRequest,
) error {
	return nil
}

func (c *xdsCallbacks) OnFetchResponse(
	_ *xdsdiscovery.DiscoveryRequest,
	_ *xdsdiscovery.DiscoveryResponse,
) {
}

func (c *xdsCallbacks) OnDeltaStreamOpen(
	_ context.Context,
	_ int64,
	_ string,
) error {
	return nil
}

func (c *xdsCallbacks) OnDeltaStreamClosed(
	_ int64,
	_ *xdscore.Node,
) {
}

func (c *xdsCallbacks) OnStreamDeltaRequest(
	_ int64,
	_ *xdsdiscovery.DeltaDiscoveryRequest,
) error {
	return nil
}

func (c *xdsCallbacks) OnStreamDeltaResponse(
	_ int64,
	_ *xdsdiscovery.DeltaDiscoveryRequest,
	_ *xdsdiscovery.DeltaDiscoveryResponse,
) {
}
