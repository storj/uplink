// Copyright (C) 2020 Storj Labs, Inc.
// See LICENSE for copying information.

package transport

import (
	"context"

	"storj.io/common/rpc/rpcpool"
	"storj.io/uplink"
	"storj.io/uplink/internal/expose"
)

// SetConnectionPool configures connection pool on the passed in config. If
// argument pool is nil, it will clear the pool on the config.
func SetConnectionPool(ctx context.Context, config *uplink.Config, pool *rpcpool.Pool) error {
	expose.ConfigSetConnectionPool(config, pool)
	return nil
}

// SetSatelliteConnectionPool configures connection pool (for satellite) on the passed in config. If
// argument pool is nil, it will clear the pool on the config.
func SetSatelliteConnectionPool(ctx context.Context, config *uplink.Config, pool *rpcpool.Pool) error {
	expose.ConfigSetSatelliteConnectionPool(config, pool)
	return nil
}

// SetMaximumBufferSize sets maximumBufferSize in config.
func SetMaximumBufferSize(config *uplink.Config, maximumBufferSize int) {
	expose.ConfigSetMaximumBufferSize(config, maximumBufferSize)
}

// SetDecodeParallelism sets the most goroutines that decode a downloaded
// segment at once. Decoding in parallel speeds up a download whose decoding is
// limited by one core, up to the number of idle cores, but it makes no
// difference when many downloads already keep every core busy, as on a
// gateway, and each download then buffers more. With 0 or 1, the default, a
// segment is decoded on the reading goroutine.
func SetDecodeParallelism(config *uplink.Config, parallelism int) {
	expose.ConfigSetDecodeParallelism(config, parallelism)
}

// DisableBackgroundQoS sets disableBackgroundQoS in config.
func DisableBackgroundQoS(config *uplink.Config, disabled bool) {
	expose.ConfigDisableBackgroundQoS(config, disabled)
}
