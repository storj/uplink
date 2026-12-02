// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package metaclient

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGetObjectParamsIncludeDeleteMarker(t *testing.T) {
	params := GetObjectParams{IncludeDeleteMarker: true}
	require.True(t, params.toRequest(nil).IncludeDeleteMarker)
}
