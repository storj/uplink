// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package metaclient

import (
	"testing"

	"github.com/stretchr/testify/require"

	"storj.io/common/pb"
)

func TestNullVersionParams(t *testing.T) {
	require.True(t, (&GetObjectParams{NullVersion: true}).toRequest(nil).NullVersion)
	require.True(t, (&DownloadObjectParams{NullVersion: true}).toRequest(nil).NullVersion)
	require.True(t, (&BeginDeleteObjectParams{NullVersion: true}).toRequest(nil).NullVersion)

	deleteParams := DeleteObjectsParams{Items: []RawDeleteObjectsItem{{NullVersion: true}}}
	require.True(t, deleteParams.toRequest(nil).Items[0].NullVersion)

	items := newDeleteObjectsResponse(&pb.DeleteObjectsResponse{
		Items: []*pb.DeleteObjectsResponseItem{{RequestedNullVersion: true}},
	})
	require.Equal(t, []RawDeleteObjectsResultItem{{RequestedNullVersion: true}}, items)
}
