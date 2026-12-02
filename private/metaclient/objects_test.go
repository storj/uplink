// Copyright (C) 2026 Storj Labs, Inc.
// See LICENSE for copying information.

package metaclient

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"storj.io/common/pb"
)

func TestObjectFromRawObjectItemDeleteMarker(t *testing.T) {
	created := time.Now()
	version := []byte{1, 2, 3}

	for _, test := range []struct {
		name          string
		status        pb.Object_Status
		wantVersion   []byte
		wantVersioned bool
	}{
		{"versioned", pb.Object_DELETE_MARKER_VERSIONED, version, true},
		{"unversioned", pb.Object_DELETE_MARKER_UNVERSIONED, nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			object, err := new(DB).ObjectFromRawObjectItem(context.Background(), "bucket", "key", RawObjectItem{
				Bucket:  "bucket",
				Version: version,
				Status:  int32(test.status),
				Created: created,
			})
			require.NoError(t, err)
			require.True(t, object.IsDeleteMarker)
			require.Equal(t, test.wantVersioned, object.IsVersioned)
			require.Equal(t, test.wantVersion, object.Version)
			require.Equal(t, created, object.Created)
			require.Empty(t, object.UserData.Custom)
		})
	}
}
