// Copyright (C) 2019 Storj Labs, Inc.
// See LICENSE for copying information.

package metaclient

import (
	"context"
	"crypto/rand"
	"errors"
	"maps"
	"strings"
	"time"

	"github.com/zeebo/errs"

	"storj.io/common/base58"
	"storj.io/common/encryption"
	"storj.io/common/paths"
	"storj.io/common/pb"
	"storj.io/common/storj"
)

var contentTypeKey = "content-type"

// Meta info about a segment.
type Meta struct {
	Modified   time.Time
	Expiration time.Time
	Size       int64
	Data       []byte
}

// GetObjectIPs returns the IP addresses of the nodes which hold the object.
func (db *DB) GetObjectIPs(ctx context.Context, bucket Bucket, key string) (_ *GetObjectIPsResponse, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket.Name == "" {
		return nil, ErrNoBucket.New("")
	}

	if key == "" {
		return nil, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket.Name, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return nil, err
	}

	return db.metainfo.GetObjectIPs(ctx, GetObjectIPsParams{
		Bucket:             []byte(bucket.Name),
		EncryptedObjectKey: []byte(encPath.Raw()),
	})
}

// ModifyObject modifies a committed object.
func (db *DB) ModifyObject(ctx context.Context, bucket, key string) (object *MutableObject, err error) {
	defer mon.Task()(&ctx)(&err)
	return nil, errors.New("not implemented")
}

// GetPendingObjectMetadata returns the user data of an upload.
func (db *DB) GetPendingObjectMetadata(ctx context.Context, bucket, key, uploadID string) (userData ObjectUserData, err error) {
	defer mon.Task()(&ctx)(&err)

	switch {
	case bucket == "":
		return ObjectUserData{}, ErrNoBucket.New("")
	case key == "":
		return ObjectUserData{}, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return ObjectUserData{}, errs.Wrap(err)
	}

	decodedStreamID, version, err := base58.CheckDecode(uploadID)
	if err != nil || version != 1 {
		return ObjectUserData{}, ErrUploadIDInvalid.New("")
	}

	id, err := storj.StreamIDFromBytes(decodedStreamID)
	if err != nil {
		return ObjectUserData{}, ErrUploadIDInvalid.Wrap(err)
	}

	encUserData, err := db.metainfo.GetPendingObjectMetadata(ctx, GetPendingObjectMetadataParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(encPath.Raw()),
		StreamID:           id,
	})
	if err != nil {
		return ObjectUserData{}, errs.Wrap(err)
	}

	streamInfo, _, userData, err := db.typedDecryptStreamInfo(ctx, bucket, paths.NewUnencrypted(key), encUserData)
	if err != nil {
		return ObjectUserData{}, err
	}

	userData.Custom, err = customMetadataFromStreamInfo(streamInfo)
	if err != nil {
		return ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	return userData, nil
}

// UpdateObjectMetadataOptions contains additional options for replacing an object's user data.
type UpdateObjectMetadataOptions struct {
	// CustomOnly, if set, ensures that the operation will only succeed if the object's user data
	// consists solely of custom metadata. If the user data contains additional information such
	// as an ETag or checksum, the operation will fail.
	//
	// This field is set by the public API. User data must be updated atomically, and public API
	// operations only operate on custom metadata. Therefore, the operation must fail if the
	// existing user data includes additional fields (for example, the ETag or checksum) to prevent
	// the unintentional removal of user data set by the private API.
	CustomOnly bool

	Version []byte
}

// UpdateObjectMetadata replaces the custom metadata for the object at the specific key with newMetadata.
// Any existing custom metadata will be deleted.
func (db *DB) UpdateObjectMetadata(ctx context.Context, bucket, key string, userData ObjectUserData, opts UpdateObjectMetadataOptions) (err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return ErrNoBucket.New("")
	}

	if key == "" {
		return ErrNoPath.New("")
	}

	if err := userData.Checksum.Validate(); err != nil {
		return ErrInvalidChecksum.Wrap(err)
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return errs.Wrap(err)
	}

	// TODO: check if we could avoid this round-trip to satellite
	// At the moment, we need to get the object for two reason:
	//   1. Retrieve the backward-compatibility metadata
	//      (max segment size and last segment size)
	//      and copy it to the new metadata.
	//   2. Retrieve the object's encryption parameters
	//      and use them for encrypting the new metadata.
	// With a version, the update is of that version, which the satellite only updates if it's
	// the latest.
	objectInfo, err := db.metainfo.GetObject(ctx, GetObjectParams{
		Bucket:                     []byte(bucket),
		EncryptedObjectKey:         []byte(encPath.Raw()),
		Version:                    opts.Version,
		RedundancySchemePerSegment: true,
	})
	if err != nil {
		return errs.Wrap(err)
	}

	object, err := db.ObjectFromRawObjectItem(ctx, bucket, key, objectInfo)
	if err != nil {
		return errs.Wrap(err)
	}

	if opts.CustomOnly {
		userData = ObjectUserData{Custom: userData.Custom}
	}
	encryptedUserData, err := db.encryptUserData(bucket, key, object, userData)
	if err != nil {
		return errs.Wrap(err)
	}

	return db.metainfo.UpdateObjectMetadata(ctx, UpdateObjectMetadataParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(encPath.Raw()),
		StreamID:           object.Stream.ID,
		EncryptedUserData:  encryptedUserData,
		Includes: &ObjectUserDataIncludes{
			Custom:   true,
			ETag:     !opts.CustomOnly,
			Checksum: !opts.CustomOnly,
		},
	})
}

// encryptUserData encrypts userData for the object at bucket and key, which has the segments and
// cipher suite of object, with a new metadata key.
func (db *DB) encryptUserData(bucket, key string, object Object, userData ObjectUserData) (EncryptedUserData, error) {
	cipherSuite := object.CipherSuite

	metadataBytes, err := pb.Marshal(&pb.SerializableMeta{
		UserDefined: userData.Custom,
	})
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	streamInfo, err := pb.Marshal(&pb.StreamInfo{
		SegmentsSize:    object.FixedSegmentSize,
		LastSegmentSize: object.LastSegment.Size,
		Metadata:        metadataBytes,
	})
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	derivedKey, err := encryption.DeriveContentKey(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	var metadataKey storj.Key
	// generate random key for encrypting the segment's content
	_, err = rand.Read(metadataKey[:])
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	var encryptedKeyNonce storj.Nonce
	// generate random nonce for encrypting the metadata key
	_, err = rand.Read(encryptedKeyNonce[:])
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	encryptedKey, err := encryption.EncryptKey(&metadataKey, cipherSuite, derivedKey, &encryptedKeyNonce)
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	// encrypt metadata with the content encryption key and zero nonce.
	encryptedStreamInfo, err := encryption.Encrypt(streamInfo, cipherSuite, &metadataKey, &storj.Nonce{})
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	// TODO should we commit StreamMeta or commit only encrypted StreamInfo
	streamMetaBytes, err := pb.Marshal(&pb.StreamMeta{
		EncryptedStreamInfo: encryptedStreamInfo,
	})
	if err != nil {
		return EncryptedUserData{}, errs.Wrap(err)
	}

	var encryptedETag, encryptedChecksum []byte
	if len(userData.ETag) > 0 {
		encryptedETag, err = encryption.Encrypt(userData.ETag, cipherSuite, &metadataKey, &storj.Nonce{1})
		if err != nil {
			return EncryptedUserData{}, errs.Wrap(err)
		}
	}

	// encryption.Encrypt returns a non-nil value even for empty inputs.
	// Only encrypt when a checksum is present to prevent sending a non-nil
	// checksum alongside a zero checksum algorithm.
	if len(userData.Checksum.Value) > 0 {
		encryptedChecksum, err = encryption.Encrypt(userData.Checksum.Value, cipherSuite, &metadataKey, &storj.Nonce{2})
		if err != nil {
			return EncryptedUserData{}, errs.Wrap(err)
		}
	}

	return EncryptedUserData{
		EncryptedMetadata:             streamMetaBytes,
		EncryptedMetadataEncryptedKey: encryptedKey,
		EncryptedMetadataNonce:        encryptedKeyNonce,
		EncryptedETag:                 encryptedETag,
		ChecksumAlgorithm:             userData.Checksum.Algorithm,
		IsChecksumComposite:           userData.Checksum.IsComposite,
		EncryptedChecksum:             encryptedChecksum,
	}, nil
}

// SetObjectLegalHold sets a legal hold configuration for the object at the specific key and version ID.
func (db *DB) SetObjectLegalHold(ctx context.Context, bucket, key string, version []byte, enabled bool) (err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return ErrNoBucket.New("")
	}

	if key == "" {
		return ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return err
	}

	return db.metainfo.SetObjectLegalHold(ctx, SetObjectLegalHoldParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(encPath.Raw()),
		ObjectVersion:      version,
		Enabled:            enabled,
	})
}

// GetObjectLegalHold retrieves a legal hold configuration for the object at the specific key and version ID.
func (db *DB) GetObjectLegalHold(ctx context.Context, bucket, key string, version []byte) (_ bool, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return false, ErrNoBucket.New("")
	}

	if key == "" {
		return false, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return false, err
	}

	return db.metainfo.GetObjectLegalHold(ctx, GetObjectLegalHoldParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(encPath.Raw()),
		ObjectVersion:      version,
	})
}

// SetObjectRetentionOptions contains additional options for setting an object's retention.
type SetObjectRetentionOptions struct {
	BypassGovernanceRetention bool
}

// SetObjectRetention sets the retention for the object at the specific key and version ID.
func (db *DB) SetObjectRetention(ctx context.Context, bucket, key string, version []byte, retention Retention, opts SetObjectRetentionOptions) (err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return ErrNoBucket.New("")
	}

	if key == "" {
		return ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return err
	}

	return db.metainfo.SetObjectRetention(ctx, SetObjectRetentionParams{
		Bucket:                    []byte(bucket),
		EncryptedObjectKey:        []byte(encPath.Raw()),
		ObjectVersion:             version,
		Retention:                 retention,
		BypassGovernanceRetention: opts.BypassGovernanceRetention,
	})
}

// GetObjectRetention retrieves the retention for the object at the specific key and version ID.
func (db *DB) GetObjectRetention(ctx context.Context, bucket, key string, version []byte) (retention *Retention, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return nil, ErrNoBucket.New("")
	}

	if key == "" {
		return nil, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return nil, err
	}

	return db.metainfo.GetObjectRetention(ctx, GetObjectRetentionParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(encPath.Raw()),
		ObjectVersion:      version,
	})
}

// DeleteObjectOptions contains additional options for deleting objects.
type DeleteObjectOptions struct {
	BypassGovernanceRetention bool

	// ReportMissingBucket asks the satellite to report a missing bucket as ErrBucketNotFound,
	// rather than as deleting nothing.
	ReportMissingBucket bool

	IfMatchStreamID storj.StreamID
	IfMatch         []string

	// NullVersion selects the object's null version: the unversioned version
	// that predates versioning, or one written while versioning was suspended.
	NullVersion bool
}

// DeleteObject deletes an object from database.
func (db *DB) DeleteObject(ctx context.Context, bucket, key string, version []byte, options DeleteObjectOptions) (_ Object, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return Object{}, ErrNoBucket.New("")
	}

	if len(key) == 0 {
		return Object{}, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return Object{}, err
	}

	object, err := db.metainfo.BeginDeleteObject(ctx, BeginDeleteObjectParams{
		Bucket:                    []byte(bucket),
		EncryptedObjectKey:        []byte(encPath.Raw()),
		Version:                   version,
		NullVersion:               options.NullVersion,
		BypassGovernanceRetention: options.BypassGovernanceRetention,
		ReportMissingBucket:       options.ReportMissingBucket,
		IfMatchStreamID:           options.IfMatchStreamID,
		IfMatch:                   options.IfMatch,
	})
	if err != nil {
		return Object{}, err
	}

	return db.ObjectFromRawObjectItem(ctx, bucket, key, object)
}

// DeleteObjectsOptions contains additional options for deleting multiple objects from a bucket.
type DeleteObjectsOptions struct {
	BypassGovernanceRetention bool
	Quiet                     bool
}

// DeleteObjectsItem describes the location of an object in a bucket to be deleted.
type DeleteObjectsItem struct {
	ObjectKey       string
	Version         []byte
	IfMatchStreamID storj.StreamID
	IfMatch         []string
	// NullVersion selects the object's null version instead of the version
	// named by Version or the last committed version.
	NullVersion bool
}

// DeleteObjectsResultItem represents the result of an individual DeleteObjects deletion.
type DeleteObjectsResultItem struct {
	ObjectKey            string
	RequestedVersion     []byte
	RequestedNullVersion bool

	Removed *DeleteObjectsResultItemRemoved
	Marker  *DeleteObjectsResultItemMarker

	Status storj.DeleteObjectsStatus
}

// DeleteObjects deletes multiple objects from a bucket.
func (db *DB) DeleteObjects(ctx context.Context, bucket string, items []DeleteObjectsItem, options DeleteObjectsOptions) (resultItems []DeleteObjectsResultItem, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return nil, ErrNoBucket.New("")
	}

	if len(items) == 0 {
		return nil, ErrDeleteObjectsNoItems.New("")
	}

	params := DeleteObjectsParams{
		Bucket:                    []byte(bucket),
		Items:                     make([]RawDeleteObjectsItem, 0, len(items)),
		BypassGovernanceRetention: options.BypassGovernanceRetention,
		Quiet:                     options.Quiet,
	}

	resultItems = make([]DeleteObjectsResultItem, 0, len(items))

	for _, item := range items {
		if len(item.ObjectKey) == 0 {
			return nil, ErrNoPath.New("")
		}

		encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(item.ObjectKey), db.encStore)
		if err != nil {
			if encryption.ErrMissingEncryptionBase.Has(err) {
				resultItems = append(resultItems, DeleteObjectsResultItem{
					ObjectKey:            item.ObjectKey,
					RequestedVersion:     item.Version,
					RequestedNullVersion: item.NullVersion,
					Status:               storj.DeleteObjectsStatusUnauthorized,
				})
				continue
			}
			return nil, err
		}

		params.Items = append(params.Items, RawDeleteObjectsItem{
			EncryptedObjectKey: []byte(encPath.Raw()),
			Version:            item.Version,
			IfMatchStreamID:    item.IfMatchStreamID,
			IfMatch:            item.IfMatch,
			NullVersion:        item.NullVersion,
		})
	}

	if len(params.Items) == 0 {
		return resultItems, nil
	}

	rawResultItems, err := db.metainfo.DeleteObjects(ctx, params)
	if err != nil {
		return nil, err
	}

	for _, rawItem := range rawResultItems {
		unencPath, err := encryption.DecryptPathWithStoreCipher(bucket, paths.NewEncrypted(string(rawItem.EncryptedObjectKey)), db.encStore)
		if err != nil {
			return nil, err
		}

		resultItems = append(resultItems, DeleteObjectsResultItem{
			ObjectKey:            unencPath.Raw(),
			RequestedVersion:     rawItem.RequestedVersion,
			RequestedNullVersion: rawItem.RequestedNullVersion,
			Removed:              rawItem.Removed,
			Marker:               rawItem.Marker,
			Status:               rawItem.Status,
		})
	}

	return resultItems, nil
}

// ModifyPendingObject creates an interface for updating a partially uploaded object.
func (db *DB) ModifyPendingObject(ctx context.Context, bucket, key string) (object *MutableObject, err error) {
	defer mon.Task()(&ctx)(&err)
	return nil, errors.New("not implemented")
}

// ListPendingObjects lists pending objects in bucket based on the ListOptions.
func (db *DB) ListPendingObjects(ctx context.Context, bucket string, options ListOptions) (list ObjectList, err error) {
	defer mon.Task()(&ctx)(&err)
	return ObjectList{}, errors.New("not implemented")
}

// ListPendingObjectStreams lists streams for a specific pending object key.
func (db *DB) ListPendingObjectStreams(ctx context.Context, bucket string, options ListOptions) (list ObjectList, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return ObjectList{}, ErrNoBucket.New("")
	}

	var startAfter []byte
	switch options.Direction {
	// TODO for now we are supporting only After
	// case Forward:
	// 	// forward lists forwards from cursor, including cursor
	// 	startAfter = keyBefore(options.Cursor)
	case After:
		// after lists forwards from cursor, without cursor
		startAfter = options.CursorEnc
	default:
		return ObjectList{}, errClass.New("invalid direction %d", options.Direction)
	}

	pi, err := encryption.GetPrefixInfo(bucket, paths.NewUnencrypted(options.Prefix), db.encStore)
	if err != nil {
		return ObjectList{}, errClass.Wrap(err)
	}

	resp, err := db.metainfo.ListPendingObjectStreams(ctx, ListPendingObjectStreamsParams{
		Bucket:             []byte(bucket),
		EncryptedObjectKey: []byte(pi.PathEnc.Raw()),
		EncryptedCursor:    startAfter,
		Limit:              int32(options.Limit),
	})
	if err != nil {
		return ObjectList{}, errClass.Wrap(err)
	}

	objectsList, err := db.pendingObjectsFromRawObjectList(ctx, resp.Items, pi)
	if err != nil {
		return ObjectList{}, errClass.Wrap(err)
	}

	var cursor []byte
	if len(objectsList) > 0 {
		cursor = objectsList[len(objectsList)-1].Stream.ID.Bytes()
	}

	return ObjectList{
		Bucket: bucket,
		Prefix: options.Prefix,
		More:   resp.More,
		Items:  objectsList,
		Cursor: cursor,
	}, nil
}

func (db *DB) pendingObjectsFromRawObjectList(ctx context.Context, items []RawObjectListItem, pi *encryption.PrefixInfo) (objectList []Object, err error) {
	objectList = make([]Object, 0, len(items))

	for _, item := range items {
		stream, streamMeta, userData, err := db.typedDecryptStreamInfo(ctx, pi.Bucket, pi.PathUnenc, item.EncryptedUserData)
		if err != nil {
			// skip items that cannot be decrypted
			if encryption.ErrDecryptFailed.Has(err) {
				continue
			}
			return nil, errClass.Wrap(err)
		}

		object, err := db.objectFromRawObjectListItem(pi.Bucket, pi.PathUnenc.Raw(), item, stream, streamMeta, userData)
		if err != nil {
			return nil, errClass.Wrap(err)
		}

		objectList = append(objectList, object)
	}

	return objectList, nil
}

// ListObjects lists objects in bucket based on the ListOptions.
func (db *DB) ListObjects(ctx context.Context, bucket string, options ListOptions) (list ObjectList, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return ObjectList{}, ErrNoBucket.New("")
	}

	var startAfter string
	switch options.Direction {
	// TODO for now we are supporting only After
	// case Forward:
	// 	// forward lists forwards from cursor, including cursor
	// 	startAfter = keyBefore(options.Cursor)
	case After:
		// after lists forwards from cursor, without cursor
		startAfter = options.Cursor
	default:
		return ObjectList{}, errClass.New("invalid direction %d", options.Direction)
	}

	// TODO: we should let libuplink users be able to determine what metadata fields they request as well
	// metaFlags := meta.All
	// if db.pathCipher(bucket) == EncNull || db.pathCipher(bucket) == EncNullBase64URL {
	// 	metaFlags = meta.None
	// }

	// TODO use flags with listing
	// if metaFlags&meta.Size != 0 {
	// Calculating the stream's size require also the user-defined metadata,
	// where stream store keeps info about the number of segments and their size.
	// metaFlags |= meta.UserDefined
	// }

	pi, err := encryption.GetPrefixInfo(bucket, paths.NewUnencrypted(options.Prefix), db.encStore)
	if err != nil {
		return ObjectList{}, errClass.Wrap(err)
	}

	delimiter := "/"
	if options.Delimiter != "" {
		if options.Delimiter != "/" && pi.Cipher != storj.EncNull {
			return ObjectList{}, ErrUnsupportedDelimiter.New("%q", options.Delimiter)
		}
		delimiter = options.Delimiter
	}

	encPrefix := []byte(pi.ParentEnc.Raw())
	if pi.Cipher == storj.EncNull {
		encPrefix = []byte(options.Prefix)
	}

	if options.Prefix != "" && !strings.HasSuffix(options.Prefix, "/") && pi.Cipher != storj.EncNull {
		return ObjectList{}, errClass.New("prefix should end with slash")
	}

	startAfter, err = encryption.EncryptPathRaw(startAfter, pi.Cipher, &pi.ParentKey)
	if err != nil {
		return ObjectList{}, errClass.Wrap(err)
	}

	startAfterEnc := []byte(startAfter)
	if len(options.CursorEnc) > 0 {
		startAfterEnc = options.CursorEnc
	}
	versionCursor := options.VersionCursor

	var m bool
	var objectsList []Object
	// Keep looking until we find an object we can decrypt or we run out of objects
	for {
		items, more, err := db.metainfo.ListObjects(ctx, ListObjectsParams{
			Bucket:          []byte(bucket),
			Delimiter:       []byte(delimiter),
			EncryptedPrefix: encPrefix,
			EncryptedCursor: startAfterEnc,
			Limit:           int32(options.Limit),

			IncludeCustomMetadata:       options.IncludeCustomMetadata,
			IncludeSystemMetadata:       options.IncludeSystemMetadata,
			IncludeETag:                 options.IncludeETag,
			IncludeETagOrCustomMetadata: options.IncludeETagOrCustomMetadata,
			IncludeChecksum:             options.IncludeChecksum,

			Recursive:          options.Recursive,
			Status:             options.Status,
			IncludeAllVersions: options.IncludeAllVersions,
			VersionCursor:      versionCursor,
			ArbitraryPrefix:    pi.Cipher == storj.EncNull,
		})
		if err != nil {
			return ObjectList{}, errClass.Wrap(err)
		}
		m = more

		objectsList, err = db.objectsFromRawObjectList(ctx, items, pi, []byte(delimiter))
		if err != nil {
			return ObjectList{}, errClass.Wrap(err)
		}

		if len(items) > 0 {
			startAfterEnc = items[len(items)-1].EncryptedObjectKey
			versionCursor = items[len(items)-1].Version
		}

		if len(objectsList) != 0 || !more {
			break
		}
	}

	return ObjectList{
		Bucket:        bucket,
		Prefix:        options.Prefix,
		More:          m,
		Items:         objectsList,
		Cursor:        startAfterEnc,
		VersionCursor: versionCursor,
	}, nil
}

func (db *DB) objectsFromRawObjectList(ctx context.Context, items []RawObjectListItem, pi *encryption.PrefixInfo, delimiter []byte) (objectList []Object, err error) {
	objectList = make([]Object, 0, len(items))

	for _, item := range items {
		unencItem, err := encryption.DecryptPathRaw(string(item.EncryptedObjectKey), pi.Cipher, &pi.ParentKey)
		if err != nil {
			// skip items that cannot be decrypted
			if encryption.ErrDecryptFailed.Has(err) {
				continue
			}
			return nil, errClass.Wrap(err)
		}

		var unencKey paths.Unencrypted
		if pi.Cipher == storj.EncNull && pi.PathEnc.Valid() {
			unencKey = paths.NewUnencrypted(pi.PathEnc.Raw() + unencItem)
		} else if pi.ParentEnc.Valid() {
			unencKey = paths.NewUnencrypted(pi.ParentUnenc.Raw() + string(delimiter) + unencItem)
		} else {
			unencKey = paths.NewUnencrypted(unencItem)
		}

		stream, streamMeta, userData, err := db.typedDecryptStreamInfo(ctx, pi.Bucket, unencKey, item.EncryptedUserData)
		if err != nil {
			// skip items that cannot be decrypted
			if encryption.ErrDecryptFailed.Has(err) {
				continue
			}
			return nil, errClass.Wrap(err)
		}

		object, err := db.objectFromRawObjectListItem(pi.Bucket, unencItem, item, stream, streamMeta, userData)
		if err != nil {
			return nil, errClass.Wrap(err)
		}

		objectList = append(objectList, object)
	}

	return objectList, nil
}

// DownloadOptions contains additional options for downloading.
type DownloadOptions struct {
	Range StreamRange

	ServerSideCopy bool

	// ReportMissingBucket asks the satellite to report a missing bucket as ErrBucketNotFound,
	// rather than as a missing object.
	ReportMissingBucket bool

	// NullVersion selects the object's null version: the unversioned version
	// that predates versioning, or one written while versioning was suspended.
	NullVersion bool
}

// DownloadInfo contains response for DownloadObject.
type DownloadInfo struct {
	Object             Object
	EncPath            paths.Encrypted
	DownloadedSegments []DownloadSegmentWithRSResponse
	ListSegments       ListSegmentsResponse
	Range              StreamRange
}

// DownloadObject gets object information, lists segments and downloads the first segment.
func (db *DB) DownloadObject(ctx context.Context, bucket, key string, version []byte, options DownloadOptions) (info DownloadInfo, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return DownloadInfo{}, ErrNoBucket.New("")
	}
	if key == "" {
		return DownloadInfo{}, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return DownloadInfo{}, err
	}

	resp, err := db.metainfo.DownloadObject(ctx, DownloadObjectParams{
		Bucket:              []byte(bucket),
		EncryptedObjectKey:  []byte(encPath.Raw()),
		Version:             version,
		Range:               options.Range,
		ServerSideCopy:      options.ServerSideCopy,
		ReportMissingBucket: options.ReportMissingBucket,
		NullVersion:         options.NullVersion,
	})
	if err != nil {
		return DownloadInfo{}, err
	}

	info, err = db.newDownloadInfo(ctx, bucket, key, encPath, resp, options.Range)
	if err != nil {
		return DownloadInfo{}, err
	}

	for info.ListSegments.More {
		var cursor SegmentPosition
		if len(info.ListSegments.Items) > 0 {
			last := info.ListSegments.Items[len(info.ListSegments.Items)-1]
			cursor = last.Position
		}

		result, err := db.ListSegments(ctx, ListSegmentsParams{
			StreamID: info.Object.Stream.ID,
			Cursor:   cursor,
			Range:    info.Range,
		})
		if err != nil {
			return DownloadInfo{}, err
		}

		info.ListSegments.Items = append(info.ListSegments.Items, result.Items...)
		info.ListSegments.More = result.More
	}

	return info, nil
}

func (db *DB) newDownloadInfo(ctx context.Context, bucket, key string, encPath paths.Encrypted, response DownloadObjectResponse, streamRange StreamRange) (DownloadInfo, error) {
	object, err := db.ObjectFromRawObjectItem(ctx, bucket, key, response.Object)
	if err != nil {
		return DownloadInfo{}, err
	}

	return DownloadInfo{
		Object:             object,
		EncPath:            encPath,
		DownloadedSegments: response.DownloadedSegments,
		ListSegments:       response.ListSegments,
		Range:              streamRange.Normalize(object.Size),
	}, nil
}

// ListSegments returns paged segments list.
func (db *DB) ListSegments(ctx context.Context, params ListSegmentsParams) (response ListSegmentsResponse, err error) {
	result, err := db.metainfo.ListSegments(ctx, params)
	if err != nil {
		return ListSegmentsResponse{}, err
	}
	return result, nil
}

// GetObjectOptions contains additional options for GetObjectWithOptions.
type GetObjectOptions struct {
	// ReportMissingBucket asks the satellite to report a missing bucket as ErrBucketNotFound,
	// rather than as a missing object.
	ReportMissingBucket bool
	// IncludeDeleteMarker returns the latest version when it's a delete marker, rather than
	// ErrObjectNotFound. It has no effect with a version.
	IncludeDeleteMarker bool

	// NullVersion selects the object's null version: the unversioned version
	// that predates versioning, or one written while versioning was suspended.
	NullVersion bool
}

// GetObject returns information about an object.
func (db *DB) GetObject(ctx context.Context, bucket, key string, version []byte) (info Object, err error) {
	return db.GetObjectWithOptions(ctx, bucket, key, version, GetObjectOptions{})
}

// GetObjectWithOptions returns information about an object.
func (db *DB) GetObjectWithOptions(ctx context.Context, bucket, key string, version []byte, options GetObjectOptions) (info Object, err error) {
	defer mon.Task()(&ctx)(&err)

	if bucket == "" {
		return Object{}, ErrNoBucket.New("")
	}

	if key == "" {
		return Object{}, ErrNoPath.New("")
	}

	encPath, err := encryption.EncryptPathWithStoreCipher(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return Object{}, err
	}

	objectInfo, err := db.metainfo.GetObject(ctx, GetObjectParams{
		Bucket:                     []byte(bucket),
		EncryptedObjectKey:         []byte(encPath.Raw()),
		Version:                    version,
		RedundancySchemePerSegment: true,
		ReportMissingBucket:        options.ReportMissingBucket,
		IncludeDeleteMarker:        options.IncludeDeleteMarker,
		NullVersion:                options.NullVersion,
	})
	if err != nil {
		return Object{}, err
	}

	return db.ObjectFromRawObjectItem(ctx, bucket, key, objectInfo)
}

// CommitObject commits an object.
func (db *DB) CommitObject(ctx context.Context, bucket, key, uploadID string, encryptionParameters storj.EncryptionParameters, opts CommitUploadOptions) (info Object, err error) {
	defer mon.Task()(&ctx)(&err)

	switch {
	case bucket == "":
		return Object{}, ErrNoBucket.New("")
	case key == "":
		return Object{}, ErrNoPath.New("")
	case uploadID == "":
		return Object{}, ErrUploadIDInvalid.New("")
	}

	if err := opts.UserData.Checksum.Validate(); err != nil {
		return Object{}, ErrInvalidChecksum.Wrap(err)
	}

	decodedStreamID, version, err := base58.CheckDecode(uploadID)
	if err != nil || version != 1 {
		return Object{}, ErrUploadIDInvalid.New("")
	}

	id, err := storj.StreamIDFromBytes(decodedStreamID)
	if err != nil {
		return Object{}, err
	}

	commitObjParams, err := db.fillUserData(bucket, key, id, opts.UserData, encryptionParameters)
	if err != nil {
		return Object{}, err
	}
	commitObjParams.IfNoneMatch = opts.IfNoneMatch
	commitObjParams.IfMatch = opts.IfMatch
	commitObjParams.IfMatchStreamID = opts.IfMatchStreamID

	response, err := db.metainfo.CommitObjectWithResponse(ctx, commitObjParams)
	if err != nil {
		return Object{}, err
	}

	return db.ObjectFromRawObjectItem(ctx, bucket, key, response.Object)
}

func (db *DB) fillUserData(bucket, key string, id storj.StreamID, userData ObjectUserData, encryptionParameters storj.EncryptionParameters) (CommitObjectParams, error) {
	commitObjParams := CommitObjectParams{
		StreamID: id,
		EncryptedUserData: EncryptedUserData{
			ChecksumAlgorithm:   userData.Checksum.Algorithm,
			IsChecksumComposite: userData.Checksum.IsComposite,
		},
	}

	if !userData.RequiresEncryption() {
		return commitObjParams, nil
	}

	clone := make(map[string]string, len(userData.Custom))
	maps.Copy(clone, userData.Custom)

	metadataBytes, err := pb.Marshal(&pb.SerializableMeta{
		UserDefined: clone,
	})
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	streamInfo, err := pb.Marshal(&pb.StreamInfo{
		Metadata: metadataBytes,
	})
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	derivedKey, err := encryption.DeriveContentKey(bucket, paths.NewUnencrypted(key), db.encStore)
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	var metadataKey storj.Key
	// generate random key for encrypting the segment's content
	_, err = rand.Read(metadataKey[:])
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	var encryptedKeyNonce storj.Nonce
	// generate random nonce for encrypting the metadata key
	_, err = rand.Read(encryptedKeyNonce[:])
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	encryptedKey, err := encryption.EncryptKey(&metadataKey, encryptionParameters.CipherSuite, derivedKey, &encryptedKeyNonce)
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	// encrypt metadata with the content encryption key and zero nonce.
	encryptedStreamInfo, err := encryption.Encrypt(streamInfo, encryptionParameters.CipherSuite, &metadataKey, &storj.Nonce{})
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	// TODO should we commit StreamMeta or commit only encrypted StreamInfo
	streamMetaBytes, err := pb.Marshal(&pb.StreamMeta{
		EncryptedStreamInfo: encryptedStreamInfo,
	})
	if err != nil {
		return CommitObjectParams{}, errs.Wrap(err)
	}

	if len(userData.ETag) > 0 {
		encryptedETag, err := encryption.Encrypt(userData.ETag, encryptionParameters.CipherSuite, &metadataKey, &storj.Nonce{1})
		if err != nil {
			return CommitObjectParams{}, errs.Wrap(err)
		}
		commitObjParams.EncryptedETag = encryptedETag
	}

	if len(userData.Checksum.Value) > 0 {
		encryptedChecksum, err := encryption.Encrypt(userData.Checksum.Value, encryptionParameters.CipherSuite, &metadataKey, &storj.Nonce{2})
		if err != nil {
			return CommitObjectParams{}, errs.Wrap(err)
		}
		commitObjParams.EncryptedChecksum = encryptedChecksum
	}

	commitObjParams.EncryptedMetadataEncryptedKey = encryptedKey
	commitObjParams.EncryptedMetadataNonce = encryptedKeyNonce
	commitObjParams.EncryptedMetadata = streamMetaBytes

	return commitObjParams, nil
}

// ObjectFromRawObjectItem converts RawObjectItem into storj.Object struct.
func (db *DB) ObjectFromRawObjectItem(ctx context.Context, bucket, key string, objectInfo RawObjectItem) (Object, error) {
	if objectInfo.Bucket == "" { // zero objectInfo
		return Object{}, nil
	}

	streamInfo, streamMeta, userData, err := db.typedDecryptStreamInfo(ctx, bucket, paths.NewUnencrypted(key), objectInfo.EncryptedUserData)
	if err != nil {
		return Object{}, err
	}

	object := Object{
		Version:         version(objectInfo.Status, objectInfo.Version),
		StreamVersionID: objectInfo.Version,
		Bucket:          Bucket{Name: bucket},
		Path:            key,
		IsPrefix:        objectInfo.IsPrefix(),
		IsVersioned:     objectInfo.IsVersioned(),
		IsDeleteMarker:  objectInfo.IsDeleteMarker(),
		IsLatest:        false,

		UserData: userData,

		Created:  objectInfo.Created, // TODO: use correct field
		Modified: objectInfo.Created, // TODO: use correct field
		Expires:  objectInfo.Expires, // TODO: use correct field

		LegalHold: objectInfo.LegalHold,
		Retention: objectInfo.Retention,

		Stream: Stream{
			ID: objectInfo.StreamID,

			Size: objectInfo.PlainSize,

			RedundancyScheme:     objectInfo.RedundancyScheme,
			EncryptionParameters: objectInfo.EncryptionParameters,
		},
	}

	if object.Stream.EncryptionParameters.CipherSuite == storj.EncUnspecified {
		object.Stream.EncryptionParameters = storj.EncryptionParameters{
			CipherSuite: storj.CipherSuite(streamMeta.EncryptionType),
			BlockSize:   streamMeta.EncryptionBlockSize,
		}
	}
	if streamMeta.LastSegmentMeta != nil {
		var nonce storj.Nonce
		copy(nonce[:], streamMeta.LastSegmentMeta.KeyNonce)

		object.Stream.LastSegment = LastSegment{
			EncryptedKeyNonce: nonce,
			EncryptedKey:      streamMeta.LastSegmentMeta.EncryptedKey,
		}
	}

	err = updateObjectWithStream(&object, streamInfo, streamMeta)
	if err != nil {
		return Object{}, err
	}

	return object, nil
}

func (db *DB) objectFromRawObjectListItem(bucket string, path storj.Path, listItem RawObjectListItem, stream *pb.StreamInfo, streamMeta pb.StreamMeta, userData ObjectUserData) (Object, error) {
	object := Object{
		Version:        listItem.Version,
		Bucket:         Bucket{Name: bucket},
		Path:           path,
		IsPrefix:       listItem.IsPrefix,
		IsVersioned:    listItem.IsVersioned(),
		IsDeleteMarker: listItem.IsDeleteMarker(),
		IsLatest:       listItem.IsLatest,

		UserData: userData,

		Created:  listItem.CreatedAt, // TODO: use correct field
		Modified: listItem.CreatedAt, // TODO: use correct field
		Expires:  listItem.ExpiresAt,

		Stream: Stream{
			Size: listItem.PlainSize,
		},
	}

	object.Stream.ID = listItem.StreamID

	err := updateObjectWithStream(&object, stream, streamMeta)
	if err != nil {
		return Object{}, err
	}

	return object, nil
}

func updateObjectWithStream(object *Object, stream *pb.StreamInfo, streamMeta pb.StreamMeta) error {
	if stream == nil {
		return nil
	}

	customMeta, err := customMetadataFromStreamInfo(stream)
	if err != nil {
		return err
	}
	object.UserData.Custom = customMeta

	segmentCount := streamMeta.NumberOfSegments

	if object.Stream.Size == 0 {
		object.Stream.Size = ((segmentCount - 1) * stream.SegmentsSize) + stream.LastSegmentSize
	}
	object.Stream.SegmentCount = segmentCount
	object.Stream.FixedSegmentSize = stream.SegmentsSize
	object.Stream.LastSegment.Size = stream.LastSegmentSize

	return nil
}

func customMetadataFromStreamInfo(stream *pb.StreamInfo) (map[string]string, error) {
	if stream == nil {
		return nil, nil
	}

	var serializableMeta pb.SerializableMeta
	if err := pb.Unmarshal(stream.Metadata, &serializableMeta); err != nil {
		return nil, errs.Wrap(err)
	}

	// ensure that the map is not nil
	if serializableMeta.UserDefined == nil {
		serializableMeta.UserDefined = map[string]string{}
	}

	_, found := serializableMeta.UserDefined[contentTypeKey]
	if !found && serializableMeta.ContentType != "" {
		serializableMeta.UserDefined[contentTypeKey] = serializableMeta.ContentType
	}

	return serializableMeta.UserDefined, nil
}

// MutableObject is for creating an object stream.
type MutableObject struct {
	info Object
}

// NewMutableObject returns a new MutableObject with the provided bucket and object key.
func NewMutableObject(bucket, key string) *MutableObject {
	return &MutableObject{
		info: Object{
			Bucket: Bucket{Name: bucket},
			Path:   key,
		},
	}
}

// Info gets the current information about the object.
func (object *MutableObject) Info() Object { return object.info }

// CreateStream creates a new stream for the object.
func (object *MutableObject) CreateStream(ctx context.Context) (_ *MutableStream, err error) {
	defer mon.Task()(&ctx)(&err)
	return &MutableStream{
		info: object.info,
	}, nil
}

// CreateDynamicStream creates a new dynamic stream for the object.
func (object *MutableObject) CreateDynamicStream(ctx context.Context, metadata SerializedUserDataProvider) (_ *MutableStream, err error) {
	defer mon.Task()(&ctx)(&err)
	return &MutableStream{
		info: object.info,

		dynamic:         true,
		dynamicMetadata: metadata,
	}, nil
}

// typedDecryptStreamInfo decrypts stream info.
func (db *DB) typedDecryptStreamInfo(ctx context.Context, bucket string, unencryptedKey paths.Unencrypted, encryptedUserData EncryptedUserData) (_ *pb.StreamInfo, _ pb.StreamMeta, userData ObjectUserData, err error) {
	defer mon.Task()(&ctx)(&err)

	streamMeta := pb.StreamMeta{}
	err = pb.Unmarshal(encryptedUserData.EncryptedMetadata, &streamMeta)
	if err != nil {
		return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	userData.Checksum.Algorithm = encryptedUserData.ChecksumAlgorithm
	userData.Checksum.IsComposite = encryptedUserData.IsChecksumComposite

	if db.encStore.EncryptionBypass {
		userData.ETag = encryptedUserData.EncryptedETag
		userData.Checksum.Value = encryptedUserData.EncryptedChecksum
		return nil, streamMeta, userData, nil
	}

	derivedKey, err := encryption.DeriveContentKey(bucket, unencryptedKey, db.encStore)
	if err != nil {
		return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	cipher := storj.CipherSuite(streamMeta.EncryptionType)
	encryptedKey, keyNonce := getEncryptedKeyAndNonce(encryptedUserData.EncryptedMetadataEncryptedKey, encryptedUserData.EncryptedMetadataNonce, streamMeta.LastSegmentMeta)
	contentKey, err := encryption.DecryptKey(encryptedKey, cipher, derivedKey, keyNonce)
	if err != nil {
		return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	// decrypt metadata with the content encryption key and zero nonce
	streamInfo, err := encryption.Decrypt(streamMeta.EncryptedStreamInfo, cipher, contentKey, &storj.Nonce{})
	if err != nil {
		return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	var stream pb.StreamInfo
	if err := pb.Unmarshal(streamInfo, &stream); err != nil {
		return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
	}

	if len(encryptedUserData.EncryptedETag) > 0 {
		eTag, err := encryption.Decrypt(encryptedUserData.EncryptedETag, cipher, contentKey, &storj.Nonce{1})
		if err != nil {
			return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
		}
		userData.ETag = eTag
	}

	if len(encryptedUserData.EncryptedChecksum) > 0 {
		checksumValue, err := encryption.Decrypt(encryptedUserData.EncryptedChecksum, cipher, contentKey, &storj.Nonce{2})
		if err != nil {
			return nil, pb.StreamMeta{}, ObjectUserData{}, ErrObjectMetadata.Wrap(err)
		}
		userData.Checksum.Value = checksumValue
	}

	return &stream, streamMeta, userData, nil
}

// getEncryptedKeyAndNonce returns key and nonce directly if exists, otherwise try to get them from SegmentMeta.
func getEncryptedKeyAndNonce(metadataKey []byte, metadataNonce storj.Nonce, m *pb.SegmentMeta) (storj.EncryptedPrivateKey, *storj.Nonce) {
	if len(metadataKey) > 0 {
		return storj.EncryptedPrivateKey(metadataKey), &metadataNonce
	}

	if m == nil {
		return nil, nil
	}

	var nonce storj.Nonce
	copy(nonce[:], m.KeyNonce)

	return m.EncryptedKey, &nonce
}

func version(status int32, version []byte) []byte {
	if !isStatusVersioned(pb.Object_Status(status)) {
		return nil
	}
	return version
}

func isStatusVersioned(status pb.Object_Status) bool {
	return status == pb.Object_COMMITTED_VERSIONED || status == pb.Object_DELETE_MARKER_VERSIONED
}

func isStatusCommitted(status pb.Object_Status) bool {
	switch status {
	case pb.Object_COMMITTED_UNVERSIONED,
		pb.Object_COMMITTED_VERSIONED,
		pb.Object_DELETE_MARKER_VERSIONED,
		pb.Object_DELETE_MARKER_UNVERSIONED:
		return true
	default:
		return false
	}
}

func isStatusDeleteMarker(status pb.Object_Status) bool {
	return status == pb.Object_DELETE_MARKER_UNVERSIONED || status == pb.Object_DELETE_MARKER_VERSIONED
}
