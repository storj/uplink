// Copyright (C) 2022 Storj Labs, Inc.
// See LICENSE for copying information.

package metaclient

import (
	"context"
	"crypto/rand"
	"reflect"

	"github.com/zeebo/errs"

	"storj.io/common/encryption"
	"storj.io/common/paths"
	"storj.io/common/pb"
	"storj.io/common/storj"
)

// ErrUnexpectedChecksumAlgorithm is returned when an object's checksum algorithm does not match what was expected.
var ErrUnexpectedChecksumAlgorithm = errs.Class("unexpected checksum algorithm")

// EncryptedKeyAndNonce holds single segment encrypted key.
type EncryptedKeyAndNonce struct {
	Position          SegmentPosition
	EncryptedKeyNonce storj.Nonce
	EncryptedKey      []byte
}

// CopyObjectOptions options for CopyObject method.
type CopyObjectOptions struct {
	Retention Retention
	LegalHold bool

	// ExpectedChecksumAlgorithm is the checksum algorithm that the source object
	// must have in order for the copy to succeed. It has no effect if unset.
	ExpectedChecksumAlgorithm storj.ObjectChecksumAlgorithm

	IfNoneMatch     []string
	IfMatch         []string
	IfMatchStreamID storj.StreamID
	UserData        func(source *Object) (ObjectUserData, error)
}

// CopyObject atomically copies object to a different bucket or/and key. Source object version can be specified.
func (db *DB) CopyObject(ctx context.Context, sourceBucket, sourceKey string, sourceVersion []byte, targetBucket, targetKey string, opts CopyObjectOptions) (_ *Object, err error) {
	defer mon.Task()(&ctx)(&err)

	err = validateMoveCopyInput(sourceBucket, sourceKey, targetBucket, targetKey)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	if opts.ExpectedChecksumAlgorithm < storj.ObjectChecksumAlgorithmNone || opts.ExpectedChecksumAlgorithm > storj.ObjectChecksumAlgorithmSHA256 {
		return nil, ErrInvalidChecksum.New("invalid expected checksum algorithm")
	}

	sourceEncKey, err := encryption.EncryptPathWithStoreCipher(sourceBucket, paths.NewUnencrypted(sourceKey), db.encStore)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	targetEncKey, err := encryption.EncryptPathWithStoreCipher(targetBucket, paths.NewUnencrypted(targetKey), db.encStore)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	// With UserData, the new metadata includes the sizes of the source's segments, so the source
	// is read first, and the copy is of the version read. If a write replaces the latest version
	// in between, that version is gone, so the latest is read again, a few times.
	const sourceAttempts = 3
	var source Object
	var response BeginCopyObjectResponse
	for attempt := 1; ; attempt++ {
		version := sourceVersion
		if opts.UserData != nil {
			source, err = db.GetObject(ctx, sourceBucket, sourceKey, sourceVersion)
			if err != nil {
				return nil, errs.Wrap(err)
			}
			version = source.StreamVersionID
		}

		response, err = db.metainfo.BeginCopyObject(ctx, BeginCopyObjectParams{
			Bucket:                []byte(sourceBucket),
			EncryptedObjectKey:    []byte(sourceEncKey.Raw()),
			Version:               version,
			NewBucket:             []byte(targetBucket),
			NewEncryptedObjectKey: []byte(targetEncKey.Raw()),
		})
		replaced := opts.UserData != nil && sourceVersion == nil && ErrObjectNotFound.Has(convertErrors(err))
		if !replaced || attempt == sourceAttempts {
			break
		}
	}
	if err != nil {
		return nil, errs.Wrap(err)
	}

	if opts.ExpectedChecksumAlgorithm != storj.ObjectChecksumAlgorithmNone && opts.ExpectedChecksumAlgorithm != response.ChecksumAlgorithm {
		return nil, ErrUnexpectedChecksumAlgorithm.New("expected %d, but source object has %d", opts.ExpectedChecksumAlgorithm, response.ChecksumAlgorithm)
	}

	oldDerivedKey, err := encryption.DeriveContentKey(sourceBucket, paths.NewUnencrypted(sourceKey), db.encStore)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	newDerivedKey, err := encryption.DeriveContentKey(targetBucket, paths.NewUnencrypted(targetKey), db.encStore)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	newKeys, err := db.reencryptKeys(response.SegmentKeys, oldDerivedKey, newDerivedKey)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	params := FinishCopyObjectParams{
		StreamID:              response.StreamID,
		NewBucket:             []byte(targetBucket),
		NewEncryptedObjectKey: []byte(targetEncKey.Raw()),
		NewSegmentKeys:        newKeys,
	}
	if opts.UserData != nil {
		userData, err := opts.UserData(&source)
		if err != nil {
			return nil, errs.Wrap(err)
		}
		if err := userData.Checksum.Validate(); err != nil {
			return nil, ErrInvalidChecksum.Wrap(err)
		}
		params.NewEncryptedUserData, err = db.encryptUserData(targetBucket, targetKey, source, userData)
		if err != nil {
			return nil, errs.Wrap(err)
		}
		params.OverrideMetadata = true
	} else {
		newMetadataEncryptedKey, newMetadataKeyNonce, err := db.reencryptMetadataKey(response.EncryptedMetadataKey, response.EncryptedMetadataKeyNonce, oldDerivedKey, newDerivedKey)
		if err != nil {
			return nil, errs.Wrap(err)
		}
		params.NewEncryptedUserData = EncryptedUserData{
			EncryptedMetadataNonce:        newMetadataKeyNonce,
			EncryptedMetadataEncryptedKey: newMetadataEncryptedKey,
		}
	}
	if !reflect.DeepEqual(opts, (CopyObjectOptions{})) {
		params.Retention = opts.Retention
		params.LegalHold = opts.LegalHold
		params.IfNoneMatch = opts.IfNoneMatch
		params.IfMatch = opts.IfMatch
		params.IfMatchStreamID = opts.IfMatchStreamID
	}
	obj, err := db.metainfo.FinishCopyObject(ctx, params)
	if err != nil {
		return nil, errs.Wrap(err)
	}

	info, err := db.ObjectFromRawObjectItem(ctx, targetBucket, targetKey, obj.Info)
	if err != nil {
		return nil, errs.Wrap(err)
	}
	return &info, nil
}

func (db *DB) reencryptMetadataKey(encryptedMetadataKey []byte, encryptedMetadataKeyNonce storj.Nonce, oldDerivedKey, newDerivedKey *storj.Key) ([]byte, storj.Nonce, error) {
	if len(encryptedMetadataKey) == 0 {
		return nil, storj.Nonce{}, nil
	}

	cipherSuite := db.encryptionParameters.CipherSuite

	// decrypt old metadata key
	metadataContentKey, err := encryption.DecryptKey(encryptedMetadataKey, cipherSuite, oldDerivedKey, &encryptedMetadataKeyNonce)
	if err != nil {
		return nil, storj.Nonce{}, errs.Wrap(err)
	}

	// encrypt metadata content key with new derived key and old nonce
	newMetadataKeyNonce := encryptedMetadataKeyNonce
	newMetadataEncryptedKey, err := encryption.EncryptKey(metadataContentKey, cipherSuite, newDerivedKey, &newMetadataKeyNonce)
	if err != nil {
		return nil, storj.Nonce{}, errs.Wrap(err)
	}

	return newMetadataEncryptedKey, newMetadataKeyNonce, nil
}

func (db *DB) reencryptKeys(keys []EncryptedKeyAndNonce, oldDerivedKey, newDerivedKey *storj.Key) ([]EncryptedKeyAndNonce, error) {
	cipherSuite := db.encryptionParameters.CipherSuite

	newKeys := make([]EncryptedKeyAndNonce, len(keys))
	for i, oldKey := range keys {
		// decrypt old key
		contentKey, err := encryption.DecryptKey(oldKey.EncryptedKey, cipherSuite, oldDerivedKey, &oldKey.EncryptedKeyNonce)
		if err != nil {
			return nil, errs.Wrap(err)
		}

		// create new random nonce and encrypt
		var newEncryptedKeyNonce storj.Nonce
		// generate random nonce for encrypting the content key
		_, err = rand.Read(newEncryptedKeyNonce[:])
		if err != nil {
			return nil, errs.Wrap(err)
		}

		newEncryptedKey, err := encryption.EncryptKey(contentKey, cipherSuite, newDerivedKey, &newEncryptedKeyNonce)
		if err != nil {
			return nil, errs.Wrap(err)
		}

		newKeys[i] = EncryptedKeyAndNonce{
			Position:          oldKey.Position,
			EncryptedKeyNonce: newEncryptedKeyNonce,
			EncryptedKey:      newEncryptedKey,
		}
	}

	return newKeys, nil
}

func convertKeys(input []*pb.EncryptedKeyAndNonce) []EncryptedKeyAndNonce {
	keys := make([]EncryptedKeyAndNonce, len(input))
	for i, key := range input {
		keys[i] = EncryptedKeyAndNonce{
			EncryptedKeyNonce: key.EncryptedKeyNonce,
			EncryptedKey:      key.EncryptedKey,
		}
		if key.Position != nil {
			keys[i].Position = SegmentPosition{
				PartNumber: key.Position.PartNumber,
				Index:      key.Position.Index,
			}
		}
	}

	return keys
}

func validateMoveCopyInput(oldbucket, oldkey, newbucket, newkey string) error {
	switch {
	case oldbucket == "":
		return ErrNoBucket.New("%v", oldbucket)
	case oldkey == "":
		return ErrNoPath.New("%v", oldkey)
	case newbucket == "": // TODO should we make this error different
		return ErrNoBucket.New("%v", newbucket)
	case newkey == "": // TODO should we make this error different
		return ErrNoPath.New("%v", newkey)
	}

	return nil
}
