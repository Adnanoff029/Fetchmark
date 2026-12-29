package model

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

// SHA256Digest is encoded as hexadecimal in API requests and job snapshots.
type SHA256Digest [sha256.Size]byte

var ErrInvalidSHA256 = errors.New("expected_sha256 must contain exactly 64 hexadecimal characters")

func (d *SHA256Digest) UnmarshalText(text []byte) error {
	if len(text) != hex.EncodedLen(sha256.Size) {
		return ErrInvalidSHA256
	}
	var decoded SHA256Digest
	if _, err := hex.Decode(decoded[:], text); err != nil {
		return ErrInvalidSHA256
	}
	*d = decoded
	return nil
}

func (d SHA256Digest) MarshalText() ([]byte, error) {
	return hex.AppendEncode(nil, d[:]), nil
}
