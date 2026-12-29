package download

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func verifySHA256(ctx context.Context, file *os.File, size int64, expected *model.SHA256Digest) error {
	if expected == nil {
		return nil
	}

	hash := sha256.New()
	reader := checksumReader{ctx: ctx, Reader: io.NewSectionReader(file, 0, size)}
	n, err := io.CopyBuffer(hash, reader, make([]byte, copyBufferSize))
	if err != nil {
		if ctx.Err() != nil && !errors.Is(context.Cause(ctx), ErrPauseRequested) {
			return interrupted(ctx, "verify SHA-256", err)
		}
		return failure(KindFilesystem, "read partial for SHA-256", err)
	}
	if n != size {
		return failure(KindFilesystem, "read partial for SHA-256", io.ErrUnexpectedEOF)
	}

	var actual model.SHA256Digest
	hash.Sum(actual[:0])
	if actual != *expected {
		return failure(KindProtocol, "verify SHA-256", ErrChecksumMismatch)
	}
	return nil
}

type checksumReader struct {
	ctx context.Context
	io.Reader
}

func (r checksumReader) Read(p []byte) (int, error) {
	// A pause that arrives after the transfer finished can still complete.
	if err := r.ctx.Err(); err != nil && !errors.Is(context.Cause(r.ctx), ErrPauseRequested) {
		return 0, err
	}
	return r.Reader.Read(p)
}
