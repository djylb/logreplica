package logreplica

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
)

type imageWriter struct {
	w   io.Writer
	h   hash.Hash
	n   uint64
	buf []byte
}

func (s *imageWriter) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		n := min(len(p), snapChunk-len(s.buf))
		s.buf = append(s.buf, p[:n]...)
		s.h.Write(p[:n])
		s.n += uint64(len(p[:n]))
		p = p[n:]
		written += n
		if len(s.buf) == snapChunk {
			if err := s.flush(); err != nil {
				return written, err
			}
		}
	}
	return written, nil
}
func (s *imageWriter) flush() error {
	if len(s.buf) == 0 {
		return nil
	}
	err := writeFrame(s.w, snapData, s.buf)
	s.buf = s.buf[:0]
	return err
}

// imageReader exposes EOF only after a verified trailer. A self-delimiting
// importer calls verify before committing, which also rejects trailing bytes.
type imageReader struct {
	seen          func()
	r             *bufio.Reader
	h             hash.Hash
	buf           []byte
	n             uint64
	pos           Position
	end, verified bool
}

func (x *imageReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(x.buf) == 0 {
		if x.end {
			return 0, io.EOF
		}
		kind, b, err := readFrame(x.r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		x.seen()
		switch kind {
		case snapData:
			x.buf = b
			x.h.Write(b)
			x.n += uint64(len(b))
		case snapEnd:
			var size uint64
			if len(b) < sha256.Size || fields(b[sha256.Size:], &x.pos.LSN, &x.pos.Epoch, &size) != nil || size != x.n || !bytes.Equal(x.h.Sum(nil), b[:sha256.Size]) {
				return 0, ErrMalformed
			}
			x.end = true
		default:
			return 0, ErrMalformed
		}
	}
	n := copy(p, x.buf)
	x.buf = x.buf[n:]
	return n, nil
}
func (x *imageReader) verify(pos Position) error {
	var b [1]byte
	_, err := x.Read(b[:])
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return err
		}
		return ErrMalformed
	}
	if x.pos != pos {
		return ErrMalformed
	}
	x.verified = true
	return nil
}
