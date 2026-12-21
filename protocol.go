package logreplica

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"time"
)

const (
	defaultBudget            = 64 << 20
	defaultWriteTimeout      = 30 * time.Second
	defaultHeartbeat         = 5 * time.Second
	defaultLag               = 30 * time.Second
	defaultSchemaRetry       = 5 * time.Minute
	frameMax                 = 1 << 20
	snapChunk                = 256 << 10
	snapHead            byte = 1
	snapData            byte = 2
	snapEnd             byte = 3
	recordFrame         byte = 4
	heartbeat           byte = 5
	handoverFrame       byte = 6
	abortFrame          byte = 7
	ackFrame            byte = 16
	resultFrame         byte = 17
	abortResultFrame    byte = 18
)

func numbers(b []byte, values ...uint64) []byte {
	for _, v := range values {
		b = binary.AppendUvarint(b, v)
	}
	return b
}
func fields(b []byte, out ...*uint64) error {
	for _, p := range out {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return ErrMalformed
		}
		*p = v
		b = b[n:]
	}
	if len(b) != 0 {
		return ErrMalformed
	}
	return nil
}
func writeFrame(w io.Writer, kind byte, b []byte) error {
	if len(b) >= frameMax {
		return ErrTooLarge
	}
	frame := make([]byte, 0, binary.MaxVarintLen64+1+len(b))
	frame = binary.AppendUvarint(frame, uint64(len(b))+1)
	frame = append(frame, kind)
	frame = append(frame, b...)
	return writeFull(w, frame)
}

func writeFull(w io.Writer, frame []byte) error {
	n, err := w.Write(frame)
	if err == nil && n != len(frame) {
		return io.ErrShortWrite
	}
	return err
}

// frameLength rejects an overflowing prefix at the tenth byte, even when the
// peer keeps the connection open without sending a body.
func frameLength(r *bufio.Reader) (uint64, error) {
	const continuationBit = 0x80
	var prefix [binary.MaxVarintLen64]byte
	for i := range prefix {
		b, err := r.ReadByte()
		if err != nil {
			if i != 0 && errors.Is(err, io.EOF) {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, err
		}
		prefix[i] = b
		if b < continuationBit {
			n, k := binary.Uvarint(prefix[:i+1])
			if k > 0 {
				return n, nil
			}
			break
		}
	}
	return 0, ErrMalformed
}
func readFrame(r *bufio.Reader) (byte, []byte, error) {
	n, err := frameLength(r)
	if err != nil {
		return 0, nil, err
	}
	if n == 0 {
		return 0, nil, ErrMalformed
	}
	if n > frameMax {
		return 0, nil, ErrTooLarge
	}
	b := make([]byte, n)
	_, err = io.ReadFull(r, b)
	if errors.Is(err, io.EOF) {
		return 0, nil, io.ErrUnexpectedEOF
	}
	return b[0], b[1:], err
}

const headerRoom = 64
const room = frameMax - headerRoom

// Check replay eligibility before emitting the first fragment.
func checkRecord[T any](rec Record[T], schema uint64, codec Codec[T], limit int64) error {
	if rec.Schema != schema {
		return ErrSchema
	}
	var total int64
	for _, r := range rec.Rows {
		n := codec.Size(r)
		if n <= 0 {
			return ErrMalformed
		}
		if n > room || int64(n) > limit-total {
			return ErrTooLarge
		}
		total += int64(n)
	}
	return nil
}

// writeRecord groups whole encoded rows after checkRecord succeeds.
func writeRecord[T any](w io.Writer, rec Record[T], codec Codec[T]) error {
	const prefix = binary.MaxVarintLen64
	for rows := rec.Rows; ; {
		count, size := 0, 0
		for _, r := range rows {
			n := codec.Size(r)
			if n <= 0 || n > room {
				return ErrMalformed
			}
			if size+n > room {
				break
			}
			size += n
			count++
		}
		b := numbers(make([]byte, prefix, prefix+size+headerRoom), uint64(recordFrame), rec.LSN, rec.Epoch, rec.Rev, rec.Schema)
		more := count < len(rows)
		if more {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = numbers(b, uint64(count))
		for _, r := range rows[:count] {
			b = codec.Append(b, r)
		}
		// Fill the reserved prefix from the right to avoid copying the rows.
		length := len(b[prefix:])
		if length > frameMax {
			return ErrTooLarge
		}
		start := prefix - varintSize(length)
		binary.PutUvarint(b[start:prefix], uint64(length))
		if err := writeFull(w, b[start:]); err != nil {
			return err
		}
		if !more {
			return nil
		}
		rows = rows[count:]
	}
}
func decodePart[T any](b []byte, schema uint64, codec Codec[T], acc *Record[T], size *int64, limit int64) (bool, error) {
	r := bytes.NewReader(b)
	var v [4]uint64
	for i := range v {
		x, err := binary.ReadUvarint(r)
		if err != nil {
			return false, ErrMalformed
		}
		v[i] = x
	}
	if v[0] == 0 {
		return false, ErrOrder
	}
	if v[3] != schema {
		return false, ErrSchema
	}
	if acc.LSN != 0 && (v[0] != acc.LSN || v[1] != acc.Epoch || v[2] != acc.Rev) {
		return false, ErrMalformed
	}
	acc.LSN, acc.Epoch, acc.Rev, acc.Schema = v[0], v[1], v[2], schema
	more, err := r.ReadByte()
	if err != nil || more > 1 {
		return false, ErrMalformed
	}
	n, err := binary.ReadUvarint(r)
	if err != nil || n > uint64(max(0, r.Len())) || more == 1 && n == 0 {
		return false, ErrMalformed
	}
	if int64(r.Len()) > limit-*size {
		return false, ErrTooLarge
	}
	*size += int64(r.Len())
	for range n {
		before := r.Len()
		row, err := codec.Read(r)
		if err != nil {
			return false, err
		}
		if before == r.Len() {
			return false, ErrMalformed
		}
		acc.Rows = append(acc.Rows, row)
	}
	if r.Len() != 0 {
		return false, ErrMalformed
	}
	return more == 1, nil
}

// Token identifies one handover attempt. Both peers treat it as opaque.
type Token [16]byte

// Handover requests promotion at the exact durable LSN.
type Handover struct {
	// LSN is the barrier: the follower promotes only when its durable
	// position equals it.
	LSN uint64
	// Epoch is the intended promotion epoch passed to Promote.
	Epoch uint64
	// Timeout bounds Promote on the follower. It is sent in whole
	// milliseconds and must be at least one millisecond.
	Timeout time.Duration
	Token   Token
}

// Append appends the encoded handover body for a protocol peer.
func (h Handover) Append(b []byte) []byte {
	return append(numbers(b, h.LSN, h.Epoch, uint64(max(0, h.Timeout.Milliseconds()))), h.Token[:]...)
}

// ParseHandover decodes one complete handover body.
func ParseHandover(b []byte) (Handover, error) {
	var h Handover
	var ms uint64
	if len(b) < len(h.Token) {
		return h, ErrMalformed
	}
	i := len(b) - len(h.Token)
	if err := fields(b[:i], &h.LSN, &h.Epoch, &ms); err != nil || ms == 0 || ms > uint64(math.MaxInt64/time.Millisecond) {
		return h, ErrMalformed
	}
	h.Timeout = time.Duration(ms) * time.Millisecond
	copy(h.Token[:], b[i:])
	return h, nil
}

// Outcome is the fixed protocol result of a handover or abort.
type Outcome uint32

// Handover outcomes. The numeric values are part of the protocol.
const (
	OutcomeCommitted Outcome = 0 // promoted; Result.NewEpoch is the new epoch
	OutcomeRejected  Outcome = 1 // token reused, or the follower does not promote
	OutcomeBehind    Outcome = 2 // the follower's position differs from the barrier
	OutcomeFailed    Outcome = 3 // Promote failed or returned epoch zero
	OutcomeCancelled Outcome = 4 // the attempt was voided by AbortHandover
)

// Errors reported by Outcome.Err.
var (
	ErrRejected  = errors.New("logreplica: handover rejected")
	ErrBehind    = errors.New("logreplica: follower not at the handover LSN")
	ErrFailed    = errors.New("logreplica: promotion failed")
	ErrCancelled = errors.New("logreplica: handover cancelled")
)

// Err returns nil for OutcomeCommitted and the matching sentinel otherwise.
func (o Outcome) Err() error {
	switch o {
	case OutcomeCommitted:
		return nil
	case OutcomeRejected:
		return ErrRejected
	case OutcomeBehind:
		return ErrBehind
	case OutcomeFailed:
		return ErrFailed
	case OutcomeCancelled:
		return ErrCancelled
	default:
		return ErrMalformed
	}
}

// Result is the follower's answer to a handover or abort.
type Result struct {
	Token    Token
	Outcome  Outcome
	NewEpoch uint64 // nonzero exactly when Outcome is OutcomeCommitted
}

// Append appends the encoded result body for a protocol peer.
func (r Result) Append(b []byte) []byte {
	return numbers(append(b, r.Token[:]...), uint64(r.Outcome), r.NewEpoch)
}

// ParseResult decodes one complete result body. Unknown outcomes and a
// committed result without an epoch are malformed.
func ParseResult(b []byte) (Result, error) {
	var r Result
	var code uint64
	if len(b) < len(r.Token) {
		return r, ErrMalformed
	}
	copy(r.Token[:], b[:len(r.Token)])
	if err := fields(b[len(r.Token):], &code, &r.NewEpoch); err != nil || code > uint64(OutcomeCancelled) {
		return r, ErrMalformed
	}
	r.Outcome = Outcome(code)
	if (r.Outcome == OutcomeCommitted) != (r.NewEpoch != 0) {
		return r, ErrMalformed
	}
	return r, nil
}

// bufferedFrame keeps batching from waiting on a partial frame or delaying
// the ACK for a transaction already received in full.
func bufferedFrame(r *bufio.Reader) bool {
	b, _ := r.Peek(r.Buffered())
	n, k := binary.Uvarint(b)
	return k > 0 && n <= uint64(len(b[k:]))
}

// BytesCodec encodes arbitrary bytes as a length followed by the payload.
type BytesCodec struct{}

// Size returns the length of the prefix and payload.
func (BytesCodec) Size(row []byte) int {
	return varintSize(len(row)) + len(row)
}

func varintSize(n int) int {
	const varintBits = 7
	return max(1, (bits.Len(uint(n))+varintBits-1)/varintBits)
}

// Append appends one length-prefixed row.
func (BytesCodec) Append(dst, row []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(row))), row...)
}

// Read consumes a single length-prefixed row.
func (BytesCodec) Read(r *bytes.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil || n > uint64(max(0, r.Len())) {
		return nil, ErrMalformed
	}
	row := make([]byte, n)
	_, err = io.ReadFull(r, row)
	return row, err
}
