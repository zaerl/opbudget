package opbudget

import (
	"context"
	"io"
)

// Reader returns an io.Reader that charges every byte read from r to resource
// in the budget carried by ctx, so a counter such as "bytes" is enforced
// without calling Consume by hand.
//
// Each Read asks r for no more than the budget has left, so it never reads
// bytes it cannot pay for. Once the limit is reached, Read returns the
// *LimitError (matching ErrLimitExceeded). If another goroutine spends the
// remainder between the check and the charge, the bytes just read are dropped
// and Read returns that error. When ctx is done, Read returns
// context.Cause(ctx). If ctx carries no budget, r is returned unchanged.
func Reader(ctx context.Context, r io.Reader, resource string) io.Reader {
	b, ok := From(ctx)
	if !ok {
		return r
	}
	return &budgetReader{ctx: ctx, b: b, r: r, resource: resource}
}

type budgetReader struct {
	ctx      context.Context
	b        *Budget
	r        io.Reader
	resource string
}

func (br *budgetReader) Read(p []byte) (int, error) {
	if br.ctx.Err() != nil {
		return 0, context.Cause(br.ctx)
	}
	if len(p) == 0 {
		return br.r.Read(p)
	}
	if left, limited := br.b.Remaining(br.resource); limited && left < int64(len(p)) {
		if left == 0 {
			// Counters only grow, so this charge is rejected and nothing is
			// spent; it builds the *LimitError (or ErrExpired).
			return 0, br.b.Consume(br.resource, int64(len(p)))
		}
		p = p[:left]
	}

	n, err := br.r.Read(p)
	if n > 0 {
		if cerr := br.b.Consume(br.resource, int64(n)); cerr != nil {
			return 0, cerr
		}
	}
	return n, err
}
