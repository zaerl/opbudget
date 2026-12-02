package opbudget

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReaderWithoutBudgetIsUnchanged(t *testing.T) {
	r := strings.NewReader("data")
	if got := Reader(context.Background(), r, "bytes"); got != io.Reader(r) {
		t.Fatal("Reader wrapped r although ctx carries no budget")
	}
}

func TestReaderCountsUnlimited(t *testing.T) {
	b := New()
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	data, err := io.ReadAll(Reader(ctx, strings.NewReader(strings.Repeat("x", 100)), "bytes"))
	if err != nil || len(data) != 100 {
		t.Fatalf("ReadAll = %d bytes, %v; want 100, nil", len(data), err)
	}
	if got := b.Used("bytes"); got != 100 {
		t.Fatalf("Used = %d, want 100", got)
	}
}

func TestReaderStopsAtLimit(t *testing.T) {
	b := New(WithLimit("bytes", 10))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	data, err := io.ReadAll(Reader(ctx, strings.NewReader(strings.Repeat("x", 25)), "bytes"))
	if !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if len(data) != 10 || b.Used("bytes") != 10 {
		t.Fatalf("read %d bytes, used %d; want 10 and 10", len(data), b.Used("bytes"))
	}
}

func TestReaderShrinksReadToRemaining(t *testing.T) {
	parent := New(WithLimit("bytes", 5))
	child := parent.Child() // the limit comes from the parent
	ctx, cancel := child.Context(context.Background())
	defer cancel()

	r := Reader(ctx, strings.NewReader("0123456789"), "bytes")
	buf := make([]byte, 8)
	n, err := r.Read(buf)
	if n != 5 || err != nil || string(buf[:n]) != "01234" {
		t.Fatalf("Read = %d, %v (%q); want 5, nil, \"01234\"", n, err, buf[:n])
	}
	if n, err := r.Read(buf); n != 0 || !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Read at limit = %d, %v; want 0, ErrLimitExceeded", n, err)
	}
	if got := parent.Used("bytes"); got != 5 {
		t.Fatalf("parent Used = %d, want 5", got)
	}
}

func TestReaderStopsWhenContextDone(t *testing.T) {
	b := New()
	ctx, cancel := b.Context(context.Background())
	r := Reader(ctx, strings.NewReader("data"), "bytes")
	cancel()

	if _, err := r.Read(make([]byte, 4)); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got := b.Used("bytes"); got != 0 {
		t.Fatalf("Used = %d after a cancelled read, want 0", got)
	}
}
