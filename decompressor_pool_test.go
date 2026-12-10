package http

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/klauspost/compress/zstd"
	brrr "github.com/molecule-man/go-brrr"
)

type streamOnlyReader struct{ r io.Reader }

func (s streamOnlyReader) Read(p []byte) (int, error) { return s.r.Read(p) }
func (s streamOnlyReader) Close() error               { return nil }

func brBody(t testing.TB, s string) []byte {
	t.Helper()
	out, err := brrr.Compress([]byte(s), 4)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func zstdBody(t testing.TB, s string) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	return enc.EncodeAll([]byte(s), nil)
}

func zstdStreamBody(t testing.TB, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := enc.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readBrBody(t *testing.T, encoded []byte) string {
	t.Helper()
	br := &brReader{body: streamOnlyReader{bytes.NewReader(encoded)}}
	got, err := io.ReadAll(br)
	if err != nil {
		t.Fatalf("ReadAll = %v", err)
	}
	if err := br.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	return string(got)
}

func readZstdBody(t *testing.T, encoded []byte) string {
	t.Helper()
	zs := &zstdReader{body: streamOnlyReader{bytes.NewReader(encoded)}}
	got, err := io.ReadAll(zs)
	if err != nil {
		t.Fatalf("ReadAll = %v", err)
	}
	if err := zs.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	return string(got)
}

func TestBrReaderPoolReuse(t *testing.T) {
	bodies := []string{
		"first body",
		strings.Repeat("second body, long enough to span the brotli window ", 2000),
		"",
		"third body",
	}
	for _, want := range bodies {
		if got := readBrBody(t, brBody(t, want)); got != want {
			t.Fatalf("decompressed %d bytes, want %d bytes", len(got), len(want))
		}
	}
}

func TestBrReaderEmptyBodyAndReadAfterEOF(t *testing.T) {
	br := &brReader{body: streamOnlyReader{strings.NewReader("")}}
	var buf [1]byte
	if n, err := br.Read(buf[:]); n != 0 || err != io.EOF {
		t.Fatalf("empty Read = %v, %v; want 0, io.EOF", n, err)
	}
	if br.zr != nil {
		t.Fatal("reader retained after empty EOF; expected recycle")
	}
	if n, err := br.Read(buf[:]); n != 0 || err != io.EOF {
		t.Fatalf("second empty Read = %v, %v; want 0, io.EOF", n, err)
	}
	if err := br.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if n, err := br.Read(buf[:]); n != 0 || err != errReadOnClosedResBody {
		t.Fatalf("Read after Close = %v, %v; want 0, %v", n, err, errReadOnClosedResBody)
	}
}

func TestBrReaderAbandonedNotPooled(t *testing.T) {
	const first = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	br := &brReader{body: streamOnlyReader{bytes.NewReader(brBody(t, first))}}
	var buf [4]byte
	if _, err := br.Read(buf[:]); err != nil {
		t.Fatalf("Read = %v", err)
	}
	if err := br.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if br.zr == nil {
		t.Fatal("mid-stream brotli reader was released; it must not be recycled")
	}
	const second = "a completely different body"
	if got := readBrBody(t, brBody(t, second)); got != second {
		t.Fatalf("after abandoned body, got %q, want %q", got, second)
	}
}

func TestBrReaderTruncatedNotRecycled(t *testing.T) {
	encoded := brBody(t, strings.Repeat("payload ", 200))
	truncated := encoded[:len(encoded)/2]
	br := &brReader{body: streamOnlyReader{bytes.NewReader(truncated)}}
	if _, err := io.ReadAll(br); err == nil {
		t.Fatal("ReadAll of truncated brotli body succeeded")
	}
	if br.zr == nil {
		t.Fatal("reader of truncated brotli body was recycled")
	}
}

func TestBrReaderConcurrentCloseDoesNotRecycle(t *testing.T) {
	encoded := brBody(t, strings.Repeat("hello world 0123456789 ", 500))
	body := &blockingBody{
		Reader:  io.MultiReader(bytes.NewReader(encoded[:min(16, len(encoded)/2)]), neverEnding('x')),
		release: make(chan struct{}),
	}
	br := &brReader{body: body}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var buf [512]byte
		for {
			if _, err := br.Read(buf[:]); err != nil {
				return
			}
		}
	}()
	close(body.release)
	if err := br.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	body.stop()
	<-done
}

func TestBrReaderPoolConcurrent(t *testing.T) {
	const goroutines = 8
	const perGoroutine = 25
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				want := fmt.Sprintf("goroutine %d body %d ", g, i) +
					strings.Repeat(fmt.Sprintf("%d", g), 100*(i+1))
				if got := readBrBody(t, brBody(t, want)); got != want {
					t.Errorf("goroutine %d body %d: mismatch", g, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestZstdReaderPoolReuse(t *testing.T) {
	bodies := []string{
		"first body",
		strings.Repeat("second body, long enough to span the zstd window ", 2000),
		"",
		"third body",
	}
	for _, want := range bodies {
		if got := readZstdBody(t, zstdStreamBody(t, want)); got != want {
			t.Fatalf("decompressed %d bytes, want %d bytes", len(got), len(want))
		}
	}
}

func TestZstdReaderEmptyBodyAndReadAfterEOF(t *testing.T) {
	zs := &zstdReader{body: streamOnlyReader{strings.NewReader("")}}
	var buf [1]byte
	if n, err := zs.Read(buf[:]); n != 0 || err != io.EOF {
		t.Fatalf("empty Read = %v, %v; want 0, io.EOF", n, err)
	}
	if zs.zr != nil {
		t.Fatal("zstd reader retained after EOF; expected recycle")
	}
	if n, err := zs.Read(buf[:]); n != 0 || err != io.EOF {
		t.Fatalf("second empty Read = %v, %v; want 0, io.EOF", n, err)
	}
	if err := zs.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if n, err := zs.Read(buf[:]); n != 0 || err != errReadOnClosedResBody {
		t.Fatalf("Read after Close = %v, %v; want 0, %v", n, err, errReadOnClosedResBody)
	}
}

func TestZstdReaderAbandonedNotPooled(t *testing.T) {
	const first = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	zs := &zstdReader{body: streamOnlyReader{bytes.NewReader(zstdStreamBody(t, first))}}
	var buf [4]byte
	if _, err := zs.Read(buf[:]); err != nil {
		t.Fatalf("Read = %v", err)
	}
	if err := zs.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	if zs.zr == nil {
		t.Fatal("mid-stream zstd reader was released; it must not be recycled")
	}
	const second = "a completely different body"
	if got := readZstdBody(t, zstdStreamBody(t, second)); got != second {
		t.Fatalf("after abandoned body, got %q, want %q", got, second)
	}
}

func TestZstdReaderTruncatedNotRecycled(t *testing.T) {
	encoded := zstdStreamBody(t, strings.Repeat("payload ", 200))
	truncated := encoded[:len(encoded)/2]
	zs := &zstdReader{body: streamOnlyReader{bytes.NewReader(truncated)}}
	if _, err := io.ReadAll(zs); err == nil {
		t.Fatal("ReadAll of truncated zstd body succeeded")
	}
	if zs.zr == nil {
		t.Fatal("reader of truncated zstd body was recycled")
	}
}

func TestZstdReaderConcurrentCloseDoesNotRecycle(t *testing.T) {
	encoded := zstdStreamBody(t, strings.Repeat("hello world 0123456789 ", 500))
	body := &blockingBody{
		Reader:  io.MultiReader(bytes.NewReader(encoded[:min(16, len(encoded)/2)]), neverEnding('x')),
		release: make(chan struct{}),
	}
	zs := &zstdReader{body: body}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var buf [512]byte
		for {
			if _, err := zs.Read(buf[:]); err != nil {
				return
			}
		}
	}()
	close(body.release)
	if err := zs.Close(); err != nil {
		t.Fatalf("Close = %v", err)
	}
	body.stop()
	<-done
}

func TestZstdReaderMultistream(t *testing.T) {
	var encoded []byte
	encoded = append(encoded, zstdStreamBody(t, "first stream ")...)
	encoded = append(encoded, zstdStreamBody(t, "second stream ")...)
	encoded = append(encoded, zstdStreamBody(t, "third stream")...)
	const want = "first stream second stream third stream"
	for i := 0; i < 3; i++ {
		if got := readZstdBody(t, encoded); got != want {
			t.Fatalf("pass %d: got %q, want %q", i, got, want)
		}
	}
}

func TestZstdReaderPoolConcurrent(t *testing.T) {
	const goroutines = 8
	const perGoroutine = 25
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				want := fmt.Sprintf("goroutine %d body %d ", g, i) +
					strings.Repeat(fmt.Sprintf("%d", g), 100*(i+1))
				if got := readZstdBody(t, zstdStreamBody(t, want)); got != want {
					t.Errorf("goroutine %d body %d: mismatch", g, i)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkBrReader(b *testing.B) {
	encoded := brBody(b, strings.Repeat("hello world, this is a response body. ", 500))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		br := &brReader{body: streamOnlyReader{bytes.NewReader(encoded)}}
		if _, err := io.Copy(io.Discard, br); err != nil {
			b.Fatal(err)
		}
		if err := br.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZstdReader(b *testing.B) {
	encoded := zstdBody(b, strings.Repeat("hello world, this is a response body. ", 500))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		zs := &zstdReader{body: streamOnlyReader{bytes.NewReader(encoded)}}
		if _, err := io.Copy(io.Discard, zs); err != nil {
			b.Fatal(err)
		}
		if err := zs.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkZstdStreamReader150KB(b *testing.B) {
	encoded := zstdStreamBody(b, strings.Repeat(`[[[[[[[null,"chunk text payload with unicode 中文"]]]]]]`, 2500))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		zs := &zstdReader{body: streamOnlyReader{bytes.NewReader(encoded)}}
		if _, err := io.Copy(io.Discard, zs); err != nil {
			b.Fatal(err)
		}
		if err := zs.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
