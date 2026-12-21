package http2

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	http "github.com/Mag1cFall/fhttp"
	"github.com/Mag1cFall/fhttp/http2/hpack"
)

// TestTransportCancelAfterHeadersResetsStream 响应头之后正文挂起时取消请求：不调用 Body.Close 也发出 RST_STREAM，之后再 Close 不再发第二个
func TestTransportCancelAfterHeadersResetsStream(t *testing.T) {
	for _, closeBody := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%v", closeBody), func(t *testing.T) {
			ct := newClientTester(t)
			headersSent := make(chan struct{})
			clientDone := make(chan struct{})
			ct.client = func() error {
				defer close(clientDone)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				req, _ := http.NewRequestWithContext(ctx, "GET", "https://dummy.tld/", nil)
				res, err := ct.tr.RoundTrip(req)
				if err != nil {
					return err
				}
				<-headersSent
				cancel()
				if _, err := res.Body.Read(make([]byte, 1)); !errors.Is(err, context.Canceled) {
					return fmt.Errorf("read after cancel: %v", err)
				}
				if closeBody {
					res.Body.Close()
				}
				return nil
			}
			ct.server = func() error {
				ct.greet()
				var stream uint32
				for stream == 0 {
					f, err := ct.readFrame()
					if err != nil {
						return err
					}
					if headers, ok := f.(*HeadersFrame); ok {
						stream = headers.StreamID
					}
				}
				var buf bytes.Buffer
				hpack.NewEncoder(&buf).WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
				if err := ct.fr.WriteHeaders(HeadersFrameParam{StreamID: stream, EndHeaders: true, BlockFragment: buf.Bytes()}); err != nil {
					return err
				}
				close(headersSent)
				<-clientDone
				resets := 0
				for {
					f, err := readFrameTimeout(ct.fr, 500*time.Millisecond)
					if err != nil {
						break
					}
					if reset, ok := f.(*RSTStreamFrame); ok && reset.StreamID == stream && reset.ErrCode == ErrCodeCancel {
						resets++
					}
				}
				if resets != 1 {
					return fmt.Errorf("got %d RST_STREAM(CANCEL) on stream %d, want 1", resets, stream)
				}
				return nil
			}
			ct.run()
		})
	}
}
