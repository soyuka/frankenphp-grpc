package grpc

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"

	"github.com/caddyserver/caddy/v2"
	"github.com/caddyserver/caddy/v2/caddyconfig/caddyfile"
	"github.com/caddyserver/caddy/v2/caddyconfig/httpcaddyfile"
	"github.com/caddyserver/caddy/v2/modules/caddyhttp"
	"github.com/dunglas/frankenphp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func init() {
	caddy.RegisterModule(Handler{})
	httpcaddyfile.RegisterHandlerDirective("grpc", parseHandlerDirective)
}

// Handler is an HTTP handler that translates gRPC-Web requests to gRPC.
type Handler struct {
	MinThreads int    `json:"min_threads,omitempty"`
	Worker     string `json:"worker,omitempty"`

	logger *zap.Logger
	srv    *grpc.Server
}

// CaddyModule returns the Caddy module information.
func (Handler) CaddyModule() caddy.ModuleInfo {
	return caddy.ModuleInfo{
		ID:  "http.handlers.grpc",
		New: func() caddy.Module { return new(Handler) },
	}
}

func (h *Handler) Provision(ctx caddy.Context) error {
	h.logger = ctx.Logger()

	if h.MinThreads <= 0 {
		h.MinThreads = runtime.NumCPU()
	}

	if h.Worker == "" {
		h.Worker = "grpc-worker.php"
	}

	w.minThread = h.MinThreads
	w.filename = h.Worker

	frankenphp.RegisterExternalWorker(w)

	if grpcServerFactory == nil {
		return fmt.Errorf("no gRPC server factory registered")
	}
	h.srv = grpcServerFactory()

	return nil
}

func (h *Handler) UnmarshalCaddyfile(d *caddyfile.Dispenser) error {
	for d.Next() {
		for d.NextBlock(0) {
			switch d.Val() {
			case "worker":
				if !d.NextArg() {
					return d.ArgErr()
				}

				h.Worker = d.Val()
			case "min_threads":
				if !d.NextArg() {
					return d.ArgErr()
				}

				t, err := strconv.Atoi(d.Val())
				if err != nil {
					return nil
				}
				h.MinThreads = t
			default:
				return fmt.Errorf(`unrecognized subdirective "%s"`, d.Val())
			}
		}
	}

	return nil
}

func (h Handler) ServeHTTP(w http.ResponseWriter, r *http.Request, next caddyhttp.Handler) error {
	contentType := r.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "application/grpc-web") {
		return next.ServeHTTP(w, r)
	}

	h.logger.Debug("handling gRPC-Web request",
		zap.String("uri", r.RequestURI),
		zap.String("content-type", contentType),
	)

	grpcRequest, err := h.newGrpcRequest(r)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to transform grpc-web request: %v", err), http.StatusBadRequest)
		return nil
	}

	wrappedWriter := &grpcWebResponseWriter{
		w:       w,
		body:    &bytes.Buffer{},
		headers: make(http.Header),
	}

	h.srv.ServeHTTP(wrappedWriter, grpcRequest)

	h.logger.Debug("gRPC server finished handling request",
		zap.Int("status_code", wrappedWriter.statusCode),
		zap.Any("headers", wrappedWriter.headers),
		zap.Int("body_size", wrappedWriter.body.Len()),
	)

	grpcHeaders := wrappedWriter.headers
	finalHeaders := w.Header()
	finalHeaders.Set("Content-Type", contentType)

	for key, values := range grpcHeaders {
		lowerKey := strings.ToLower(key)
		if !strings.HasPrefix(lowerKey, "grpc-") && lowerKey != "trailer" && lowerKey != "content-type" {
			finalHeaders[key] = values
		}
	}

	dataFramesBuffer := &bytes.Buffer{}
	// if err := h.transformGrpcToGrpcWebBody(dataFramesBuffer, wrappedWriter.body); err != nil {
	// 	h.logger.Error("failed to transform gRPC response body", zap.Error(err))
	// 	return nil
	// }

	statusCode := wrappedWriter.statusCode
	if statusCode == 0 {
		statusCode = http.StatusOK
	}

	// TODO: transform grpc response to correct web body

	w.WriteHeader(statusCode)
	w.Write(finalBody.Bytes())

	return nil
}

// newGrpcRequest reads a gRPC-Web request, decodes its framing, and constructs a new
// http.Request containing a native gRPC request body.
func (h Handler) newGrpcRequest(r *http.Request) (*http.Request, error) {
	var bodyReader io.Reader = r.Body

	if strings.HasSuffix(r.Header.Get("Content-Type"), "-text") {
		h.logger.Debug("decoding base64 grpc-web-text request body")
		bodyReader = base64.NewDecoder(base64.StdEncoding, bodyReader)
	}

	requestBody, err := io.ReadAll(bodyReader)
	if err != nil {
		return nil, fmt.Errorf("reading request body: %w", err)
	}
	r.Body.Close()

	nativeBody := &bytes.Buffer{}
	frameReader := bytes.NewReader(requestBody)

	for {
		header := make([]byte, 5)
		if _, err := io.ReadFull(frameReader, header); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("reading frame header: %w", err)
		}

		length := binary.BigEndian.Uint32(header[1:])
		if length == 0 {
			continue
		}

		if header[0] == 0x00 {
			nativeHeader := make([]byte, 5)
			nativeHeader[0] = 0 // No compression
			binary.BigEndian.PutUint32(nativeHeader[1:], length)
			nativeBody.Write(nativeHeader)

			if _, err := io.CopyN(nativeBody, frameReader, int64(length)); err != nil {
				return nil, fmt.Errorf("reading frame data: %w", err)
			}
		}
	}

	grpcRequest := r.Clone(r.Context())
	grpcRequest.Body = io.NopCloser(nativeBody)
	grpcRequest.ContentLength = int64(nativeBody.Len())
	grpcRequest.Header.Set("Content-Type", "application/grpc")

	return grpcRequest, nil
}

// transformGrpcToGrpcWebBody reads a native gRPC response body, strips its framing,
// and writes it back out with gRPC-Web framing.
// func (h Handler) transformGrpcToGrpcWebBody(w io.Writer, grpcBody io.Reader) error {
// 	for {
// 		grpcHeader := make([]byte, 5)
// 		if _, err := io.ReadFull(grpcBody, grpcHeader); err != nil {
// 			if err == io.EOF {
// 				return nil
// 			}
// 			return fmt.Errorf("reading grpc response header: %w", err)
// 		}
//
// 		length := binary.BigEndian.Uint32(grpcHeader[1:])
// 		if length == 0 {
// 			continue
// 		}
//
// 		webHeader := make([]byte, 5)
// 		webHeader[0] = 0x00 // Data frame
// 		binary.BigEndian.PutUint32(webHeader[1:], length)
// 		if _, err := w.Write(webHeader); err != nil {
// 			return fmt.Errorf("writing grpc-web header: %w", err)
// 		}
//
// 		if _, err := io.CopyN(w, grpcBody, int64(length)); err != nil {
// 			return fmt.Errorf("writing grpc-web payload: %w", err)
// 		}
// 	}
// }

type grpcWebResponseWriter struct {
	w          http.ResponseWriter
	body       *bytes.Buffer
	headers    http.Header
	statusCode int
}

func (w *grpcWebResponseWriter) Header() http.Header {
	return w.headers
}

func (w *grpcWebResponseWriter) Write(b []byte) (int, error) {
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	return w.body.Write(b)
}

func (w *grpcWebResponseWriter) WriteHeader(statusCode int) {
	w.statusCode = statusCode
}

func (w *grpcWebResponseWriter) Flush() {
	if flusher, ok := w.w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func parseHandlerDirective(h httpcaddyfile.Helper) (caddyhttp.MiddlewareHandler, error) {
	handler := &Handler{}
	if err := handler.UnmarshalCaddyfile(h.Dispenser); err != nil {
		return nil, err
	}
	return handler, nil
}

// Interface guards
var (
	_ caddy.Module                = (*Handler)(nil)
	_ caddy.Provisioner           = (*Handler)(nil)
	_ caddyfile.Unmarshaler       = (*Handler)(nil)
	_ caddyhttp.MiddlewareHandler = (*Handler)(nil)
	_ http.Flusher                = (*grpcWebResponseWriter)(nil)
)


