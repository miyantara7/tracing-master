package interceptor

import (
	"bytes"
	"io"
	"io/ioutil"
	"net/http"
	"strings"
	"time"

	"google.golang.org/grpc/metadata"

	loggerInterfaces "github.com/miyantara7/logger-master/interfaces"
	loggerLib "github.com/miyantara7/logger-master/lib"
	"github.com/miyantara7/tracing-master/interfaces"
	grpcUtil "github.com/miyantara7/utils-master/grpc"
)

// HttpRequestInterceptor sekarang juga menulis ACCESS log via loggerLib.AccessLogStructured
type HttpRequestInterceptor struct {
	core          http.RoundTripper
	tr            interfaces.Tracing
	logSaveConfig interfaces.DefaultLogSpanSave
}

func NewHttpRequestInterceptor(tr interfaces.Tracing, core http.RoundTripper, logSaveConfig interfaces.DefaultLogSpanSave) HttpRequestInterceptor {
	return HttpRequestInterceptor{core: core, tr: tr, logSaveConfig: logSaveConfig}
}

func (c HttpRequestInterceptor) RoundTrip(r *http.Request) (*http.Response, error) {
	// start timer for latency measurement
	start := time.Now()

	parentCtx := r.Context()

	var trs interfaces.Interaction
	if c.tr != nil {
		headers := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader()
		parent := headers.Get("Traceparent")
		if len(parent) == 0 {
			parentCtx = metadata.NewOutgoingContext(parentCtx, nil)
		}

		if len(parent) != 0 {
			r.Header.Set("Traceparent", parent)
		}

		var operationName = ""
		if len(r.Header.Get("X-Operation-Name")) != 0 {
			operationName = " " + r.Header.Get("X-Operation-Name")
		}

		trs = c.tr.Operation(grpcUtil.NewContextFromRequest(r),
			interfaces.NewInteractionName("HTTP Client "+operationName),
			interfaces.NewInteractionTypeType("http.client"),
			interfaces.NewInteractionKind(interfaces.SpanKindClient),
		)
		if trs != nil {
			trs.SetTagString("http.method", r.Method)
			parentCtx = trs.OutgoingContext()
			newHeaders := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader()
			newParent := newHeaders.Get("Traceparent")
			if len(newParent) != 0 {
				r.Header.Set("Traceparent", newParent)
			}
			defer trs.Finish()
		}
	}

	// Optional: log outgoing request as ACCESS_LOG (before sending) if configured
	if c.logSaveConfig.LogRequest {
		reqForLog := r.WithContext(parentCtx)

		// Build extra metadata for AccessLogStructured
		extra := map[string]any{
			"component": "http-client",
		}

		// call AccessLogStructured (bytes_in/out unknown here -> 0, latency 0)
		loggerLib.AccessLogStructured(reqForLog.Context(), loggerInterfaces.LogLevelInfo,
			0, 0,
			reqForLog.Host, 0,
			reqForLog.Method, "", reqForLog.URL.Path, reqForLog.Proto,
			reqForLog.Referer(), reqForLog.RemoteAddr, 0, reqForLog.UserAgent(),
			extra,
		)
	}

	if c.logSaveConfig.RequestBody {
		if strings.Contains(r.Header.Get("Content-Type"), "application/json") {
			if r.Body != nil && c.tr != nil && trs != nil {
				switch r.Method {
				case http.MethodPost, http.MethodPut, http.MethodPatch:

					maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
					if maxSize == 0 {
						maxSize = 1 << 20
					}
					b, truncated, newBody, err := ReadLimited(r.Body, maxSize)
					if err == nil {
						r.Body = newBody
						traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
						payload := map[string]any{
							"trace_id":  traceID,
							"data":      string(b),
							"truncated": truncated,
						}
						trs.SetLog("Request Data", payload)
					} else {
						r.Body = io.NopCloser(bytes.NewReader(nil))
					}
				}
			}
		}
	}

	newReq := r.WithContext(parentCtx)

	if c.logSaveConfig.RequestHeader {
		if c.tr != nil && trs != nil {
			meta := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(newReq))
			traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
			headerPayload := map[string]any{
				"trace_id":   traceID,
				"headers":    meta.ToJSONString(),
				"header_str": meta.ToJSONString(),
			}
			trs.SetLog("Request Header", headerPayload)
		}
	}

	// before executing request (after creating trs and parentCtx)
	var reqBody any
	var reqHeader any
	var bytesIn int64 = 0
	var bytesOut int64 = 0

	if c.logSaveConfig.RequestBody && r.Body != nil {
		maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
		if maxSize == 0 {
			maxSize = 1 << 20
		}
		b, truncated, newBody, err := ReadLimited(r.Body, maxSize)
		if err == nil {
			r.Body = newBody
			reqBody = map[string]any{"data": string(b), "truncated": truncated}
			bytesIn = int64(len(b))
		} else {
			reqBody = nil
		}
	}

	if c.logSaveConfig.RequestHeader {
		meta := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(r))
		reqHeader = meta.ToJSONString() // if you have ToMap(); else use ToJSONString()
	}

	// perform request
	res, err := c.core.RoundTrip(newReq)
	elapsed := time.Since(start)

	// after response: prepare resp body/header
	var respBody any
	var respHeader any
	if err == nil && res != nil && c.logSaveConfig.ResponseBody && res.Body != nil {
		maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
		if maxSize == 0 {
			maxSize = 1 << 20
		}
		b, truncated, newBody, rerr := ReadLimited(res.Body, maxSize)
		if rerr == nil {
			res.Body = newBody
			respBody = map[string]any{"data": string(b), "truncated": truncated}
			bytesOut = int64(len(b))
		} else {
			respBody = nil
		}
	}
	if res != nil && c.logSaveConfig.ResponseHeader {
		respHeader = res.Header
	}

	// Now emit ServiceToServiceLog once (entity) with both request & response
	traceCtx := parentCtx
	if trs != nil {
		traceCtx = trs.OutgoingContext()
	}
	extra := map[string]any{
		"http.status": func() int {
			if res != nil {
				return res.StatusCode
			}
			return 0
		}(),
		"latency_ms": elapsed.Milliseconds(),
	}
	if reqBody != nil {
		extra["request.body"] = reqBody
	}
	if reqHeader != nil {
		extra["request.header"] = reqHeader
	}
	if respBody != nil {
		extra["response.body"] = respBody
	}
	if respHeader != nil {
		extra["response.header"] = respHeader
	}

	// Ensure log_type at root - ServiceToServiceLog will set it.
	loggerLib.ServiceToServiceLog(traceCtx, r.Host, r.URL.Path, r.Method, reqBody, reqHeader, respBody, respHeader, loggerInterfaces.LogLevelInfo, extra)
	latency := time.Since(start).Milliseconds()

	if err != nil && trs != nil {
		trs.Error(err)
	}

	// --- RESPONSE BODY LOGGING (limited) ---
	if c.logSaveConfig.ResponseBody && res != nil {
		if res.Header != nil && strings.Contains(res.Header.Get("Content-Type"), "application/json") {
			if res.Body != nil && c.tr != nil && trs != nil {
				maxSize := int64(c.logSaveConfig.MaxBodyLogSize)
				if maxSize == 0 {
					maxSize = 1 << 20
				}

				b, truncated, _, err := ReadLimited(res.Body, maxSize)
				if err == nil {
					// restore response body for caller
					res.Body = io.NopCloser(bytes.NewReader(b))
					// build data with trace id
					traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
					payload := map[string]any{
						"trace_id":  traceID,
						"data":      string(b),
						"truncated": truncated,
					}
					trs.SetLog("Response Data", payload)
				} else {
					// if read fails, try to leave original body; but safer to set empty body
					res.Body = io.NopCloser(bytes.NewReader(nil))
				}
			}
		}
	}

	// save response header (with trace id)
	if c.logSaveConfig.ResponseHeader && res != nil && res.Header != nil {
		if c.tr != nil && trs != nil {
			traceID := c.tr.GetFormattedTraceID(trs.OutgoingContext())
			metaResponse := grpcUtil.ExtractIncoming(grpcUtil.NewContextFromRequest(&http.Request{
				Header: res.Header,
			})).ToJSONString()
			trs.SetLog("Response Header", map[string]any{
				"trace_id":   traceID,
				"header_str": metaResponse,
			})
		}
	}

	// add tags
	if c.tr != nil && trs != nil && res != nil {
		if err != nil {
			trs.SetTagInt("http.status_code", http.StatusInternalServerError)
		} else {
			trs.SetTagInt("http.status_code", res.StatusCode)
		}
	}

	// If configured, write ACCESS log via global/package logger helper
	if c.logSaveConfig.EnableAccessLog {
		// Build minimal response for AccessLog (if nil)
		var respForLog *http.Response
		status := http.StatusServiceUnavailable
		if res != nil {
			status = res.StatusCode
			respForLog = &http.Response{
				StatusCode: res.StatusCode,
				Header:     res.Header,
			}
		} else {
			respForLog = &http.Response{
				StatusCode: status,
				Header:     http.Header{},
			}
		}

		// build extra metadata
		extraMeta := map[string]any{
			"component": "http-client",
		}
		// include error message when present
		if err != nil {
			extraMeta["error"] = err.Error()
		}

		// determine bytes_in/out (if not computed earlier)
		if bytesIn == 0 {
			if reqBodyMap, ok := reqBody.(map[string]any); ok {
				if d, ok2 := reqBodyMap["data"].(string); ok2 {
					bytesIn = int64(len(d))
				}
			}
		}
		if bytesOut == 0 {
			if respBodyMap, ok := respBody.(map[string]any); ok {
				if d, ok2 := respBodyMap["data"].(string); ok2 {
					bytesOut = int64(len(d))
				}
			}
		}

		// Use traceCtx (trs.OutgoingContext if available) for trace propagation
		loggerLib.AccessLogStructured(traceCtx, loggerInterfaces.LogLevelInfo,
			bytesIn, bytesOut,
			r.Host, latency,
			r.Method, "", r.URL.Path, r.Proto,
			r.Referer(), r.RemoteAddr, respForLog.StatusCode, r.UserAgent(), extraMeta)
	}

	return res, err
}

// ReadLimited reads up to maxBytes from r and returns bytes and truncated flag.
// It returns the new io.ReadCloser to set back on request/response body.
func ReadLimited(rc io.ReadCloser, maxBytes int64) (data []byte, truncated bool, newBody io.ReadCloser, err error) {
	if rc == nil {
		return nil, false, nil, nil
	}
	limitReader := io.LimitReader(rc, maxBytes+1)
	b, err := ioutil.ReadAll(limitReader)
	_ = rc.Close()
	if err != nil {
		return nil, false, nil, err
	}
	if int64(len(b)) > maxBytes {
		// truncated (we read maxBytes+1, so drop last)
		truncated = true
		b = b[:maxBytes]
	}
	return b, truncated, io.NopCloser(bytes.NewReader(b)), nil
}
