package interceptor

import (
	"context"
	"fmt"
	"net/http"

	grpcUtil "github.com/miyantara7/utils-master/grpc"

	"github.com/miyantara7/tracing-master/interfaces"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type ClientGrpcInterceptor struct {
	tr   interfaces.Tracing
	save interfaces.DefaultLogSpanSave
}

func NewClientGrpcInterceptor(tr interfaces.Tracing, save interfaces.DefaultLogSpanSave) *ClientGrpcInterceptor {
	return &ClientGrpcInterceptor{tr: tr, save: save}
}

func (c *ClientGrpcInterceptor) Unary() grpc.UnaryClientInterceptor {
	return func(parentCtx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var trs interfaces.Interaction
		if c.tr != nil {
			parent := grpcUtil.ExtractOutgoing(parentCtx).ToHttpHeader().Get("Traceparent")
			if len(parent) == 0 {
				md := metadata.New(map[string]string{"Content-Type": "application/grpc"})
				parentCtx = metadata.NewOutgoingContext(parentCtx, md)
			}

			trs = c.tr.Operation(parentCtx,
				interfaces.NewInteractionName(fmt.Sprintf("GRPC Client %s", method)),
				interfaces.NewInteractionTypeType("grpc.client"),
				interfaces.NewInteractionKind(interfaces.SpanKindClient),
			)
			trs.SetTagString("grpc.method", method)
			parentCtx = trs.OutgoingContext()

			defer trs.Finish()

		}

		if trs != nil && c.save.RequestBody {
			trs.SetLog("Request Data", req)
		}

		if trs != nil && c.save.RequestHeader {
			trs.SetLog("Request Header", grpcUtil.ExtractOutgoing(parentCtx).ToJSONString())
		}

		err := invoker(parentCtx, method, req, reply, cc, opts...)

		if trs != nil && c.save.ResponseBody {
			trs.SetLog("Response Data", reply)
		}

		//if trs != nil && c.save.ResponseHeader {
		//	trs.SetLog("Response Header", grpcUtil.ExtractIncoming(parentCtx).ToHttpHeader())
		//}

		if trs != nil {
			// grpc always set status to 200
			trs.SetTagInt("http.status_code", http.StatusOK)
			trs.SetTagString("http.method", "POST")
		}

		if err != nil && trs != nil {
			trs.Error(err)
		}

		return err
	}
}
