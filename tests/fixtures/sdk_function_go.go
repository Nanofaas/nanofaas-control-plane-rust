package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/miciav/nanofaas/function-sdk-go/nanofaas"
)

func main() {
	lifetime, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	runtime := nanofaas.NewRuntime()
	runtime.Register("probe", func(ctx context.Context, request nanofaas.InvocationRequest) (any, error) {
		if path := os.Getenv("SDK_PROBE_HANDLER_STARTS"); path != "" {
			starts, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
			if err != nil {
				return nil, err
			}
			_, err = starts.WriteString("+")
			closeErr := starts.Close()
			if err != nil {
				return nil, err
			}
			if closeErr != nil {
				return nil, closeErr
			}
		}
		input, ok := request.Input.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected a JSON object")
		}
		status, ok := input["status"].(float64)
		if !ok {
			return nil, fmt.Errorf("expected a numeric HTTP status")
		}
		execution, _ := nanofaas.ExecutionIDFromContext(ctx)
		trace, _ := nanofaas.TraceIDFromContext(ctx)
		return nanofaas.HandlerResponse{
			Output: map[string]any{
				"input": request.Input, "executionId": execution, "traceId": trace,
				"metadata": request.Metadata, "headers": request.Headers,
			},
			StatusCode: int(status),
			Headers:    map[string]string{"ETag": "SDK-Unchanged"},
		}, nil
	})
	if err := runtime.Start(lifetime); err != nil {
		panic(err)
	}
}
