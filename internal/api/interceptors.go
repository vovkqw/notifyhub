package api

import (
	"context"
	"crypto/subtle"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	notifyv1 "github.com/vovkqw/notifyhub/gen/notify/v1"
	"github.com/vovkqw/notifyhub/internal/observability"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	apiKeyMetadataKey       = "x-api-key"
	requestIDMetadataKey    = "x-request-id"
	idempotencyMetadataKey  = "idempotency-key"
	healthMethodPrefix      = "/grpc.health.v1.Health/"
	reflectionV1Prefix      = "/grpc.reflection.v1.ServerReflection/"
	reflectionV1AlphaPrefix = "/grpc.reflection.v1alpha.ServerReflection/"
)

type requestIDContextKey struct{}

func requestIDFromContext(ctx context.Context) string {
	requestID, _ := ctx.Value(requestIDContextKey{}).(string)
	return requestID
}

func incomingMetadataValue(ctx context.Context, key string) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	values := md.Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

// recoveryInterceptor перехватывает паники из нижележащих интерсепторов и
// обработчиков, логирует их без содержимого запроса и возвращает Internal.
func recoveryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "grpc panic recovered",
					slog.String("grpc.method", info.FullMethod),
					slog.String("request_id", requestIDFromContext(ctx)),
					slog.String("panic_type", fmt.Sprintf("%T", recovered)),
				)
				resp = nil
				err = statusError(codes.Internal, reasonInternal)
			}
		}()
		return handler(ctx, req)
	}
}

// requestIDInterceptor прокидывает x-request-id из входящих метаданных,
// генерируя UUID при его отсутствии, и возвращает его в заголовках ответа.
func requestIDInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		requestID := incomingMetadataValue(ctx, requestIDMetadataKey)
		if requestID == "" {
			requestID = uuid.NewString()
		}
		ctx = context.WithValue(ctx, requestIDContextKey{}, requestID)
		_ = grpc.SetHeader(ctx, metadata.Pairs(requestIDMetadataKey, requestID))
		return handler(ctx, req)
	}
}

// metricsUnaryInterceptor - самый внешний интерсептор: фиксирует полный метод,
// итоговый код и длительность, включая ошибки auth, idempotency и validation.
// В метки попадают только метод и код, без идентификаторов и payload.
func metricsUnaryInterceptor(metrics *observability.Metrics) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		started := time.Now()
		resp, err := handler(ctx, req)
		metrics.ObserveGRPC(info.FullMethod, status.Code(err).String(), time.Since(started))
		return resp, err
	}
}

// loggingInterceptor логирует метаданные запроса после завершения обработчика.
// Тела запросов, email и входящие метаданные в лог не попадают.
func loggingInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		started := time.Now()
		resp, err := handler(ctx, req)
		logger.InfoContext(ctx, "grpc request",
			slog.String("grpc.method", info.FullMethod),
			slog.Int64("duration_ms", time.Since(started).Milliseconds()),
			slog.String("code", status.Code(err).String()),
			slog.String("request_id", requestIDFromContext(ctx)),
		)
		return resp, err
	}
}

// authInterceptor требует x-api-key для всех методов, кроме health и
// reflection: они должны оставаться доступными без учётных данных.
func authInterceptor(apiKey string) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if isPublicMethod(info.FullMethod) {
			return handler(ctx, req)
		}

		got := incomingMetadataValue(ctx, apiKeyMetadataKey)
		if got == "" || apiKey == "" ||
			subtle.ConstantTimeCompare([]byte(got), []byte(apiKey)) != 1 {
			return nil, statusError(codes.Unauthenticated, reasonUnauthenticated)
		}
		return handler(ctx, req)
	}
}

func isPublicMethod(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, healthMethodPrefix) ||
		strings.HasPrefix(fullMethod, reflectionV1Prefix) ||
		strings.HasPrefix(fullMethod, reflectionV1AlphaPrefix)
}

// idempotencyInterceptor подмешивает заголовок idempotency-key в
// CreateNotificationRequest до запуска валидации.
func idempotencyInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		createReq, ok := req.(*notifyv1.CreateNotificationRequest)
		if !ok {
			return handler(ctx, req)
		}

		headerKey := incomingMetadataValue(ctx, idempotencyMetadataKey)
		if headerKey == "" {
			return handler(ctx, req)
		}

		switch {
		case createReq.GetIdempotencyKey() == "":
			createReq.IdempotencyKey = headerKey
		case createReq.GetIdempotencyKey() != headerKey:
			return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
		}
		return handler(ctx, req)
	}
}

// validationInterceptor проверяет каждый запрос по его protobuf-аннотациям
// после того, как отработал idempotencyInterceptor.
func validationInterceptor(validator protovalidate.Validator) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		message, ok := req.(proto.Message)
		if !ok {
			return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
		}
		if err := validator.Validate(message); err != nil {
			return nil, statusError(codes.InvalidArgument, reasonInvalidArgument)
		}
		return handler(ctx, req)
	}
}
