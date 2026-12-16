package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"gophprofile/internal/domain"
	"gophprofile/internal/resilience"
)

type publisherClient interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	Request(context.Context, kmsg.Request) (kmsg.Response, error)
	Ping(context.Context) error
	Close()
}

type Publisher struct {
	breaker *resilience.Breaker
	client  publisherClient
	topic   string
}

func NewPublisher(brokers []string, topic string) (*Publisher, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, fmt.Errorf("kafka brokers and topic must not be empty")
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchCompression(kgo.SnappyCompression()),
		kgo.RecordDeliveryTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}

	return &Publisher{client: client, topic: topic, breaker: resilience.New("kafka-publish", kafkaFailure)}, nil
}

func (p *Publisher) Publish(ctx context.Context, event domain.Event) (err error) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(event.TraceContext))
	}
	ctx, span := startMessagingSpan(ctx, p.topic, "publish", trace.SpanKindProducer)
	defer func() { finishMessagingSpan(span, err) }()
	if err := domain.ValidateEvent(event); err != nil {
		return fmt.Errorf("publish event: %w", err)
	}
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode Kafka event: %w", err)
	}

	record := &kgo.Record{Topic: p.topic, Key: []byte(event.AvatarID), Value: data}
	propagation.TraceContext{}.Inject(ctx, recordCarrier{record})
	finish, err := p.breaker.Start()
	if err != nil {
		return err
	}
	defer func() { finish(err) }()
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish Kafka event: %w", err)
	}
	return nil
}

func (p *Publisher) Ping(ctx context.Context) error { return p.client.Ping(ctx) }
func (p *Publisher) Close()                         { p.client.Close() }

func (p *Publisher) EnsureTopics(ctx context.Context) error {
	request := kmsg.NewPtrCreateTopicsRequest()
	request.TimeoutMillis = 10000
	for _, name := range []string{p.topic, p.topic + ".dlq"} {
		topic := kmsg.NewCreateTopicsRequestTopic()
		topic.Topic = name
		topic.NumPartitions = 3
		topic.ReplicationFactor = 1
		request.Topics = append(request.Topics, topic)
	}
	response, err := p.client.Request(ctx, request)
	if err != nil {
		return fmt.Errorf("create Kafka topics: %w", err)
	}
	typed, ok := response.(*kmsg.CreateTopicsResponse)
	if !ok {
		return fmt.Errorf("unexpected Kafka create-topics response %T", response)
	}
	for _, topic := range typed.Topics {
		if topic.ErrorCode != 0 && topic.ErrorCode != kerr.TopicAlreadyExists.Code {
			return fmt.Errorf("create Kafka topic %s: %w", topic.Topic, kerr.ErrorForCode(topic.ErrorCode))
		}
	}
	return nil
}

type consumerClient interface {
	PollRecords(context.Context, int) kgo.Fetches
	CommitRecords(context.Context, ...*kgo.Record) error
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
	AllowRebalance()
	CloseAllowingRebalance()
}

type Consumer struct {
	logger     *slog.Logger
	client     consumerClient
	topic      string
	retryDelay time.Duration
}

func NewConsumer(brokers []string, topic, group string, logger *slog.Logger) (*Consumer, error) {
	if len(brokers) == 0 || topic == "" || group == "" {
		return nil, fmt.Errorf("kafka brokers, topic and group must not be empty")
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.Dialer(consumerDialer()),
		kgo.RecordDeliveryTimeout(10*time.Second),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.BlockRebalanceOnPoll(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client, topic: topic, retryDelay: time.Second, logger: logger}, nil
}

func (c *Consumer) Close() { c.client.CloseAllowingRebalance() }

// Run retries a failed handler before polling the next record.
func (c *Consumer) Run(ctx context.Context, handler func(context.Context, domain.Event) error) error {
	if handler == nil {
		return fmt.Errorf("kafka event handler must not be nil")
	}
	defer c.client.AllowRebalance()
	for {
		fetches := c.client.PollRecords(ctx, 1)
		if err := ctx.Err(); err != nil {
			return err
		}
		if fetches.IsClientClosed() {
			return kgo.ErrClientClosed
		}

		for _, record := range fetches.Records() {
			if err := c.handleRecord(ctx, record, handler); err != nil {
				return err
			}
		}
		c.client.AllowRebalance()
		if errs := fetches.Errors(); len(errs) != 0 {
			for _, err := range errs {
				c.logger.ErrorContext(ctx, "Kafka fetch failed", "topic", err.Topic, "partition", err.Partition, "error", err.Err)
			}
			if err := wait(ctx, c.retryDelay); err != nil {
				return err
			}
		}
	}
}

func (c *Consumer) handleRecord(ctx context.Context, record *kgo.Record, handler func(context.Context, domain.Event) error) (err error) {
	ctx = trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	ctx = propagation.TraceContext{}.Extract(ctx, recordCarrier{record})
	event, decodeErr := decodeEvent(record.Value)
	if !trace.SpanContextFromContext(ctx).IsValid() && decodeErr == nil {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(event.TraceContext))
	}
	ctx, span := startMessagingSpan(ctx, record.Topic, "process", trace.SpanKindConsumer)
	defer func() { finishMessagingSpan(span, err) }()
	span.SetAttributes(attribute.String("messaging.destination.partition.id", strconv.Itoa(int(record.Partition))), attribute.Int64("messaging.kafka.offset", record.Offset))
	err = decodeErr
	if err != nil {
		recordMessagingError(span, "Kafka event rejected")
		return c.deadLetterAndCommit(ctx, record, err)
	}
	delay := c.retryDelay
	for {
		err := handler(ctx, event)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if errors.Is(err, domain.ErrInvalid) || errors.Is(err, domain.ErrNotFound) || errors.Is(err, domain.ErrUnsupported) || errors.Is(err, domain.ErrTooLarge) {
			recordMessagingError(span, "Kafka event rejected")
			return c.deadLetterAndCommit(ctx, record, err)
		}
		span.AddEvent("handler retry")
		c.logger.ErrorContext(ctx, "Kafka handler failed; retrying", "message_id", event.ID, "error", err, "retry_in", delay)
		if err := wait(ctx, delay); err != nil {
			return err
		}
		delay = nextDelay(delay)
	}
	return c.commit(ctx, record)
}

func (c *Consumer) deadLetterAndCommit(ctx context.Context, record *kgo.Record, reason error) (err error) {
	ctx, span := startMessagingSpan(ctx, c.topic+".dlq", "publish", trace.SpanKindProducer)
	defer func() { finishMessagingSpan(span, err) }()

	dead := &kgo.Record{
		Topic: c.topic + ".dlq", Key: record.Key, Value: record.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(reason.Error())},
			{Key: "source_topic", Value: []byte(record.Topic)},
			{Key: "source_partition", Value: []byte(strconv.Itoa(int(record.Partition)))},
			{Key: "source_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		},
	}
	propagation.TraceContext{}.Inject(ctx, recordCarrier{dead})
	delay := c.retryDelay
	for {
		if err := c.client.ProduceSync(ctx, dead).FirstErr(); err == nil {
			break
		} else {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			c.logger.ErrorContext(ctx, "Kafka dead-letter publish failed; retrying", "error", err, "retry_in", delay)
		}
		if err := wait(ctx, delay); err != nil {
			return err
		}
		delay = nextDelay(delay)
	}
	return c.commit(ctx, record)
}

func (c *Consumer) commit(ctx context.Context, record *kgo.Record) error {

	if err := c.client.CommitRecords(ctx, record); err != nil {
		return fmt.Errorf("commit Kafka record: %w", err)
	}
	return nil
}

func decodeEvent(data []byte) (domain.Event, error) {
	var event domain.Event
	if err := json.Unmarshal(data, &event); err != nil {
		return domain.Event{}, fmt.Errorf("decode Kafka event: %w: %v", domain.ErrInvalid, err)
	}
	if err := domain.ValidateEvent(event); err != nil {
		return domain.Event{}, err
	}
	return event, nil
}

func nextDelay(delay time.Duration) time.Duration {
	if delay >= 15*time.Second {
		return 30 * time.Second
	}
	return delay * 2
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

var _ domain.Publisher = (*Publisher)(nil)

type recordCarrier struct{ record *kgo.Record }

func (c recordCarrier) Get(key string) string {
	for _, header := range c.record.Headers {
		if header.Key == key {
			return string(header.Value)
		}
	}
	return ""
}

func (c recordCarrier) Set(key, value string) {
	for index := range c.record.Headers {
		if c.record.Headers[index].Key == key {
			c.record.Headers[index].Value = []byte(value)
			return
		}
	}
	c.record.Headers = append(c.record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

func (c recordCarrier) Keys() []string {
	keys := make([]string, 0, len(c.record.Headers))
	for _, header := range c.record.Headers {
		keys = append(keys, header.Key)
	}
	return keys
}

func startMessagingSpan(ctx context.Context, topic, operation string, kind trace.SpanKind) (context.Context, trace.Span) {
	operationType := "process"
	if kind == trace.SpanKindProducer {
		operationType = "send"
	}
	return otel.Tracer("gophprofile/kafka").Start(ctx, "kafka "+operation+" "+topic,
		trace.WithSpanKind(kind),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.destination.name", topic), attribute.String("messaging.operation.name", operation), attribute.String("messaging.operation.type", operationType)))
}

func recordMessagingError(span trace.Span, message string) {
	span.RecordError(errors.New(message))
	span.SetStatus(codes.Error, message)
}

func finishMessagingSpan(span trace.Span, err error) {
	if err != nil {
		recordMessagingError(span, "Kafka operation failed")
	}
	span.End()
}

func kafkaFailure(err error) bool {
	var brokerError *kerr.Error
	return resilience.NetworkFailure(err) || errors.Is(err, kgo.ErrRecordTimeout) ||
		(errors.As(err, &brokerError) && brokerError.Retriable)
}

func consumerDialer() func(context.Context, string, string) (net.Conn, error) {
	var mu sync.Mutex
	breakers := make(map[string]*resilience.Breaker)
	dialer := net.Dialer{Timeout: 10 * time.Second}
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		mu.Lock()
		breaker := breakers[address]
		if breaker == nil {
			breaker = resilience.New("kafka-consume@"+address, func(error) bool { return true })
			breakers[address] = breaker
		}
		mu.Unlock()

		finish, err := breaker.Start()
		if err != nil {
			return nil, err
		}
		conn, err := dialer.DialContext(ctx, network, address)
		finish(err)
		return conn, err
	}
}
