package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/vvvvgross/ticket-booking/internal/domain"
)

type Producer struct {
	writer *kafka.Writer
	topic  string
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    topic,
			Balancer: &kafka.Hash{},
			Async:    false,
		},
		topic: topic,
	}
}

func (p *Producer) PublishOrder(ctx context.Context, event domain.TicketOrderEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal order event: %w", err)
	}

	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	msg := kafka.Message{
		Key:     []byte(event.EventID + ":" + event.SeatID),
		Value:   payload,
		Time:    time.Now().UTC(),
		Headers: carrierToHeaders(carrier),
	}
	return p.writer.WriteMessages(ctx, msg)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}

type Consumer struct {
	reader    *kafka.Reader
	dlqWriter *kafka.Writer
	dlqTopic  string
}

func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	dlqTopic := topic + "-dlq"
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		}),
		dlqWriter: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    dlqTopic,
			Balancer: &kafka.Hash{},
			Async:    false,
		},
		dlqTopic: dlqTopic,
	}
}

func (c *Consumer) ReadOrder(ctx context.Context) (domain.TicketOrderEvent, error) {
	_, _, event, err := c.FetchMessage(ctx)
	return event, err
}

func (c *Consumer) Commit(ctx context.Context, orderID string) error {
	// Kept for backwards compatibility. Normal processing commits the concrete Kafka message.
	return nil
}

func (c *Consumer) CommitMessage(ctx context.Context, msg kafka.Message) error {
	return c.reader.CommitMessages(ctx, msg)
}

func (c *Consumer) FetchMessage(ctx context.Context) (kafka.Message, context.Context, domain.TicketOrderEvent, error) {
	msg, err := c.reader.FetchMessage(ctx)
	if err != nil {
		return kafka.Message{}, ctx, domain.TicketOrderEvent{}, err
	}

	msgCtx := otel.GetTextMapPropagator().Extract(ctx, headersToCarrier(msg.Headers))

	var event domain.TicketOrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		_ = c.writeToDLQ(ctx, msg, err)
		_ = c.reader.CommitMessages(ctx, msg)
		return msg, msgCtx, domain.TicketOrderEvent{}, fmt.Errorf("unmarshal order, message sent to %s: %w", c.dlqTopic, err)
	}
	return msg, msgCtx, event, nil
}

func (c *Consumer) writeToDLQ(ctx context.Context, msg kafka.Message, cause error) error {
	dlqMsg := kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Time:  time.Now().UTC(),
		Headers: append(msg.Headers,
			kafka.Header{Key: "dlq-reason", Value: []byte(cause.Error())},
			kafka.Header{Key: "dlq-at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		),
	}
	return c.dlqWriter.WriteMessages(ctx, dlqMsg)
}

func (c *Consumer) Close() error {
	readerErr := c.reader.Close()
	writerErr := c.dlqWriter.Close()
	if readerErr != nil {
		return readerErr
	}
	return writerErr
}

func carrierToHeaders(carrier propagation.MapCarrier) []kafka.Header {
	headers := make([]kafka.Header, 0, len(carrier))
	for key, value := range carrier {
		headers = append(headers, kafka.Header{Key: key, Value: []byte(value)})
	}
	return headers
}

func headersToCarrier(headers []kafka.Header) propagation.MapCarrier {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		carrier[h.Key] = string(h.Value)
	}
	return carrier
}
