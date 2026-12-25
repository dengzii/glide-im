package store

import (
	"github.com/IBM/sarama"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

// KafkaConsumer consumes direct, offline, and channel message topics and invokes
// the corresponding callback after decoding each record.
type KafkaConsumer struct {
	consumer  sarama.Consumer
	cf        func(m *messages.ChatMessage)
	offlineCf func(m *messages.ChatMessage)
	channelCf func(m *messages.ChatMessage)
}

// NewKafkaConsumer connects to Kafka and starts consuming from the newest offset
// of every partition. Callbacks may be installed immediately after construction;
// records received before then are decoded but not dispatched.
func NewKafkaConsumer(address []string) (*KafkaConsumer, error) {

	consumer, err := sarama.NewConsumer(address, sarama.NewConfig())
	if err != nil {
		return nil, err
	}
	c := &KafkaConsumer{
		consumer: consumer,
	}
	if err = c.run(); err != nil {
		return nil, err
	}

	return c, nil
}

func (c *KafkaConsumer) run() error {

	partitions, err2 := c.consumer.Partitions(KafkaChatMessageTopic)

	if err2 != nil {
		return err2
	}

	for _, partition := range partitions {

		consumer, err := c.consumer.ConsumePartition(KafkaChatMessageTopic, partition, sarama.OffsetNewest)
		if err != nil {
			return err
		}

		go func(pc sarama.PartitionConsumer) {
			for m := range pc.Messages() {
				var cm = messages.ChatMessage{}
				err2 := messages.JsonCodec.Decode(m.Value, &cm)
				if err2 != nil {
					logger.E("message decode error %v", err2)
					continue
				}
				if c.cf != nil {
					c.cf(&cm)
				}
			}
		}(consumer)

		consumer2, err := c.consumer.ConsumePartition(KafkaChannelMessageTopic, partition, sarama.OffsetNewest)
		if err != nil {
			return err
		}

		go func(pc sarama.PartitionConsumer) {
			for m := range pc.Messages() {
				var cm = messages.ChatMessage{}
				err2 := messages.JsonCodec.Decode(m.Value, &cm)
				if err2 != nil {
					logger.E("message decode error %v", err2)
					continue
				}
				if c.channelCf != nil {
					c.channelCf(&cm)
				}
			}
		}(consumer2)

		consumer3, err := c.consumer.ConsumePartition(KafkaChatOfflineMessageTopic, partition, sarama.OffsetNewest)
		if err != nil {
			return err
		}

		go func(pc sarama.PartitionConsumer) {
			for m := range pc.Messages() {
				var cm = messages.ChatMessage{}
				err2 := messages.JsonCodec.Decode(m.Value, &cm)
				if err2 != nil {
					logger.E("message decode error %v", err2)
					continue
				}
				if c.offlineCf != nil {
					c.offlineCf(&cm)
				}
			}
		}(consumer3)
	}

	return nil
}

func (c *KafkaConsumer) Close() error {
	return c.consumer.Close()
}

// ConsumeChatMessage sets the callback for subsequently decoded direct messages.
func (c *KafkaConsumer) ConsumeChatMessage(cf func(m *messages.ChatMessage)) {
	c.cf = cf
}

// ConsumeChannelMessage sets the callback for subsequently decoded channel messages.
func (c *KafkaConsumer) ConsumeChannelMessage(cf func(m *messages.ChatMessage)) {
	c.channelCf = cf
}

// ConsumeOfflineMessage sets the callback for subsequently decoded offline messages.
func (c *KafkaConsumer) ConsumeOfflineMessage(cf func(m *messages.ChatMessage)) {
	c.offlineCf = cf
}
