package broker

import (
	"sort"

	"github.com/rabbitmq/amqp091-go"
)

// AMQPCarrier адаптирует AMQP headers к propagator carrier.
type AMQPCarrier amqp091.Table

// Get возвращает строковое значение заголовка.
func (c AMQPCarrier) Get(key string) string {
	value, ok := c[key]
	if !ok {
		return ""
	}
	text, _ := value.(string)

	return text
}

// Set записывает строковое значение заголовка.
func (c AMQPCarrier) Set(key, value string) {
	c[key] = value
}

// Keys возвращает имена заголовков в детерминированном порядке.
func (c AMQPCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	return keys
}
