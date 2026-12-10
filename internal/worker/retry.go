package worker

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

const maxHeaderErrorBytes = 512

// RetryPlan хранит проверенные задержки повторов.
type RetryPlan struct {
	delays []time.Duration
}

// RetryDecision - решение по номеру попытки.
type RetryDecision struct {
	Retry       bool
	Dead        bool
	Delay       time.Duration
	NextAttempt int
}

// NewRetryPlan проверяет задержки и создаёт план повторов.
func NewRetryPlan(delays []time.Duration) (*RetryPlan, error) {
	if len(delays) == 0 {
		return nil, errors.New("worker: retry delays are empty")
	}

	var previous time.Duration
	for index, delay := range delays {
		if delay < time.Millisecond {
			return nil, fmt.Errorf(
				"worker: retry delay %d is %s, want at least 1ms",
				index,
				delay,
			)
		}
		if index > 0 && delay <= previous {
			return nil, fmt.Errorf(
				"worker: retry delay %d is %s, want greater than %s",
				index,
				delay,
				previous,
			)
		}
		previous = delay
	}

	return &RetryPlan{delays: append([]time.Duration(nil), delays...)}, nil
}

// MaxAttempts возвращает максимальное число попыток.
func (p *RetryPlan) MaxAttempts() int {
	if p == nil {
		return 0
	}

	return len(p.delays) + 1
}

// Delays возвращает копию задержек повторов.
func (p *RetryPlan) Delays() []time.Duration {
	if p == nil {
		return nil
	}

	return append([]time.Duration(nil), p.delays...)
}

// Plan выбирает решение для номера попытки.
func (p *RetryPlan) Plan(attempt int) (RetryDecision, error) {
	if p == nil {
		return RetryDecision{}, errors.New("worker: retry plan is nil")
	}
	if attempt < 1 {
		return RetryDecision{}, fmt.Errorf("worker: attempt must be positive, got %d", attempt)
	}
	if attempt >= p.MaxAttempts() {
		return RetryDecision{Dead: true}, nil
	}

	return RetryDecision{
		Retry:       true,
		Delay:       p.delays[attempt-1],
		NextAttempt: attempt + 1,
	}, nil
}

// truncateHeaderError ограничивает текст ошибки для заголовка AMQP.
func truncateHeaderError(text string) string {
	if !utf8.ValidString(text) {
		text = strings.ToValidUTF8(text, "")
	}
	if len(text) <= maxHeaderErrorBytes {
		return text
	}

	text = text[:maxHeaderErrorBytes]
	for len(text) > 0 && !utf8.ValidString(text) {
		text = text[:len(text)-1]
	}

	return text
}
