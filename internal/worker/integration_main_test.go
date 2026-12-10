//go:build integration

package worker_test

import (
	"os"
	"testing"

	"github.com/vovkqw/notifyhub/internal/testinfra"
)

func TestMain(m *testing.M) {
	os.Exit(testinfra.RunWithPostgresAndRabbit(m))
}
