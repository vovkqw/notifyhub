//go:build integration

package notification

import (
	"os"
	"testing"

	"github.com/vovkqw/notifyhub/internal/testinfra"
)

func TestMain(m *testing.M) {
	os.Exit(testinfra.RunWithPostgres(m))
}
