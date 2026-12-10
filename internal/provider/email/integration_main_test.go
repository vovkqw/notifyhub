//go:build integration

package email_test

import (
	"os"
	"testing"

	"github.com/vovkqw/notifyhub/internal/testinfra"
)

func TestMain(m *testing.M) {
	os.Exit(testinfra.RunWithMailHog(m))
}
