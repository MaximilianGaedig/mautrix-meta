package igconnector

import (
	"os"
	"testing"
)

// The room capabilities are built when the connector is initialised.
func TestMain(m *testing.M) {
	initCapsOnce.Do(initCaps)
	os.Exit(m.Run())
}
