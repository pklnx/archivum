package archive_test

import (
	"os"
	"testing"

	"github.com/pklnx/archivum/internal/store/storetest"
)

func TestMain(m *testing.M) {
	os.Exit(storetest.Main(m))
}
