package pgxfirestore_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxfirestore(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxfirestore Suite")
}
