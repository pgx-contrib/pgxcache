package pgxdatastore_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxdatastore(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxdatastore Suite")
}
