package pgxs3_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxs3(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxs3 Suite")
}
