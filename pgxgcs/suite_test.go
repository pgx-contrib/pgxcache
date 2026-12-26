package pgxgcs_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxgcs(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxgcs Suite")
}
