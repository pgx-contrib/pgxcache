package pgxdynamo_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

func TestPgxdynamo(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "pgxdynamo Suite")
}
