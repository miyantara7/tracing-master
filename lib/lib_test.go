package lib_test

import (
	"github.com/stretchr/testify/suite"
	"testing"
)

type LibTest struct {
	suite.Suite
}

func (c *LibTest) SetupSuite() {

}

func (c *LibTest) TestTracing() {

}

func TestLib(t *testing.T) {
	suite.Run(t, &LibTest{})
}
