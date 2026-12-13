package integration_test

import (
	"github.com/stretchr/testify/require"
	"reflect"
	"testing"
)

func TestNativeGoalMembershipIsImmutable(t *testing.T) {
	rt := conformanceRuntimeFactory(t)(t)
	_, exists := reflect.TypeOf(rt).MethodByName("AddGoalCandidate")
	require.False(t, exists)
}
