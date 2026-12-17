package cachedrepository

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoProcessorProcessEntity(t *testing.T) {
	ctx := context.TODO()
	cut := NewNoProcessor[demoEntity]()

	entity := demoEntity{Value1: "value1", Value2: 2}
	processed, err := cut.ProcessEntity(ctx, entity)
	require.Nil(t, err)
	require.EqualValues(t, entity, processed)
}

func TestNoProcessorInverseProcessEntity(t *testing.T) {
	ctx := context.TODO()
	cut := NewNoProcessor[demoEntity]()

	entity := demoEntity{Value1: "value1", Value2: 2}
	base, err := cut.InverseProcessEntity(ctx, entity)
	require.Nil(t, err)
	require.EqualValues(t, entity, base)
}
