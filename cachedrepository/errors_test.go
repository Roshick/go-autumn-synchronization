package cachedrepository

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestErrRepositoryEntityNotFound(t *testing.T) {
	cut := NewErrRepositoryEntityNotFound("name1")

	require.Contains(t, cut.Error(), "name1")

	var target ErrRepositoryEntityNotFound
	err := cut
	require.True(t, errors.As(err, &target))
	require.EqualValues(t, cut, target)
}

func TestErrHashMismatch(t *testing.T) {
	cut := NewErrHashMismatch("provided", "actual")

	require.Contains(t, cut.Error(), "provided")
	require.Contains(t, cut.Error(), "actual")

	var target ErrHashMismatch
	err := cut
	require.True(t, errors.As(err, &target))
	require.EqualValues(t, cut, target)
}
