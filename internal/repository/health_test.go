package repository_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/Discordia-Grupo-16/discordia-chat/internal/repository"
)

func TestMongoChecker_Ready_PingsSuccessfully(t *testing.T) {
	client, _ := connectForTest(t)
	checker := repository.MongoChecker{Client: client}

	err := checker.Ready(context.Background())

	assert.NoError(t, err)
}
