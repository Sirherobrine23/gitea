// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package activities_test

import (
	"testing"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/models/unittest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPushSubscriptionCRUD(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())

	sub1, err := activities_model.UpsertPushSubscription(t.Context(), &activities_model.PushSubscription{
		UserID:     1,
		Endpoint:   "https://push.example.com/sub/1",
		P256dh:     "key1",
		Auth:       "auth1",
		DeviceName: "Laptop",
		UserAgent:  "Browser/1",
	})
	require.NoError(t, err)
	assert.NotZero(t, sub1.ID)
	assert.Equal(t, activities_model.HashPushEndpoint(sub1.Endpoint), sub1.EndpointHash)

	sub2, err := activities_model.UpsertPushSubscription(t.Context(), &activities_model.PushSubscription{
		UserID:     1,
		Endpoint:   "https://push.example.com/sub/2",
		P256dh:     "key2",
		Auth:       "auth2",
		DeviceName: "Phone",
		UserAgent:  "Browser/2",
	})
	require.NoError(t, err)

	list, err := activities_model.ListPushSubscriptionsByUser(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, sub2.ID, list[0].ID)
	assert.Equal(t, sub1.ID, list[1].ID)

	// Reassigning the same endpoint moves ownership to the new user
	reassigned, err := activities_model.UpsertPushSubscription(t.Context(), &activities_model.PushSubscription{
		UserID:     2,
		Endpoint:   sub1.Endpoint,
		P256dh:     "key1-new",
		Auth:       "auth1-new",
		DeviceName: "Shared Laptop",
		UserAgent:  "Browser/3",
	})
	require.NoError(t, err)
	assert.Equal(t, sub1.ID, reassigned.ID)
	assert.EqualValues(t, 2, reassigned.UserID)
	assert.Equal(t, "Shared Laptop", reassigned.DeviceName)

	listUser1, err := activities_model.ListPushSubscriptionsByUser(t.Context(), 1)
	require.NoError(t, err)
	require.Len(t, listUser1, 1)
	assert.Equal(t, sub2.ID, listUser1[0].ID)

	// Cross-user delete must not remove another user's subscription
	deleted, err := activities_model.DeletePushSubscriptionByID(t.Context(), reassigned.ID, 1)
	require.NoError(t, err)
	assert.False(t, deleted)

	deleted, err = activities_model.DeletePushSubscriptionByEndpoint(t.Context(), 2, sub1.Endpoint)
	require.NoError(t, err)
	assert.True(t, deleted)

	require.NoError(t, activities_model.DeletePushSubscriptionByEndpointHash(t.Context(), sub2.EndpointHash))
	listUser1, err = activities_model.ListPushSubscriptionsByUser(t.Context(), 1)
	require.NoError(t, err)
	assert.Empty(t, listUser1)
}
