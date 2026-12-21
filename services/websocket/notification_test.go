// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package websocket

import (
	"testing"

	api "gitea.dev/modules/structs"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUserNotificationEvent(t *testing.T) {
	payload := &api.WebNotification{
		Title:  "owner/repo #1",
		Body:   "alice: hello",
		URL:    "/owner/repo/issues/1",
		Tag:    "issue-1",
		Source: "issue",
		IsTest: true,
	}
	msg := userNotificationEvent(t.Context(), 1, payload)
	require.NotNil(t, msg)
	assert.JSONEq(t, `{"eventType":"notification","eventData":{"title":"owner/repo #1","body":"alice: hello","url":"/owner/repo/issues/1","tag":"issue-1","source":"issue","issueIndex":0,"isTest":true,"foregroundEnabled":false}}`, string(EventForSession(msg, "sess-1")))
	assert.Nil(t, userNotificationEvent(t.Context(), 1, nil))
}
