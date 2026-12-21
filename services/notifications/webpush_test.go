// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package notifications

import (
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/models/unittest"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/system"
	"gitea.dev/modules/test"
	"gitea.dev/modules/translation"
	"gitea.dev/modules/webpush"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	unittest.MainTest(m)
}

func TestDetectDeviceName(t *testing.T) {
	assert.Equal(t, "Chrome on Linux", detectDeviceName("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/130.0 Safari/537.36"))
	assert.Equal(t, "Edge on Windows", detectDeviceName("Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/130.0 Safari/537.36 Edg/130.0"))
	assert.Equal(t, "Firefox on macOS", detectDeviceName("Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) Gecko/20100101 Firefox/131.0"))
	assert.Equal(t, "Safari on iOS", detectDeviceName("Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 Safari/604.1"))
	assert.Equal(t, "Web Browser", detectDeviceName(""))
}

func TestLoadOrCreateVAPIDKeysPersistence(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())
	require.NoError(t, system.Init())
	defer test.MockVariableValue(&setting.UI.Notification.VAPIDPublicKey, "")()
	defer test.MockVariableValue(&setting.UI.Notification.VAPIDPrivateKey, "")()

	pub1, priv1, err := loadOrCreateVAPIDKeys(t.Context())
	require.NoError(t, err)
	assert.NotEmpty(t, pub1)
	assert.NotEmpty(t, priv1)

	pub2, priv2, err := loadOrCreateVAPIDKeys(t.Context())
	require.NoError(t, err)
	assert.Equal(t, pub1, pub2)
	assert.Equal(t, priv1, priv2)
}

func TestPreferencesAndPayloadAndDeliveryPruning(t *testing.T) {
	require.NoError(t, unittest.PrepareTestDatabase())

	assert.True(t, IsForegroundEnabled(t.Context(), 1))
	assert.True(t, IsBackgroundEnabled(t.Context(), 1))

	require.NoError(t, user_model.SetUserSetting(t.Context(), 1, user_model.SettingsKeyNotificationForeground, "false"))
	require.NoError(t, user_model.SetUserSetting(t.Context(), 1, user_model.SettingsKeyNotificationBackground, "false"))
	assert.False(t, IsForegroundEnabled(t.Context(), 1))
	assert.False(t, IsBackgroundEnabled(t.Context(), 1))

	payload := BuildIssueNotificationPayload(t.Context(), 1, 0, 2)
	require.NotNil(t, payload)
	assert.Contains(t, payload.Title, "#1")
	assert.Equal(t, "issue", payload.Source)
	assert.Equal(t, "issue-1", payload.Tag)
	assert.NotEmpty(t, payload.URL)

	testPayload := BuildTestNotificationPayload(translation.NewLocale("en-US"))
	assert.True(t, testPayload.IsTest)
	assert.Equal(t, "test", testPayload.Source)

	pub, priv, err := webpush.GenerateVAPIDKeys()
	require.NoError(t, err)
	uaPub, _, err := webpush.GenerateVAPIDKeys()
	require.NoError(t, err)
	authBytes := make([]byte, 16)
	_, err = rand.Read(authBytes)
	require.NoError(t, err)
	authB64 := base64.RawURLEncoding.EncodeToString(authBytes)

	status := http.StatusCreated
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}))
	defer srv.Close()

	webPushMu.Lock()
	oldPub, oldPriv, oldClient := vapidPublicKey, vapidPrivateKey, webPushClient
	vapidPublicKey, vapidPrivateKey, webPushClient = pub, priv, srv.Client()
	webPushMu.Unlock()
	defer func() {
		webPushMu.Lock()
		vapidPublicKey, vapidPrivateKey, webPushClient = oldPub, oldPriv, oldClient
		webPushMu.Unlock()
	}()

	sub, err := activities_model.UpsertPushSubscription(t.Context(), &activities_model.PushSubscription{
		UserID:     1,
		Endpoint:   srv.URL + "/sub/1",
		P256dh:     uaPub,
		Auth:       authB64,
		DeviceName: "Test Device",
	})
	require.NoError(t, err)

	// Background disabled suppresses non-test notifications
	sent, failed := deliverWebPush(t.Context(), 1, *payload)
	assert.Equal(t, 0, sent)
	assert.Equal(t, 0, failed)

	// Test notifications bypass background preference
	sent, failed = SendTestPush(t.Context(), 1, testPayload)
	assert.Equal(t, 1, sent)
	assert.Equal(t, 0, failed)

	// HTTP 410 removes the expired subscription automatically
	status = http.StatusGone
	sent, failed = SendTestPush(t.Context(), 1, testPayload)
	assert.Equal(t, 0, sent)
	assert.Equal(t, 0, failed)

	subs, err := activities_model.ListPushSubscriptionsByUser(t.Context(), 1)
	require.NoError(t, err)
	for _, s := range subs {
		assert.NotEqual(t, sub.ID, s.ID)
	}
}
