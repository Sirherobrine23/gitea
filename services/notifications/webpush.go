// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package notifications

import (
	"context"
	"crypto/ecdh"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/modules/egress"
	"gitea.dev/modules/graceful"
	"gitea.dev/modules/json"
	"gitea.dev/modules/log"
	"gitea.dev/modules/queue"
	"gitea.dev/modules/secret"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/structs"
	"gitea.dev/modules/system"
	"gitea.dev/modules/webpush"
	notify_service "gitea.dev/services/notify"
)

type webPushQueueItem struct {
	UserID  int64
	Payload structs.WebNotification
}

type webPushNotifier struct {
	notify_service.NullNotifier
}

var (
	webPushMu       sync.RWMutex
	vapidPublicKey  string
	vapidPrivateKey string
	webPushClient   *http.Client
	webPushQueue    *queue.WorkerPoolQueue[webPushQueueItem]
)

func InitWebPush(ctx context.Context) error {
	if !setting.UI.Notification.EnablePushNotifications {
		return nil
	}

	pub, priv, err := loadOrCreateVAPIDKeys(ctx)
	if err != nil {
		return fmt.Errorf("InitWebPush: %w", err)
	}

	policy := egress.NewSecurityPolicy("webpush")
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: policy.NewDialContext(),
			Proxy:       policy.Proxy,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse // prevent redirect SSRF and leaking VAPID headers
		},
	}

	q := queue.CreateSimpleQueue(graceful.GetManager().ShutdownContext(), "webpush-notification", handleWebPushQueue)
	if q == nil {
		return errors.New("InitWebPush: unable to create webpush-notification queue")
	}

	webPushMu.Lock()
	vapidPublicKey = pub
	vapidPrivateKey = priv
	webPushClient = client
	webPushQueue = q
	webPushMu.Unlock()

	notify_service.RegisterNotifier(&webPushNotifier{})
	return nil
}

func validateVAPIDKeyPair(pub, priv string) error {
	pubBytes, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(pub, "="))
	if err != nil || len(pubBytes) != 65 {
		return errors.New("validateVAPIDKeyPair: invalid VAPID public key")
	}
	privBytes, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(priv, "="))
	if err != nil || len(privBytes) != 32 {
		return errors.New("validateVAPIDKeyPair: invalid VAPID private key")
	}
	privKey, err := ecdh.P256().NewPrivateKey(privBytes)
	if err != nil {
		return fmt.Errorf("validateVAPIDKeyPair: %w", err)
	}
	if string(privKey.PublicKey().Bytes()) != string(pubBytes) {
		return errors.New("validateVAPIDKeyPair: VAPID public key does not match private key")
	}
	return nil
}

func loadOrCreateVAPIDKeys(ctx context.Context) (pub, priv string, err error) {
	if setting.UI.Notification.VAPIDPublicKey != "" || setting.UI.Notification.VAPIDPrivateKey != "" {
		pub = strings.TrimRight(setting.UI.Notification.VAPIDPublicKey, "=")
		priv = strings.TrimRight(setting.UI.Notification.VAPIDPrivateKey, "=")
		if err := validateVAPIDKeyPair(pub, priv); err != nil {
			return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: %w", err)
		}
		return pub, priv, nil
	}

	var state system.WebPushVAPIDState
	if err := system.AppState.Get(ctx, &state); err != nil {
		return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: get app state: %w", err)
	}
	if state.PublicKey != "" && state.EncryptedPrivateKey != "" {
		priv, err = secret.DecryptSecret(setting.SecretKey, state.EncryptedPrivateKey)
		if err != nil {
			return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: decrypt stored key: %w", err)
		}
		if err := validateVAPIDKeyPair(state.PublicKey, priv); err != nil {
			return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: stored key invalid: %w", err)
		}
		return state.PublicKey, priv, nil
	}

	pub, priv, err = webpush.GenerateVAPIDKeys()
	if err != nil {
		return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: %w", err)
	}
	encrypted, err := secret.EncryptSecret(setting.SecretKey, priv)
	if err != nil {
		return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: encrypt key: %w", err)
	}
	state = system.WebPushVAPIDState{
		PublicKey:           pub,
		EncryptedPrivateKey: encrypted,
	}
	if err := system.AppState.Set(ctx, &state); err != nil {
		return "", "", fmt.Errorf("loadOrCreateVAPIDKeys: save app state: %w", err)
	}
	return pub, priv, nil
}

func vapidSubject() string {
	if setting.UI.Notification.VAPIDSubject != "" {
		return setting.UI.Notification.VAPIDSubject
	}
	if setting.MailService != nil && setting.MailService.FromEmail != "" {
		return "mailto:" + setting.MailService.FromEmail
	}
	if strings.HasPrefix(setting.AppURL, "https://") {
		return setting.AppURL
	}
	host := "localhost"
	if u, err := url.Parse(setting.AppURL); err == nil && u.Hostname() != "" {
		host = u.Hostname()
	}
	return "mailto:noreply@" + host
}

func GetVAPIDPublicKey() string {
	if !setting.UI.Notification.EnablePushNotifications {
		return ""
	}
	webPushMu.RLock()
	defer webPushMu.RUnlock()
	return vapidPublicKey
}

func (n *webPushNotifier) Run() {
	webPushMu.RLock()
	q := webPushQueue
	webPushMu.RUnlock()
	if q != nil {
		graceful.GetManager().RunWithCancel(q)
	}
}

func (n *webPushNotifier) UserNotification(_ context.Context, userID int64, payload *structs.WebNotification) {
	if payload == nil || !setting.UI.Notification.EnablePushNotifications {
		return
	}
	webPushMu.RLock()
	q := webPushQueue
	webPushMu.RUnlock()
	if q == nil {
		return
	}
	if err := q.Push(webPushQueueItem{UserID: userID, Payload: *payload}); err != nil {
		log.Error("webPushNotifier.UserNotification: push queue failed: %v", err)
	}
}

func handleWebPushQueue(items ...webPushQueueItem) []webPushQueueItem {
	ctx := graceful.GetManager().ShutdownContext()
	for _, item := range items {
		deliverWebPush(ctx, item.UserID, item.Payload)
	}
	return nil
}

func detectDeviceName(userAgent string) string {
	browser := "Web Browser"
	switch {
	case strings.Contains(userAgent, "Edg/"):
		browser = "Edge"
	case strings.Contains(userAgent, "Chrome/") || strings.Contains(userAgent, "Chromium/"):
		browser = "Chrome"
	case strings.Contains(userAgent, "Firefox/"):
		browser = "Firefox"
	case strings.Contains(userAgent, "Safari/"):
		browser = "Safari"
	}

	var osName string
	switch {
	case strings.Contains(userAgent, "Android"):
		osName = "Android"
	case strings.Contains(userAgent, "iPhone") || strings.Contains(userAgent, "iPad"):
		osName = "iOS"
	case strings.Contains(userAgent, "Windows"):
		osName = "Windows"
	case strings.Contains(userAgent, "Mac OS X") || strings.Contains(userAgent, "Macintosh"):
		osName = "macOS"
	case strings.Contains(userAgent, "Linux"):
		osName = "Linux"
	}

	if osName == "" {
		return browser
	}
	if browser == "Web Browser" {
		return osName
	}
	return browser + " on " + osName
}

func truncateRunes(s string, maxLen int) string {
	r := []rune(s)
	if len(r) <= maxLen {
		return s
	}
	return string(r[:maxLen])
}

func ValidateAndSaveSubscription(ctx context.Context, userID int64, endpoint, p256dh, auth, deviceName, userAgent string) (*activities_model.PushSubscription, error) {
	sub := webpush.Subscription{
		Endpoint: strings.TrimSpace(endpoint),
		P256dh:   strings.TrimSpace(p256dh),
		Auth:     strings.TrimSpace(auth),
	}
	if err := webpush.ValidateSubscription(sub); err != nil {
		return nil, err
	}
	u, err := url.Parse(sub.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("ValidateAndSaveSubscription: %w", err)
	}
	if err := egress.NewSecurityPolicy("webpush").CheckHost(u); err != nil {
		return nil, fmt.Errorf("ValidateAndSaveSubscription: endpoint host blocked: %w", err)
	}

	userAgent = truncateRunes(strings.TrimSpace(userAgent), 512)
	deviceName = truncateRunes(strings.TrimSpace(deviceName), 255)
	if deviceName == "" {
		deviceName = detectDeviceName(userAgent)
	}

	return activities_model.UpsertPushSubscription(ctx, &activities_model.PushSubscription{
		UserID:     userID,
		Endpoint:   sub.Endpoint,
		P256dh:     sub.P256dh,
		Auth:       sub.Auth,
		DeviceName: deviceName,
		UserAgent:  userAgent,
	})
}

func deliverWebPush(ctx context.Context, userID int64, payload structs.WebNotification) (sent, failed int) {
	webPushMu.RLock()
	pub := vapidPublicKey
	priv := vapidPrivateKey
	client := webPushClient
	webPushMu.RUnlock()
	if pub == "" || priv == "" || client == nil {
		return 0, 0
	}
	if !payload.IsTest && !IsBackgroundEnabled(ctx, userID) {
		return 0, 0
	}

	subs, err := activities_model.ListPushSubscriptionsByUser(ctx, userID)
	if err != nil {
		log.Error("deliverWebPush: list subscriptions for user %d: %v", userID, err)
		return 0, 0
	}
	if len(subs) == 0 {
		return 0, 0
	}

	payload.ForegroundEnabled = IsForegroundEnabled(ctx, userID)
	if payload.Icon == "" {
		payload.Icon = notificationIconURL()
	}
	body, err := json.Marshal(payload)
	if err != nil {
		log.Error("deliverWebPush: marshal payload: %v", err)
		return 0, 0
	}

	opts := webpush.Options{
		VAPIDPublicKey:  pub,
		VAPIDPrivateKey: priv,
		Subject:         vapidSubject(),
		Topic:           payload.Tag,
	}

	for _, sub := range subs {
		err := webpush.Send(ctx, client, webpush.Subscription{
			Endpoint: sub.Endpoint,
			P256dh:   sub.P256dh,
			Auth:     sub.Auth,
		}, body, opts)
		if err == nil {
			sent++
			continue
		}
		if errors.Is(err, webpush.ErrSubscriptionGone) {
			if delErr := activities_model.DeletePushSubscriptionByEndpointHash(ctx, sub.EndpointHash); delErr != nil {
				log.Error("deliverWebPush: delete expired subscription %s: %v", sub.EndpointHash, delErr)
			} else {
				log.Info("deliverWebPush: removed expired subscription %d for user %d", sub.ID, userID)
			}
			continue
		}
		failed++
		log.Warn("deliverWebPush: send to subscription %d for user %d failed: %v", sub.ID, userID, err)
	}
	return sent, failed
}

func SendTestPush(ctx context.Context, userID int64, payload *structs.WebNotification) (sent, failed int) {
	if payload == nil {
		return 0, 0
	}
	return deliverWebPush(ctx, userID, *payload)
}
