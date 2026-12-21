// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package websocket

import (
	"context"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/models/db"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/log"
	api "gitea.dev/modules/structs"
	"gitea.dev/services/pubsub"
)

const (
	eventNotificationCount = "notification-count" // keep in sync with web_src/js/types.ts
	eventNotification      = "notification"       // keep in sync with web_src/js/types.ts
)

func (n *wsNotifier) NotificationCountChange(ctx context.Context, userID int64) {
	publishUserEvent(userID, func() []byte { return notificationCountEvent(ctx, userID) })
}

func (n *wsNotifier) UserNotification(ctx context.Context, userID int64, payload *api.WebNotification) {
	publishUserEvent(userID, func() []byte { return userNotificationEvent(ctx, userID, payload) })
}

func PublishTestNotification(ctx context.Context, userID int64, payload *api.WebNotification) bool {
	if payload == nil {
		return false
	}
	topic := pubsub.UserTopic(userID)
	if !pubsub.DefaultBroker.HasTopicSubscribers(topic) {
		return false
	}
	event := userNotificationEvent(ctx, userID, payload)
	if event == nil {
		return false
	}
	pubsub.DefaultBroker.Publish(topic, event)
	return true
}

func userNotificationEvent(ctx context.Context, userID int64, payload *api.WebNotification) []byte {
	if payload == nil {
		return nil
	}
	if !payload.IsTest {
		val, err := user_model.GetUserSetting(ctx, userID, user_model.SettingsKeyNotificationForeground, "true")
		if err != nil {
			log.Error("websocket: get foreground notification setting for user %d: %v", userID, err)
			return nil
		}
		if val == "false" {
			return nil
		}
	}
	return makeEventMessage(eventNotification, "", payload)
}

func notificationCountEvent(ctx context.Context, userID int64) []byte {
	count, err := db.Count[activities_model.Notification](ctx, activities_model.FindNotificationOptions{
		UserID: userID,
		Status: []activities_model.NotificationStatus{activities_model.NotificationStatusUnread},
	})
	if err != nil {
		log.Error("websocket: count notifications for user %d: %v", userID, err)
		return nil
	}
	return makeEventMessage(eventNotificationCount, "", struct {
		Count int64 `json:"count"`
	}{count})
}
