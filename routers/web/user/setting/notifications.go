// Copyright 2025 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package setting

import (
	"net/http"
	"strconv"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/models/unit"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/jsonlimit"
	"gitea.dev/modules/optional"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/templates"
	"gitea.dev/services/context"
	"gitea.dev/services/notifications"
	"gitea.dev/services/user"
	websocket_service "gitea.dev/services/websocket"
)

const tplSettingsNotifications templates.TplName = "user/settings/notifications"

// Notifications render user's notifications settings
func Notifications(ctx *context.Context) {
	ctx.Data["Title"] = ctx.Tr("notifications")
	ctx.Data["PageIsSettingsNotifications"] = true

	if setting.Service.EnableNotifyMail {
		ctx.Data["EmailNotificationsPreference"] = ctx.Doer.EmailNotificationsPreference
		actionsEmailPref, err := user_model.GetUserSetting(ctx, ctx.Doer.ID, user_model.SettingsKeyEmailNotificationGiteaActions, user_model.SettingEmailNotificationGiteaActionsFailureOnly)
		if err != nil {
			ctx.ServerErrorAuto(err)
			return
		}
		ctx.Data["ActionsEmailNotificationsPreference"] = actionsEmailPref
	}

	vapidPublicKey := notifications.GetVAPIDPublicKey()
	pushEnabled := setting.UI.Notification.EnablePushNotifications && vapidPublicKey != ""
	ctx.Data["ForegroundNotificationsEnabled"] = notifications.IsForegroundEnabled(ctx, ctx.Doer.ID)
	ctx.Data["BackgroundNotificationsEnabled"] = notifications.IsBackgroundEnabled(ctx, ctx.Doer.ID)
	ctx.Data["PushNotificationsEnabled"] = pushEnabled
	ctx.Data["VAPIDPublicKey"] = vapidPublicKey

	if pushEnabled {
		subs, err := activities_model.ListPushSubscriptionsByUser(ctx, ctx.Doer.ID)
		if err != nil {
			ctx.ServerErrorAuto(err)
			return
		}
		ctx.Data["PushSubscriptions"] = subs
	}

	ctx.HTML(http.StatusOK, tplSettingsNotifications)
}

// NotificationsEmailPost set user's email notification preference
func NotificationsEmailPost(ctx *context.Context) {
	if !setting.Service.EnableNotifyMail {
		ctx.NotFound()
		return
	}

	preference := ctx.FormString("preference")
	if !(preference == user_model.EmailNotificationsEnabled ||
		preference == user_model.EmailNotificationsOnMention ||
		preference == user_model.EmailNotificationsDisabled ||
		preference == user_model.EmailNotificationsAndYourOwn) {
		ctx.Flash.Error(ctx.Tr("invalid_data", preference))
		ctx.Redirect(setting.AppSubURL + "/user/settings/notifications")
		return
	}
	opts := &user.UpdateOptions{
		EmailNotificationsPreference: optional.Some(preference),
	}
	if err := user.UpdateUser(ctx, ctx.Doer, opts); err != nil {
		ctx.ServerErrorAuto(err)
		return
	}
	ctx.Flash.Success(ctx.Tr("settings.email_preference_set_success"))
	ctx.Redirect(setting.AppSubURL + "/user/settings/notifications")
}

// NotificationsActionsEmailPost set user's email notification preference on Gitea Actions
func NotificationsActionsEmailPost(ctx *context.Context) {
	if !setting.Service.EnableNotifyMail || !setting.Actions.Enabled || unit.TypeActions.UnitGlobalDisabled() {
		ctx.NotFound()
		return
	}

	preference := ctx.FormString("preference")
	if !(preference == user_model.SettingEmailNotificationGiteaActionsAll ||
		preference == user_model.SettingEmailNotificationGiteaActionsDisabled ||
		preference == user_model.SettingEmailNotificationGiteaActionsFailureOnly) {
		ctx.Flash.Error(ctx.Tr("invalid_data", preference))
		ctx.Redirect(setting.AppSubURL + "/user/settings/notifications")
		return
	}
	if err := user_model.SetUserSetting(ctx, ctx.Doer.ID, user_model.SettingsKeyEmailNotificationGiteaActions, preference); err != nil {
		ctx.ServerErrorAuto(err)
		return
	}
	ctx.Flash.Success(ctx.Tr("settings.email_preference_set_success"))
	ctx.Redirect(setting.AppSubURL + "/user/settings/notifications")
}

// NotificationsBrowserPost saves user's foreground and background browser notification preferences
func NotificationsBrowserPost(ctx *context.Context) {
	if err := user_model.SetUserSetting(ctx, ctx.Doer.ID, user_model.SettingsKeyNotificationForeground, strconv.FormatBool(ctx.FormBool("foreground_enabled"))); err != nil {
		ctx.ServerErrorAuto(err)
		return
	}
	if setting.UI.Notification.EnablePushNotifications {
		if err := user_model.SetUserSetting(ctx, ctx.Doer.ID, user_model.SettingsKeyNotificationBackground, strconv.FormatBool(ctx.FormBool("background_enabled"))); err != nil {
			ctx.ServerErrorAuto(err)
			return
		}
	}
	ctx.Flash.Success(ctx.Tr("settings.browser_notifications.saved"))
	ctx.Redirect(setting.AppSubURL + "/user/settings/notifications")
}

// NotificationsPushSubscribePost registers or updates a Web Push subscription for the current user
func NotificationsPushSubscribePost(ctx *context.Context) {
	if !setting.UI.Notification.EnablePushNotifications || notifications.GetVAPIDPublicKey() == "" {
		ctx.NotFound()
		return
	}
	var req struct {
		Endpoint   string `json:"endpoint"`
		P256dh     string `json:"p256dh"`
		Auth       string `json:"auth"`
		DeviceName string `json:"deviceName"`
	}
	if err := jsonlimit.DecodeFromRequest(ctx.Resp, ctx.Req, 64*1024, &req); err != nil {
		ctx.JSONError("invalid request body")
		return
	}
	sub, err := notifications.ValidateAndSaveSubscription(ctx, ctx.Doer.ID, req.Endpoint, req.P256dh, req.Auth, req.DeviceName, ctx.Req.UserAgent())
	if err != nil {
		ctx.JSONError(err.Error())
		return
	}
	ctx.JSON(http.StatusCreated, map[string]any{
		"id":           sub.ID,
		"deviceName":   sub.DeviceName,
		"endpointHash": sub.EndpointHash,
	})
}

// NotificationsPushUnsubscribePost deletes the current user's push subscription matching an endpoint
func NotificationsPushUnsubscribePost(ctx *context.Context) {
	var req struct {
		Endpoint string `json:"endpoint"`
	}
	if err := jsonlimit.DecodeFromRequest(ctx.Resp, ctx.Req, 64*1024, &req); err != nil {
		ctx.JSONError("invalid request body")
		return
	}
	if req.Endpoint != "" {
		if _, err := activities_model.DeletePushSubscriptionByEndpoint(ctx, ctx.Doer.ID, req.Endpoint); err != nil {
			ctx.ServerErrorAuto(err)
			return
		}
	}
	ctx.JSONOK()
}

// NotificationsPushDeletePost removes a push subscription owned by the current user
func NotificationsPushDeletePost(ctx *context.Context) {
	id := ctx.FormInt64("id")
	if _, err := activities_model.DeletePushSubscriptionByID(ctx, id, ctx.Doer.ID); err != nil {
		ctx.ServerErrorAuto(err)
		return
	}
	ctx.Flash.Success(ctx.Tr("settings.browser_notifications.device_removed"))
	ctx.JSONRedirect(setting.AppSubURL + "/user/settings/notifications")
}

// NotificationsPushTestPost sends a test notification to active foreground tabs and subscribed push devices
func NotificationsPushTestPost(ctx *context.Context) {
	payload := notifications.BuildTestNotificationPayload(ctx.Locale)
	foregroundSent := false
	if notifications.IsForegroundEnabled(ctx, ctx.Doer.ID) {
		foregroundSent = websocket_service.PublishTestNotification(ctx, ctx.Doer.ID, payload)
	}
	pushSent, pushFailed := 0, 0
	if setting.UI.Notification.EnablePushNotifications && notifications.GetVAPIDPublicKey() != "" && notifications.IsBackgroundEnabled(ctx, ctx.Doer.ID) {
		pushSent, pushFailed = notifications.SendTestPush(ctx, ctx.Doer.ID, payload)
	}
	ctx.JSON(http.StatusOK, map[string]any{
		"foregroundSent": foregroundSent,
		"pushSent":       pushSent,
		"pushFailed":     pushFailed,
	})
}
