// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package activities

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"gitea.dev/models/db"
	"gitea.dev/modules/timeutil"
)

// PushSubscription stores a user's browser Web Push subscription.
type PushSubscription struct {
	ID           int64              `xorm:"pk autoincr"`
	UserID       int64              `xorm:"INDEX NOT NULL"`
	EndpointHash string             `xorm:"VARCHAR(64) UNIQUE NOT NULL"`
	Endpoint     string             `xorm:"TEXT NOT NULL"`
	P256dh       string             `xorm:"VARCHAR(255) NOT NULL"`
	Auth         string             `xorm:"VARCHAR(255) NOT NULL"`
	DeviceName   string             `xorm:"VARCHAR(255) NOT NULL DEFAULT ''"`
	UserAgent    string             `xorm:"VARCHAR(512) NOT NULL DEFAULT ''"`
	CreatedUnix  timeutil.TimeStamp `xorm:"created NOT NULL"`
	UpdatedUnix  timeutil.TimeStamp `xorm:"updated NOT NULL"`
}

func init() {
	db.RegisterModel(new(PushSubscription))
}

func HashPushEndpoint(endpoint string) string {
	sum := sha256.Sum256([]byte(endpoint))
	return hex.EncodeToString(sum[:])
}

// UpsertPushSubscription inserts a subscription or reassigns an existing endpoint
// so shared-browser account switches never leak notifications to a prior user.
func UpsertPushSubscription(ctx context.Context, sub *PushSubscription) (*PushSubscription, error) {
	sub.EndpointHash = HashPushEndpoint(sub.Endpoint)
	err := db.WithTx(ctx, func(ctx context.Context) error {
		e := db.GetEngine(ctx)
		existing := new(PushSubscription)
		has, err := e.Where("endpoint_hash = ?", sub.EndpointHash).Get(existing)
		if err != nil {
			return fmt.Errorf("UpsertPushSubscription: %w", err)
		}
		if has {
			existing.UserID = sub.UserID
			existing.Endpoint = sub.Endpoint
			existing.P256dh = sub.P256dh
			existing.Auth = sub.Auth
			existing.DeviceName = sub.DeviceName
			existing.UserAgent = sub.UserAgent
			if _, err := e.ID(existing.ID).Cols("user_id", "endpoint", "p256dh", "auth", "device_name", "user_agent").Update(existing); err != nil {
				return fmt.Errorf("UpsertPushSubscription: %w", err)
			}
			*sub = *existing
			return nil
		}
		if err := db.Insert(ctx, sub); err != nil {
			return fmt.Errorf("UpsertPushSubscription: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return sub, nil
}

func ListPushSubscriptionsByUser(ctx context.Context, userID int64) ([]*PushSubscription, error) {
	var subs []*PushSubscription
	err := db.GetEngine(ctx).Where("user_id = ?", userID).OrderBy("id DESC").Find(&subs)
	return subs, err
}

func DeletePushSubscriptionByID(ctx context.Context, id, userID int64) (bool, error) {
	affected, err := db.GetEngine(ctx).Where("id = ? AND user_id = ?", id, userID).Delete(new(PushSubscription))
	return affected > 0, err
}

func DeletePushSubscriptionByEndpoint(ctx context.Context, userID int64, endpoint string) (bool, error) {
	affected, err := db.GetEngine(ctx).Where("user_id = ? AND endpoint_hash = ?", userID, HashPushEndpoint(endpoint)).Delete(new(PushSubscription))
	return affected > 0, err
}

func DeletePushSubscriptionByEndpointHash(ctx context.Context, endpointHash string) error {
	_, err := db.GetEngine(ctx).Where("endpoint_hash = ?", endpointHash).Delete(new(PushSubscription))
	return err
}
