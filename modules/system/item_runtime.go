// Copyright 2021 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package system

type RuntimeState struct {
	LastAppPath    string `json:"last_app_path"`
	LastCustomConf string `json:"last_custom_conf"`
}

func (RuntimeState) StateName() string {
	return "runtime-state"
}

type LastConfig struct {
	ForceUserActivityVisibility string `json:"force_user_activity_visibility"`
}

func (LastConfig) StateName() string {
	return "last-config"
}

type WebPushVAPIDState struct {
	PublicKey           string `json:"public_key"`
	EncryptedPrivateKey string `json:"encrypted_private_key"`
}

func (WebPushVAPIDState) StateName() string {
	return "webpush-vapid"
}
