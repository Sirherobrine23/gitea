// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package templates

import (
	"testing"

	"gitea.dev/models/avatars"
	"gitea.dev/models/organization"
	repo_model "gitea.dev/models/repo"
	user_model "gitea.dev/models/user"

	"github.com/stretchr/testify/assert"
)

func TestAvatarHTML(t *testing.T) {
	assert.Equal(t, `<img loading="lazy" alt class="avatar" src="/a.png" title="A &amp; B" width="20" height="20">`, string(AvatarHTML("/a.png", 20, "avatar", "A & B")))
	assert.Equal(t, `<img loading="lazy" alt class="avatar" src="/a.png" width="20" height="20">`, string(AvatarHTML("/a.png", 20, "avatar", "")))
}

func TestAvatarHTMLWithPresence(t *testing.T) {
	plain := AvatarHTMLWithPresence("/avatar.png", 20, "ui avatar", "gitroot", "")
	assert.Equal(t, AvatarHTML("/avatar.png", 20, "ui avatar", "gitroot"), plain)

	small := string(AvatarHTMLWithPresence("/avatar.png", 20, "ui avatar tw-mr-1", "gitroot", "online"))
	assert.Contains(t, small, `class="user-avatar-presence user-avatar-presence-sm tw-mr-1"`)
	assert.Contains(t, small, `class="ui avatar"`)
	assert.Contains(t, small, `class="user-avatar-presence-dot is-online"`)

	medium := string(AvatarHTMLWithPresence("/avatar.png", 40, "ui avatar", "gitroot", "busy"))
	assert.Contains(t, medium, `class="user-avatar-presence user-avatar-presence-md"`)
	assert.Contains(t, medium, `class="user-avatar-presence-dot is-busy"`)

	large := AvatarHTMLWithPresence("/avatar.png", 256, "ui avatar profile-avatar-image", "gitroot", "away")
	assert.Equal(t, AvatarHTML("/avatar.png", 256, "ui avatar profile-avatar-image", "gitroot"), large)
}

func TestAvatarNil(t *testing.T) {
	au := NewAvatarUtils(t.Context())
	want := AvatarHTML(avatars.DefaultAvatarLink(), 24, avatars.DefaultAvatarClass, "")
	for _, item := range []any{nil, (*user_model.User)(nil), (*repo_model.Collaborator)(nil), (*organization.Organization)(nil)} {
		assert.Equal(t, want, au.Avatar(item, 24), "%T", item)
	}
}
