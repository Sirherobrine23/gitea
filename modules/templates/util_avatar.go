// Copyright 2023 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package templates

import (
	"context"
	"html"
	"html/template"
	"strconv"
	"strings"

	activities_model "gitea.dev/models/activities"
	"gitea.dev/models/avatars"
	"gitea.dev/models/organization"
	repo_model "gitea.dev/models/repo"
	user_model "gitea.dev/models/user"
	gitea_html "gitea.dev/modules/htmlutil"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/util"
)

type AvatarUtils struct {
	ctx context.Context
}

var userPresenceStateResolver func(ctx context.Context, userID int64) string

// SetUserPresenceStateResolver registers a callback used to resolve a user's presence state for avatar badges.
func SetUserPresenceStateResolver(fn func(ctx context.Context, userID int64) string) {
	userPresenceStateResolver = fn
}

func NewAvatarUtils(ctx context.Context) *AvatarUtils {
	return &AvatarUtils{ctx: ctx}
}

// AvatarHTML creates the HTML for an avatar
func AvatarHTML(src string, size int, class, name string) template.HTML {
	sizeStr := strconv.Itoa(size)
	titleAttr := util.Iif(name == "", "", ` title="`+html.EscapeString(name)+`"`)
	// use empty alt, otherwise if the image fails to load, the width will follow the "alt" text's width
	return template.HTML(`<img loading="lazy" alt class="` + html.EscapeString(class) + `" src="` + html.EscapeString(src) + `"` + titleAttr + ` width="` + sizeStr + `" height="` + sizeStr + `">`)
}

// AvatarHTMLWithPresence wraps AvatarHTML with a corner status dot when presenceState is non-empty.
func AvatarHTMLWithPresence(src string, size int, class, name, presenceState string) template.HTML {
	if presenceState == "" || size > 64 {
		return AvatarHTML(src, size, class, name)
	}

	var imgClasses, wrapClasses []string
	sizeClass := "user-avatar-presence-sm"
	if size >= 32 {
		sizeClass = "user-avatar-presence-md"
	}
	wrapClasses = append(wrapClasses, "user-avatar-presence", sizeClass)

	for field := range strings.FieldsSeq(class) {
		if strings.HasPrefix(field, "tw-m") {
			wrapClasses = append(wrapClasses, field)
		} else {
			imgClasses = append(imgClasses, field)
		}
	}

	imgHTML := AvatarHTML(src, size, strings.Join(imgClasses, " "), name)
	return template.HTML(`<span class="`+html.EscapeString(strings.Join(wrapClasses, " "))+`">`) +
		imgHTML +
		template.HTML(`<span class="user-avatar-presence-dot is-`+html.EscapeString(presenceState)+`" aria-hidden="true"></span></span>`)
}

// Avatar renders user avatars. args: user, size (int), class (string)
func (au *AvatarUtils) Avatar(item any, others ...any) template.HTML {
	size, class := gitea_html.ParseSizeAndClass(avatars.DefaultAvatarPixelSize, avatars.DefaultAvatarClass, others...)

	var user *user_model.User
	switch t := item.(type) {
	case *user_model.User:
		user = t
	case *repo_model.Collaborator:
		if t != nil {
			user = t.User
		}
	case *organization.Organization:
		user = t.AsUser()
	}

	if user != nil {
		src := user.AvatarLinkWithSize(au.ctx, size*setting.Avatar.RenderedSizeFactor)
		if src != "" {
			if userPresenceStateResolver != nil && user.ID > 0 && user.Type == user_model.UserTypeIndividual {
				return AvatarHTMLWithPresence(src, size, class, user.DisplayName(), userPresenceStateResolver(au.ctx, user.ID))
			}
			return AvatarHTML(src, size, class, user.DisplayName())
		}
	}

	return AvatarHTML(avatars.DefaultAvatarLink(), size, class, "")
}

// AvatarByAction renders user avatars from action. args: action, size (int), class (string)
func (au *AvatarUtils) AvatarByAction(action *activities_model.Action, others ...any) template.HTML {
	action.LoadActUser(au.ctx)
	return au.Avatar(action.ActUser, others...)
}

// AvatarByEmail renders avatars by email address. args: email, name, size (int), class (string)
func (au *AvatarUtils) AvatarByEmail(email, name string, others ...any) template.HTML {
	size, class := gitea_html.ParseSizeAndClass(avatars.DefaultAvatarPixelSize, avatars.DefaultAvatarClass, others...)
	src := avatars.GenerateEmailAvatarFastLink(au.ctx, email, size*setting.Avatar.RenderedSizeFactor)

	if src != "" {
		return AvatarHTML(src, size, class, name)
	}

	return ""
}
