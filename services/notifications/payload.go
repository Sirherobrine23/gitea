// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package notifications

import (
	"context"
	"fmt"
	"strings"
	"time"

	issues_model "gitea.dev/models/issues"
	repo_model "gitea.dev/models/repo"
	user_model "gitea.dev/models/user"
	"gitea.dev/modules/log"
	"gitea.dev/modules/setting"
	"gitea.dev/modules/structs"
	"gitea.dev/modules/translation"
	"gitea.dev/modules/util"
)

func IsForegroundEnabled(ctx context.Context, userID int64) bool {
	val, err := user_model.GetUserSetting(ctx, userID, user_model.SettingsKeyNotificationForeground, "true")
	if err != nil {
		log.Error("IsForegroundEnabled: get setting for user %d: %v", userID, err)
		return true
	}
	return val != "false"
}

func IsBackgroundEnabled(ctx context.Context, userID int64) bool {
	val, err := user_model.GetUserSetting(ctx, userID, user_model.SettingsKeyNotificationBackground, "true")
	if err != nil {
		log.Error("IsBackgroundEnabled: get setting for user %d: %v", userID, err)
		return true
	}
	return val != "false"
}

func notificationIconURL() string {
	return setting.StaticURLPrefix + "/assets/img/logo.png"
}

func truncateText(s string, maxRunes int) string {
	collapsed := strings.Join(strings.Fields(s), " ")
	runes := []rune(collapsed)
	if len(runes) <= maxRunes {
		return collapsed
	}
	return string(runes[:maxRunes-1]) + "…"
}

func BuildIssueNotificationPayload(ctx context.Context, issueID, commentID, authorID int64) *structs.WebNotification {
	issue, err := issues_model.GetIssueByID(ctx, issueID)
	if err != nil {
		log.Error("BuildIssueNotificationPayload: get issue %d: %v", issueID, err)
		return nil
	}
	if err := issue.LoadRepo(ctx); err != nil {
		log.Error("BuildIssueNotificationPayload: load repo for issue %d: %v", issueID, err)
		return nil
	}

	var actorName string
	if authorID > 0 {
		if actor, err := user_model.GetUserByID(ctx, authorID); err == nil {
			actorName = actor.GetDisplayName()
		}
	}

	var comment *issues_model.Comment
	if commentID > 0 {
		if c, err := issues_model.GetCommentByID(ctx, commentID); err == nil {
			c.Issue = issue
			comment = c
		}
	}

	targetURL := issue.Link()
	if comment != nil {
		if commentURL := comment.Link(ctx); commentURL != "" {
			targetURL = commentURL
		}
	}

	tag := fmt.Sprintf("issue-%d", issueID)
	if commentID > 0 {
		tag = fmt.Sprintf("issue-%d-comment-%d", issueID, commentID)
	}

	body := formatIssueNotificationBody(issue, comment, actorName)
	return &structs.WebNotification{
		Title:      truncateText(fmt.Sprintf("%s #%d", issue.Repo.FullName(), issue.Index), 100),
		Body:       body,
		URL:        targetURL,
		Tag:        tag,
		Source:     util.Iif(issue.IsPull, "pull", "issue"),
		RepoName:   issue.Repo.FullName(),
		IssueIndex: issue.Index,
		ActorName:  actorName,
		Icon:       notificationIconURL(),
	}
}

func formatIssueNotificationBody(issue *issues_model.Issue, comment *issues_model.Comment, actorName string) string {
	issueTitle := truncateText(issue.Title, 120)
	if comment == nil {
		if actorName != "" {
			return truncateText(actorName+": "+issueTitle, 180)
		}
		return issueTitle
	}
	if strings.TrimSpace(comment.Content) != "" {
		snippet := truncateText(comment.Content, 160)
		if actorName != "" {
			return truncateText(actorName+": "+snippet, 180)
		}
		return snippet
	}

	var action string
	switch comment.Type {
	case issues_model.CommentTypeClose:
		action = "closed"
	case issues_model.CommentTypeReopen:
		action = "reopened"
	case issues_model.CommentTypeMergePull:
		action = "merged"
	case issues_model.CommentTypeAssignees:
		action = "updated assignees on"
	case issues_model.CommentTypeReviewRequest:
		action = "requested a review on"
	case issues_model.CommentTypePullRequestPush:
		action = "pushed commits to"
	case issues_model.CommentTypeDismissReview:
		action = "dismissed a review on"
	default:
		action = "updated"
	}
	if actorName != "" {
		return truncateText(fmt.Sprintf("%s %s %s", actorName, action, issueTitle), 180)
	}
	return truncateText(fmt.Sprintf("%s: %s", action, issueTitle), 180)
}

func BuildRepoTransferNotificationPayload(doer *user_model.User, repo *repo_model.Repository) *structs.WebNotification {
	if repo == nil {
		return nil
	}
	var actorName string
	if doer != nil {
		actorName = doer.GetDisplayName()
	}
	body := fmt.Sprintf("Repository %s transfer requested", repo.FullName())
	if actorName != "" {
		body = fmt.Sprintf("%s requested to transfer %s", actorName, repo.FullName())
	}
	return &structs.WebNotification{
		Title:     truncateText(repo.FullName(), 100),
		Body:      truncateText(body, 180),
		URL:       repo.Link(),
		Tag:       fmt.Sprintf("repo-transfer-%d", repo.ID),
		Source:    "repository",
		RepoName:  repo.FullName(),
		ActorName: actorName,
		Icon:      notificationIconURL(),
	}
}

func BuildTestNotificationPayload(locale translation.Locale) *structs.WebNotification {
	return &structs.WebNotification{
		Title:  setting.AppName,
		Body:   locale.TrString("settings.browser_notifications.test_body"),
		URL:    setting.AppSubURL + "/user/settings/notifications",
		Tag:    fmt.Sprintf("test-%d", time.Now().UnixNano()),
		Source: "test",
		Icon:   notificationIconURL(),
		IsTest: true,
	}
}
