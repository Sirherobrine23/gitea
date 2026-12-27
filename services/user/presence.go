// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package user

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	user_model "gitea.dev/models/user"
	"gitea.dev/modules/templates"
	"gitea.dev/modules/util"
)

func init() {
	templates.SetUserPresenceStateResolver(GetUserPresenceState)
}

const (
	presenceWSReconnectGrace = 5 * time.Second
	presenceOnlineWindow     = 2 * time.Minute
	presenceAwayWindow       = 5 * time.Minute
	presenceActivityThrottle = 30 * time.Second

	PresenceStateOnline  = "online"
	PresenceStateBusy    = "busy"
	PresenceStateAway    = "away"
	PresenceStateOffline = "offline"
)

type presenceEntry struct {
	wsConnections      int
	wsDisconnectedAt   time.Time
	lastSeen           time.Time
	availabilityLoaded bool
	availability       string
}

type presenceTracker struct {
	mu      sync.RWMutex
	entries map[int64]*presenceEntry
}

var defaultPresenceTracker = &presenceTracker{
	entries: make(map[int64]*presenceEntry),
}

// ProfileSettings holds user profile timezone and presence preferences stored in user_setting.
type ProfileSettings struct {
	Timezone      string
	ShowLocalTime bool
	Availability  string
	StatusMessage string
}

// ProfileLocalTime represents the server-rendered local time for a user's profile.
type ProfileLocalTime struct {
	TimeZone      string
	FormattedTime string
	UTCOffset     string
}

// SessionPresence describes a user's live server session state.
type SessionPresence struct {
	State      string
	IsBrowsing bool
	LastSeen   time.Time
}

// ProfilePresence is the resolved availability/presence state displayed on a user's profile.
type ProfilePresence struct {
	State      string
	IsBrowsing bool
	Message    string
}

func (p *presenceTracker) recordWebSocketConnect(userID int64, now time.Time) {
	if userID <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[userID]
	if entry == nil {
		entry = &presenceEntry{}
		p.entries[userID] = entry
	}
	entry.wsConnections++
	entry.wsDisconnectedAt = time.Time{}
	entry.lastSeen = now
}

func (p *presenceTracker) recordWebSocketPing(userID int64, now time.Time) {
	if userID <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[userID]
	if entry == nil || entry.wsConnections <= 0 {
		return
	}
	entry.wsDisconnectedAt = time.Time{}
	entry.lastSeen = now
}

func (p *presenceTracker) recordWebSocketDisconnect(userID int64, now time.Time) {
	if userID <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[userID]
	if entry == nil {
		return
	}
	if entry.wsConnections > 0 {
		entry.wsConnections--
	}
	if entry.wsConnections == 0 {
		// Clear stale HTTP lastSeen so closing the last browser tab transitions to offline after the brief reload grace window.
		entry.wsDisconnectedAt = now
		entry.lastSeen = time.Time{}
	}
}

func (p *presenceTracker) recordActivity(userID int64, now time.Time) {
	if userID <= 0 {
		return
	}
	p.mu.RLock()
	entry := p.entries[userID]
	if entry != nil && (entry.wsConnections > 0 || (!entry.lastSeen.IsZero() && now.Sub(entry.lastSeen) < presenceActivityThrottle)) {
		p.mu.RUnlock()
		return
	}
	p.mu.RUnlock()

	p.mu.Lock()
	defer p.mu.Unlock()
	entry = p.entries[userID]
	if entry == nil {
		entry = &presenceEntry{}
		p.entries[userID] = entry
	}
	if entry.wsConnections > 0 {
		return
	}
	entry.wsDisconnectedAt = time.Time{}
	entry.lastSeen = now
}

func (p *presenceTracker) setAvailability(userID int64, availability string) {
	if userID <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[userID]
	if entry == nil {
		entry = &presenceEntry{}
		p.entries[userID] = entry
	}
	entry.availability = availability
	entry.availabilityLoaded = true
}

func (p *presenceTracker) cachedAvailability(userID int64) (string, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	entry := p.entries[userID]
	if entry == nil || !entry.availabilityLoaded {
		return "", false
	}
	return entry.availability, true
}

func (p *presenceTracker) clear(userID int64) {
	if userID <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	entry := p.entries[userID]
	if entry == nil {
		return
	}
	if entry.wsConnections <= 0 && !entry.availabilityLoaded {
		delete(p.entries, userID)
		return
	}
	entry.wsDisconnectedAt = time.Time{}
	entry.lastSeen = time.Time{}
}

func (p *presenceTracker) sessionPresence(userID int64, now time.Time) SessionPresence {
	if userID <= 0 {
		return SessionPresence{State: PresenceStateOffline}
	}
	p.mu.RLock()
	entry := p.entries[userID]
	if entry == nil {
		p.mu.RUnlock()
		return SessionPresence{State: PresenceStateOffline}
	}
	wsConns := entry.wsConnections
	wsDisconnectedAt := entry.wsDisconnectedAt
	lastSeen := entry.lastSeen
	p.mu.RUnlock()

	if wsConns > 0 {
		return SessionPresence{State: PresenceStateOnline, IsBrowsing: true, LastSeen: lastSeen}
	}
	if !wsDisconnectedAt.IsZero() {
		if now.Sub(wsDisconnectedAt) <= presenceWSReconnectGrace {
			return SessionPresence{State: PresenceStateOnline, IsBrowsing: true, LastSeen: wsDisconnectedAt}
		}
		return SessionPresence{State: PresenceStateOffline, LastSeen: wsDisconnectedAt}
	}
	if !lastSeen.IsZero() {
		elapsed := now.Sub(lastSeen)
		if elapsed <= presenceOnlineWindow {
			return SessionPresence{State: PresenceStateOnline, IsBrowsing: true, LastSeen: lastSeen}
		}
		if elapsed <= presenceAwayWindow {
			return SessionPresence{State: PresenceStateAway, IsBrowsing: false, LastSeen: lastSeen}
		}
	}
	return SessionPresence{State: PresenceStateOffline, LastSeen: lastSeen}
}

func RecordUserWebSocketConnect(userID int64) {
	defaultPresenceTracker.recordWebSocketConnect(userID, time.Now())
}

func RecordUserWebSocketPing(userID int64) {
	defaultPresenceTracker.recordWebSocketPing(userID, time.Now())
}

func RecordUserWebSocketDisconnect(userID int64) {
	defaultPresenceTracker.recordWebSocketDisconnect(userID, time.Now())
}

func RecordUserActivity(userID int64) {
	defaultPresenceTracker.recordActivity(userID, time.Now())
}

func ClearUserPresence(userID int64) {
	defaultPresenceTracker.clear(userID)
}

func IsValidProfileAvailability(availability string) bool {
	switch availability {
	case "",
		user_model.ProfileAvailabilityAuto,
		user_model.ProfileAvailabilityAvailable,
		user_model.ProfileAvailabilityBusy,
		user_model.ProfileAvailabilityAway,
		user_model.ProfileAvailabilityInvisible:
		return true
	default:
		return false
	}
}

func ValidateProfileTimezone(tz string) error {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		return nil
	}
	_, err := loadProfileTimezone(tz)
	return err
}

func loadProfileTimezone(tz string) (*time.Location, error) {
	tz = strings.TrimSpace(tz)
	if tz == "" || tz == "Local" {
		return nil, errors.New("invalid timezone")
	}
	return time.LoadLocation(tz)
}

func FormatUTCOffset(offsetSeconds int) string {
	sign := "+"
	if offsetSeconds < 0 {
		sign = "-"
		offsetSeconds = -offsetSeconds
	}
	hours := offsetSeconds / 3600
	minutes := (offsetSeconds % 3600) / 60
	return fmt.Sprintf("UTC %s%02d:%02d", sign, hours, minutes)
}

func GetProfileSettings(ctx context.Context, userID int64) (*ProfileSettings, error) {
	settingsMap, err := user_model.GetSettings(ctx, userID, []string{
		user_model.SettingsKeyProfileTimezone,
		user_model.SettingsKeyProfileShowLocalTime,
		user_model.SettingsKeyProfileAvailability,
		user_model.SettingsKeyProfileStatusMessage,
	})
	if err != nil {
		return nil, fmt.Errorf("GetProfileSettings: %w", err)
	}

	getVal := func(key string) string {
		if s, ok := settingsMap[key]; ok {
			return s.SettingValue
		}
		return ""
	}

	availability := getVal(user_model.SettingsKeyProfileAvailability)
	if availability == "" || !IsValidProfileAvailability(availability) {
		availability = user_model.ProfileAvailabilityAuto
	}

	return &ProfileSettings{
		Timezone:      getVal(user_model.SettingsKeyProfileTimezone),
		ShowLocalTime: getVal(user_model.SettingsKeyProfileShowLocalTime) == "true",
		Availability:  availability,
		StatusMessage: getVal(user_model.SettingsKeyProfileStatusMessage),
	}, nil
}

func UpdateProfileSettings(ctx context.Context, userID int64, s *ProfileSettings) error {
	availability := s.Availability
	if availability == "" || !IsValidProfileAvailability(availability) {
		availability = user_model.ProfileAvailabilityAuto
	}
	showLocalTime := "false"
	if s.ShowLocalTime {
		showLocalTime = "true"
	}

	pairs := [][2]string{
		{user_model.SettingsKeyProfileTimezone, strings.TrimSpace(s.Timezone)},
		{user_model.SettingsKeyProfileShowLocalTime, showLocalTime},
		{user_model.SettingsKeyProfileAvailability, availability},
		{user_model.SettingsKeyProfileStatusMessage, util.TruncateRunes(strings.TrimSpace(s.StatusMessage), 80)},
	}
	for _, pair := range pairs {
		if err := user_model.SetUserSetting(ctx, userID, pair[0], pair[1]); err != nil {
			return fmt.Errorf("UpdateProfileSettings: %w", err)
		}
	}
	defaultPresenceTracker.setAvailability(userID, availability)
	return nil
}

// GetUserPresenceState returns the resolved presence state ("online", "busy", "away", or "offline") for avatar badges.
func GetUserPresenceState(ctx context.Context, userID int64) string {
	if userID <= 0 {
		return ""
	}
	availability, ok := defaultPresenceTracker.cachedAvailability(userID)
	if !ok {
		if ctx != nil {
			val, err := user_model.GetUserSetting(ctx, userID, user_model.SettingsKeyProfileAvailability)
			if err == nil {
				if val == "" || !IsValidProfileAvailability(val) {
					val = user_model.ProfileAvailabilityAuto
				}
				availability = val
				defaultPresenceTracker.setAvailability(userID, availability)
			}
		}
	}
	return buildProfilePresenceWithTracker(defaultPresenceTracker, userID, &ProfileSettings{Availability: availability}, time.Now()).State
}

func BuildProfileLocalTime(s *ProfileSettings, now time.Time) *ProfileLocalTime {
	if s == nil || !s.ShowLocalTime || s.Timezone == "" {
		return nil
	}
	loc, err := loadProfileTimezone(s.Timezone)
	if err != nil {
		return nil
	}
	local := now.In(loc)
	_, offset := local.Zone()
	return &ProfileLocalTime{
		TimeZone:      s.Timezone,
		FormattedTime: local.Format("15:04"),
		UTCOffset:     FormatUTCOffset(offset),
	}
}

func BuildProfilePresence(userID int64, s *ProfileSettings, now time.Time) *ProfilePresence {
	return buildProfilePresenceWithTracker(defaultPresenceTracker, userID, s, now)
}

func buildProfilePresenceWithTracker(tracker *presenceTracker, userID int64, s *ProfileSettings, now time.Time) *ProfilePresence {
	availability := user_model.ProfileAvailabilityAuto
	message := ""
	if s != nil {
		if s.Availability != "" && IsValidProfileAvailability(s.Availability) {
			availability = s.Availability
		}
		message = s.StatusMessage
	}

	session := tracker.sessionPresence(userID, now)
	switch availability {
	case user_model.ProfileAvailabilityInvisible:
		return &ProfilePresence{
			State:      PresenceStateOffline,
			IsBrowsing: false,
			Message:    message,
		}
	case user_model.ProfileAvailabilityAvailable:
		return &ProfilePresence{
			State:      PresenceStateOnline,
			IsBrowsing: session.IsBrowsing,
			Message:    message,
		}
	case user_model.ProfileAvailabilityBusy:
		return &ProfilePresence{
			State:      PresenceStateBusy,
			IsBrowsing: session.IsBrowsing,
			Message:    message,
		}
	case user_model.ProfileAvailabilityAway:
		return &ProfilePresence{
			State:      PresenceStateAway,
			IsBrowsing: session.IsBrowsing,
			Message:    message,
		}
	default:
		return &ProfilePresence{
			State:      session.State,
			IsBrowsing: session.IsBrowsing,
			Message:    message,
		}
	}
}
