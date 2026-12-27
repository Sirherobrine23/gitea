// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package user

import (
	"testing"
	"time"

	user_model "gitea.dev/models/user"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProfileTimezoneAndLocalTime(t *testing.T) {
	require.NoError(t, ValidateProfileTimezone(""))
	require.Error(t, ValidateProfileTimezone("Local"))
	require.Error(t, ValidateProfileTimezone("Invalid/Timezone"))
	require.NoError(t, ValidateProfileTimezone("America/Sao_Paulo"))

	assert.Equal(t, "UTC +00:00", FormatUTCOffset(0))
	assert.Equal(t, "UTC -03:00", FormatUTCOffset(-3*3600))
	assert.Equal(t, "UTC +05:30", FormatUTCOffset(5*3600+30*60))

	ref := time.Date(2026, 12, 27, 20, 9, 0, 0, time.UTC)

	assert.Nil(t, BuildProfileLocalTime(&ProfileSettings{Timezone: "America/Sao_Paulo", ShowLocalTime: false}, ref))
	assert.Nil(t, BuildProfileLocalTime(&ProfileSettings{Timezone: "", ShowLocalTime: true}, ref))

	localTime := BuildProfileLocalTime(&ProfileSettings{Timezone: "America/Sao_Paulo", ShowLocalTime: true}, ref)
	require.NotNil(t, localTime)
	assert.Equal(t, "America/Sao_Paulo", localTime.TimeZone)
	assert.Equal(t, "17:09", localTime.FormattedTime)
	assert.Equal(t, "UTC -03:00", localTime.UTCOffset)
}

func TestProfilePresence(t *testing.T) {
	tracker := &presenceTracker{entries: make(map[int64]*presenceEntry)}
	base := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	// No activity yet -> offline
	p := buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, base)
	assert.Equal(t, PresenceStateOffline, p.State)
	assert.False(t, p.IsBrowsing)

	// Active HTTP session -> online & browsing
	tracker.recordActivity(42, base)
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, base.Add(time.Minute))
	assert.Equal(t, PresenceStateOnline, p.State)
	assert.True(t, p.IsBrowsing)

	// Idle past online window -> away
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, base.Add(3*time.Minute))
	assert.Equal(t, PresenceStateAway, p.State)
	assert.False(t, p.IsBrowsing)

	// Idle past away window -> offline
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, base.Add(6*time.Minute))
	assert.Equal(t, PresenceStateOffline, p.State)
	assert.False(t, p.IsBrowsing)

	// WebSocket connection keeps user online regardless of idle time
	tracker.recordWebSocketConnect(42, base)
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, base.Add(time.Hour))
	assert.Equal(t, PresenceStateOnline, p.State)
	assert.True(t, p.IsBrowsing)

	// Busy override keeps browsing indicator
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityBusy, StatusMessage: "In a meeting"}, base.Add(time.Hour))
	assert.Equal(t, PresenceStateBusy, p.State)
	assert.True(t, p.IsBrowsing)
	assert.Equal(t, "In a meeting", p.Message)

	// Invisible hides active session
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityInvisible}, base.Add(time.Hour))
	assert.Equal(t, PresenceStateOffline, p.State)
	assert.False(t, p.IsBrowsing)

	// Closing the last tab disconnects WS -> stays online briefly during reload grace, then goes offline immediately
	disconnectAt := base.Add(time.Hour)
	tracker.recordWebSocketDisconnect(42, disconnectAt)
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, disconnectAt.Add(2*time.Second))
	assert.Equal(t, PresenceStateOnline, p.State)
	p = buildProfilePresenceWithTracker(tracker, 42, &ProfileSettings{Availability: user_model.ProfileAvailabilityAuto}, disconnectAt.Add(6*time.Second))
	assert.Equal(t, PresenceStateOffline, p.State)
	assert.False(t, p.IsBrowsing)
}
