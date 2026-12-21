// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package webpush

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"gitea.dev/modules/json"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func decryptRFC8291(t *testing.T, body []byte, uaPrivate *ecdh.PrivateKey, authSecret []byte) []byte {
	t.Helper()
	require.Greater(t, len(body), headerSize+recordOverhead)
	salt := body[0:16]
	rs := binary.BigEndian.Uint32(body[16:20])
	assert.EqualValues(t, defaultRecordSize, rs)
	idLen := int(body[20])
	require.Equal(t, 65, idLen)
	asPublicBytes := body[21 : 21+idLen]
	ciphertext := body[21+idLen:]

	asPublic, err := ecdh.P256().NewPublicKey(asPublicBytes)
	require.NoError(t, err)
	ecdhSecret, err := uaPrivate.ECDH(asPublic)
	require.NoError(t, err)
	uaPublicBytes := uaPrivate.PublicKey().Bytes()

	keyInfo := slices.Concat([]byte("WebPush: info\x00"), uaPublicBytes, asPublicBytes)
	ikm, err := hkdf.Key(sha256.New, ecdhSecret, authSecret, string(keyInfo), 32)
	require.NoError(t, err)
	prk, err := hkdf.Extract(sha256.New, ikm, salt)
	require.NoError(t, err)
	cek, err := hkdf.Expand(sha256.New, prk, "Content-Encoding: aes128gcm\x00", 16)
	require.NoError(t, err)
	nonce, err := hkdf.Expand(sha256.New, prk, "Content-Encoding: nonce\x00", 12)
	require.NoError(t, err)

	block, err := aes.NewCipher(cek)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	record, err := gcm.Open(nil, nonce, ciphertext, nil)
	require.NoError(t, err)
	require.NotEmpty(t, record)
	assert.Equal(t, byte(0x02), record[len(record)-1])
	return record[:len(record)-1]
}

func TestGenerateVAPIDKeys(t *testing.T) {
	pub, priv, err := GenerateVAPIDKeys()
	require.NoError(t, err)

	pubBytes, err := decodeBase64URL(pub)
	require.NoError(t, err)
	privBytes, err := decodeBase64URL(priv)
	require.NoError(t, err)
	assert.Len(t, pubBytes, 65)
	assert.Len(t, privBytes, 32)

	key, err := ecdh.P256().NewPrivateKey(privBytes)
	require.NoError(t, err)
	assert.Equal(t, pubBytes, key.PublicKey().Bytes())
}

func TestValidateSubscription(t *testing.T) {
	pub, _, err := GenerateVAPIDKeys()
	require.NoError(t, err)
	auth := base64.RawURLEncoding.EncodeToString(make([]byte, 16))

	assert.NoError(t, ValidateSubscription(Subscription{
		Endpoint: "https://push.example.com/sub/1",
		P256dh:   pub,
		Auth:     auth,
	}))
	assert.ErrorIs(t, ValidateSubscription(Subscription{
		Endpoint: "http://push.example.com/sub/1",
		P256dh:   pub,
		Auth:     auth,
	}), ErrInvalidSubscription)
	assert.ErrorIs(t, ValidateSubscription(Subscription{
		Endpoint: "https://push.example.com/sub/1",
		P256dh:   "invalid",
		Auth:     auth,
	}), ErrInvalidSubscription)
	assert.ErrorIs(t, ValidateSubscription(Subscription{
		Endpoint: "https://push.example.com/sub/1",
		P256dh:   pub,
		Auth:     base64.RawURLEncoding.EncodeToString(make([]byte, 8)),
	}), ErrInvalidSubscription)
}

func TestEncryptRFC8291Vector(t *testing.T) {
	// RFC 8291 Section 5 test vector
	uaPrivBytes, err := decodeBase64URL("q1dXpw3UpT5VOmu_cf_v6ih07Aems3njxI-JWgLcM94")
	require.NoError(t, err)
	asPrivBytes, err := decodeBase64URL("yfWPiYE-n46HLnH0KqZOF1fJJU3MYrct3AELtAQ-oRw")
	require.NoError(t, err)
	authSecret, err := decodeBase64URL("BTBZMqHH6r4Tts7J_aSIgg")
	require.NoError(t, err)
	salt, err := decodeBase64URL("DGv6ra1nlYgDCS1FRnbzlw")
	require.NoError(t, err)

	uaPriv, err := ecdh.P256().NewPrivateKey(uaPrivBytes)
	require.NoError(t, err)
	asPriv, err := ecdh.P256().NewPrivateKey(asPrivBytes)
	require.NoError(t, err)

	plaintext := []byte("When I grow up, I want to be a watermelon")
	encrypted, err := encryptWithParams(plaintext, uaPriv.PublicKey().Bytes(), authSecret, asPriv, salt, defaultRecordSize)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(base64.RawURLEncoding.EncodeToString(encrypted), "DGv6ra1nlYgDCS1FRnbzlwAAEABBB"))
	assert.Equal(t, plaintext, decryptRFC8291(t, encrypted, uaPriv, authSecret))

	_, err = encryptWithParams(make([]byte, maxPlaintextSize+1), uaPriv.PublicKey().Bytes(), authSecret, asPriv, salt, defaultRecordSize)
	assert.ErrorIs(t, err, ErrPayloadTooLarge)
}

func TestSend(t *testing.T) {
	vapidPub, vapidPriv, err := GenerateVAPIDKeys()
	require.NoError(t, err)
	uaPub, uaPrivB64, err := GenerateVAPIDKeys()
	require.NoError(t, err)
	uaPrivBytes, err := decodeBase64URL(uaPrivB64)
	require.NoError(t, err)
	uaPriv, err := ecdh.P256().NewPrivateKey(uaPrivBytes)
	require.NoError(t, err)
	authSecret := []byte("0123456789abcdef")
	authB64 := base64.RawURLEncoding.EncodeToString(authSecret)
	payload := []byte(`{"title":"hello","body":"world"}`)

	statusCode := http.StatusCreated
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "aes128gcm", r.Header.Get("Content-Encoding"))
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))
		assert.Equal(t, "issue-1", r.Header.Get("Topic"))

		authHeader := r.Header.Get("Authorization")
		tokenPart, keyPart, ok := strings.Cut(strings.TrimPrefix(authHeader, "vapid t="), ", k=")
		require.True(t, ok)
		assert.Equal(t, vapidPub, keyPart)

		segments := strings.Split(tokenPart, ".")
		require.Len(t, segments, 3)
		claimsBytes, err := decodeBase64URL(segments[1])
		require.NoError(t, err)
		var claims struct {
			Aud string `json:"aud"`
			Exp int64  `json:"exp"`
			Sub string `json:"sub"`
		}
		require.NoError(t, json.Unmarshal(claimsBytes, &claims))
		assert.Equal(t, "https://"+r.Host, claims.Aud)
		assert.Equal(t, "mailto:admin@example.com", claims.Sub)
		assert.Greater(t, claims.Exp, time.Now().Unix())

		pubBytes, err := decodeBase64URL(vapidPub)
		require.NoError(t, err)
		x, y := elliptic.Unmarshal(elliptic.P256(), pubBytes)
		sigBytes, err := decodeBase64URL(segments[2])
		require.NoError(t, err)
		require.Len(t, sigBytes, 64)
		digest := sha256.Sum256([]byte(segments[0] + "." + segments[1]))
		assert.True(t, ecdsa.Verify(&ecdsa.PublicKey{Curve: elliptic.P256(), X: x, Y: y}, digest[:], new(big.Int).SetBytes(sigBytes[:32]), new(big.Int).SetBytes(sigBytes[32:])))

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.Equal(t, payload, decryptRFC8291(t, body, uaPriv, authSecret))
		w.WriteHeader(statusCode)
	}))
	defer srv.Close()

	sub := Subscription{Endpoint: srv.URL + "/sub/1", P256dh: uaPub, Auth: authB64}
	opts := Options{VAPIDPublicKey: vapidPub, VAPIDPrivateKey: vapidPriv, Subject: "mailto:admin@example.com", Topic: "issue-1"}

	assert.NoError(t, Send(t.Context(), srv.Client(), sub, payload, opts))

	statusCode = http.StatusGone
	assert.ErrorIs(t, Send(t.Context(), srv.Client(), sub, payload, opts), ErrSubscriptionGone)

	statusCode = http.StatusNotFound
	assert.ErrorIs(t, Send(t.Context(), srv.Client(), sub, payload, opts), ErrSubscriptionGone)

	statusCode = http.StatusInternalServerError
	err = Send(t.Context(), srv.Client(), sub, payload, opts)
	assert.Error(t, err)
	assert.NotErrorIs(t, err, ErrSubscriptionGone)
}
