// Copyright 2026 The Gitea Authors. All rights reserved.
// SPDX-License-Identifier: MIT

package webpush

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"gitea.dev/modules/json"
)

const (
	defaultRecordSize = 4096
	headerSize        = 16 + 4 + 1 + 65 // salt + rs + idlen + uncompressed P-256 key
	recordOverhead    = 1 + 16          // 0x02 delimiter + AES-128-GCM tag
	maxPlaintextSize  = defaultRecordSize - headerSize - recordOverhead
	maxEndpointLen    = 2048
	maxTopicLen       = 32
	defaultTTL        = 86400
	defaultUrgency    = "normal"
)

var (
	ErrSubscriptionGone    = errors.New("push subscription is gone")
	ErrInvalidSubscription = errors.New("invalid push subscription")
	ErrPayloadTooLarge     = errors.New("push payload exceeds maximum size")
)

type Subscription struct {
	Endpoint string
	P256dh   string
	Auth     string
}

type Options struct {
	VAPIDPublicKey  string
	VAPIDPrivateKey string
	Subject         string
	Topic           string
	Urgency         string
	TTL             int
}

// GenerateVAPIDKeys generates a base64url-encoded P-256 VAPID key pair.
func GenerateVAPIDKeys() (publicKey, privateKey string, err error) {
	priv, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return "", "", fmt.Errorf("GenerateVAPIDKeys: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(priv.PublicKey().Bytes()),
		base64.RawURLEncoding.EncodeToString(priv.Bytes()),
		nil
}

func decodeBase64URL(encoded string) ([]byte, error) {
	return base64.RawURLEncoding.DecodeString(strings.TrimRight(encoded, "="))
}

// ValidateSubscription validates the endpoint URL and encryption keys of a push subscription.
func ValidateSubscription(sub Subscription) error {
	if sub.Endpoint == "" || len(sub.Endpoint) > maxEndpointLen {
		return fmt.Errorf("%w: invalid endpoint length", ErrInvalidSubscription)
	}
	u, err := url.Parse(sub.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" {
		return fmt.Errorf("%w: endpoint must be an https URL", ErrInvalidSubscription)
	}
	p256dhBytes, err := decodeBase64URL(sub.P256dh)
	if err != nil {
		return fmt.Errorf("%w: invalid p256dh encoding", ErrInvalidSubscription)
	}
	if _, err := ecdh.P256().NewPublicKey(p256dhBytes); err != nil || len(p256dhBytes) != 65 {
		return fmt.Errorf("%w: invalid p256dh key", ErrInvalidSubscription)
	}
	authBytes, err := decodeBase64URL(sub.Auth)
	if err != nil || len(authBytes) != 16 {
		return fmt.Errorf("%w: invalid auth secret", ErrInvalidSubscription)
	}
	return nil
}

// Encrypt encrypts plaintext using RFC 8291 (aes128gcm) for the subscriber's keys.
func Encrypt(plaintext []byte, p256dh, auth string) ([]byte, error) {
	uaPublicBytes, err := decodeBase64URL(p256dh)
	if err != nil || len(uaPublicBytes) != 65 {
		return nil, fmt.Errorf("%w: invalid p256dh key", ErrInvalidSubscription)
	}
	authSecret, err := decodeBase64URL(auth)
	if err != nil || len(authSecret) != 16 {
		return nil, fmt.Errorf("%w: invalid auth secret", ErrInvalidSubscription)
	}
	asPrivate, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("Encrypt: %w", err)
	}
	salt := make([]byte, 16)
	if _, err := io.ReadFull(rand.Reader, salt); err != nil {
		return nil, fmt.Errorf("Encrypt: %w", err)
	}
	return encryptWithParams(plaintext, uaPublicBytes, authSecret, asPrivate, salt, defaultRecordSize)
}

func encryptWithParams(plaintext, uaPublicBytes, authSecret []byte, asPrivate *ecdh.PrivateKey, salt []byte, recordSize uint32) ([]byte, error) {
	if len(plaintext) > maxPlaintextSize || len(plaintext) > int(recordSize)-recordOverhead {
		return nil, ErrPayloadTooLarge
	}
	uaPublic, err := ecdh.P256().NewPublicKey(uaPublicBytes)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid p256dh key", ErrInvalidSubscription)
	}
	asPublicBytes := asPrivate.PublicKey().Bytes()

	ecdhSecret, err := asPrivate.ECDH(uaPublic)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	keyInfo := slices.Concat([]byte("WebPush: info\x00"), uaPublicBytes, asPublicBytes)
	ikm, err := hkdf.Key(sha256.New, ecdhSecret, authSecret, string(keyInfo), 32)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	prk, err := hkdf.Extract(sha256.New, ikm, salt)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	cek, err := hkdf.Expand(sha256.New, prk, "Content-Encoding: aes128gcm\x00", 16)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	nonce, err := hkdf.Expand(sha256.New, prk, "Content-Encoding: nonce\x00", 12)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}

	block, err := aes.NewCipher(cek)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("encryptWithParams: %w", err)
	}
	record := append(slices.Clone(plaintext), 0x02)
	ciphertext := gcm.Seal(nil, nonce, record, nil)

	out := make([]byte, headerSize+len(ciphertext))
	copy(out[0:16], salt)
	binary.BigEndian.PutUint32(out[16:20], recordSize)
	out[20] = byte(len(asPublicBytes))
	copy(out[21:headerSize], asPublicBytes)
	copy(out[headerSize:], ciphertext)
	return out, nil
}

// BuildVAPIDHeader builds an RFC 8292 Authorization header using ES256.
func BuildVAPIDHeader(endpointURL *url.URL, subject, publicKey, privateKey string, now time.Time) (string, error) {
	privBytes, err := decodeBase64URL(privateKey)
	if err != nil {
		return "", fmt.Errorf("BuildVAPIDHeader: decode private key: %w", err)
	}
	ecdsaPriv, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), privBytes)
	if err != nil {
		return "", fmt.Errorf("BuildVAPIDHeader: parse private key: %w", err)
	}

	headerJSON, err := json.Marshal(struct {
		Typ string `json:"typ"`
		Alg string `json:"alg"`
	}{Typ: "JWT", Alg: "ES256"})
	if err != nil {
		return "", fmt.Errorf("BuildVAPIDHeader: marshal header: %w", err)
	}
	claimsJSON, err := json.Marshal(struct {
		Aud string `json:"aud"`
		Exp int64  `json:"exp"`
		Sub string `json:"sub"`
	}{
		Aud: endpointURL.Scheme + "://" + endpointURL.Host,
		Exp: now.Add(12 * time.Hour).Unix(),
		Sub: subject,
	})
	if err != nil {
		return "", fmt.Errorf("BuildVAPIDHeader: marshal claims: %w", err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	digest := sha256.Sum256([]byte(signingInput))
	r, s, err := ecdsa.Sign(rand.Reader, ecdsaPriv, digest[:])
	if err != nil {
		return "", fmt.Errorf("BuildVAPIDHeader: sign: %w", err)
	}
	var sig [64]byte
	r.FillBytes(sig[:32])
	s.FillBytes(sig[32:])

	return fmt.Sprintf("vapid t=%s.%s, k=%s", signingInput, base64.RawURLEncoding.EncodeToString(sig[:]), publicKey), nil
}

func sanitizeTopic(topic string) string {
	var b strings.Builder
	for _, r := range topic {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			if b.Len() == maxTopicLen {
				break
			}
		}
	}
	return b.String()
}

// Send encrypts payload and delivers it to the Web Push endpoint.
func Send(ctx context.Context, client *http.Client, sub Subscription, payload []byte, opts Options) error {
	if err := ValidateSubscription(sub); err != nil {
		return err
	}
	endpointURL, err := url.Parse(sub.Endpoint)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSubscription, err)
	}
	body, err := Encrypt(payload, sub.P256dh, sub.Auth)
	if err != nil {
		return err
	}
	authHeader, err := BuildVAPIDHeader(endpointURL, opts.Subject, opts.VAPIDPublicKey, opts.VAPIDPrivateKey, time.Now())
	if err != nil {
		return err
	}

	ttl := opts.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	urgency := opts.Urgency
	if urgency == "" {
		urgency = defaultUrgency
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.Endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("Send: %w", err)
	}
	req.Header.Set("Authorization", authHeader)
	req.Header.Set("Content-Encoding", "aes128gcm")
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("TTL", strconv.Itoa(ttl))
	req.Header.Set("Urgency", urgency)
	if topic := sanitizeTopic(opts.Topic); topic != "" {
		req.Header.Set("Topic", topic)
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("Send: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return ErrSubscriptionGone
	}
	return fmt.Errorf("Send: unexpected status %d", resp.StatusCode)
}
